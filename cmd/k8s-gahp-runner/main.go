// Command k8s-gahp-runner runs inside a job's pod, in two containers that
// share the scratch and control emptyDirs.
//
// In the job container (the user's image) an init container first copies
// it into an emptyDir ("install"), and it runs as the entrypoint:
//
//	run -- EXE ARG...   wait for the inputs, run the job, record how it
//	                    ended, and exit with the job's status
//
// In the stager container (the runner image) it holds the pod open while
// the GAHP moves files over the Kubernetes exec API:
//
//	stage          wait until the outputs are collected
//	untar          unpack the inputs (a tar stream on stdin) into the scratch directory
//	tar -- PATH... write the outputs as a tar stream on stdout
//	tar --all      ... every new or modified top-level file instead
//	finish         let "stage" exit: the GAHP holds the outputs
//
// The job container ends when the job does, however it ends: an OOM kill
// takes the whole container, so nothing that must survive one runs there.
package main

import (
	"archive/tar"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"net/http"
	"os"
	"os/exec"
	"os/signal"
	"path"
	"path/filepath"
	"runtime"
	"sort"
	"strconv"
	"strings"
	"sync/atomic"
	"syscall"
	"time"

	"github.com/bbockelm/k8s-gahp/internal/proto"
)

// Directories, variables so tests can point them elsewhere.
var (
	scratchDir = proto.ScratchDir
	controlDir = proto.ControlDir
	pollEvery  = 200 * time.Millisecond

	// For tests: the stager's chown, its effective uid, and how long it
	// waits for the job container to say which user it runs as.
	lchown    = os.Lchown
	geteuid   = os.Geteuid
	ownerWait = 60 * time.Second
)

func main() {
	if d := os.Getenv("K8S_GAHP_RUNNER_SCRATCH"); d != "" {
		scratchDir = d
	}
	if d := os.Getenv("K8S_GAHP_RUNNER_CONTROL"); d != "" {
		controlDir = d
	}
	if len(os.Args) < 2 {
		fmt.Fprintln(os.Stderr, "usage: k8s-gahp-runner install|run|stage|untar|tar|finish ...")
		os.Exit(2)
	}
	var err error
	code := 0
	switch os.Args[1] {
	case "install":
		err = install(os.Args[2:])
	case "run":
		code, err = run(os.Args[2:])
	case "untar":
		err = untar(os.Stdin)
	case "tar":
		err = writeOutputs(os.Stdout, os.Args[2:])
	case "stage":
		code, err = stage()
	case "finish":
		err = touch(filepath.Join(controlDir, proto.Collected))
	default:
		err = fmt.Errorf("unknown command %q", os.Args[1])
		code = 2
	}
	if err != nil {
		fmt.Fprintln(os.Stderr, "k8s-gahp-runner:", err)
		if code == 0 {
			code = 1
		}
	}
	os.Exit(code)
}

// install copies this executable into dir.
func install(args []string) error {
	if len(args) != 1 {
		return errors.New("usage: install DIR")
	}
	self, err := os.Executable()
	if err != nil {
		return err
	}
	src, err := os.Open(self)
	if err != nil {
		return err
	}
	defer src.Close()
	dst := filepath.Join(args[0], "k8s-gahp-runner")
	tmp := dst + ".tmp"
	f, err := os.OpenFile(tmp, os.O_CREATE|os.O_TRUNC|os.O_WRONLY, 0o755)
	if err != nil {
		return err
	}
	if _, err := io.Copy(f, src); err != nil {
		f.Close()
		return err
	}
	if err := f.Close(); err != nil {
		return err
	}
	return os.Rename(tmp, dst)
}

func touch(p string) error {
	f, err := os.OpenFile(p, os.O_CREATE|os.O_WRONLY, 0o644)
	if err != nil {
		return err
	}
	return f.Close()
}

// writeJSON writes v to p atomically.
func writeJSON(p string, v any) error {
	b, err := json.Marshal(v)
	if err != nil {
		return err
	}
	tmp := p + ".tmp"
	if err := os.WriteFile(tmp, b, 0o644); err != nil {
		return err
	}
	return os.Rename(tmp, p)
}

func exists(p string) bool {
	_, err := os.Stat(p)
	return err == nil
}

// waitFor polls for p until it exists, the timeout passes, or ctx ends.
func waitFor(ctx context.Context, p string, timeout time.Duration) error {
	deadline := time.Now().Add(timeout)
	for !exists(p) {
		if timeout > 0 && time.Now().After(deadline) {
			return fmt.Errorf("timed out after %v waiting for %s", timeout, path.Base(p))
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(pollEvery):
		}
	}
	return nil
}

// ---- run ----

func run(args []string) (int, error) {
	if len(args) > 0 && args[0] == "--" {
		args = args[1:]
	}
	if len(args) == 0 {
		return 2, errors.New("usage: run -- EXECUTABLE [ARG...]")
	}
	var job proto.Job
	if err := json.Unmarshal([]byte(os.Getenv(proto.Env)), &job); err != nil {
		return 2, fmt.Errorf("%s: %w", proto.Env, err)
	}
	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGTERM, syscall.SIGINT)
	defer stop()

	exitPath := filepath.Join(controlDir, proto.ExitFile)
	if exists(exitPath) {
		return 0, nil // a restarted container must not run the job twice
	}
	if err := recordOwner(); err != nil {
		return 3, err
	}
	var ex *proto.Exit
	if err := waitFor(ctx, filepath.Join(controlDir, proto.InputsDone), time.Duration(job.StageTimeout)*time.Second); err != nil {
		if ctx.Err() != nil {
			return 143, nil // the pod is being deleted
		}
		ex = &proto.Exit{Error: "the inputs never arrived: " + err.Error()}
	} else {
		ex = runJob(ctx, &job, args)
		if ctx.Err() != nil {
			return 143, nil
		}
	}
	if err := writeJSON(exitPath, ex); err != nil {
		return 3, err
	}
	switch {
	case ex.Error != "":
		fmt.Fprintln(os.Stderr, ex.Error)
		return 127, nil
	case ex.Signal != 0:
		return 128 + ex.Signal, nil
	}
	return ex.ExitCode, nil
}

// stage holds the pod open until the GAHP has collected the outputs, or
// for CollectTimeout after the job ended without that happening.
func stage() (int, error) {
	var job proto.Job
	if err := json.Unmarshal([]byte(os.Getenv(proto.Env)), &job); err != nil {
		return 2, fmt.Errorf("%s: %w", proto.Env, err)
	}
	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGTERM, syscall.SIGINT)
	defer stop()
	collected := filepath.Join(controlDir, proto.Collected)
	exitPath := filepath.Join(controlDir, proto.ExitFile)
	for !exists(collected) {
		if fi, err := os.Stat(exitPath); err == nil && job.CollectTimeout > 0 &&
			time.Since(fi.ModTime()) > time.Duration(job.CollectTimeout)*time.Second {
			return 3, fmt.Errorf("the outputs were not collected within %ds of the job ending", job.CollectTimeout)
		}
		select {
		case <-ctx.Done():
			return 143, nil
		case <-time.After(pollEvery):
		}
	}
	return 0, nil
}

// runJob fetches URL inputs, then runs argv and records how it ended.
func runJob(ctx context.Context, job *proto.Job, argv []string) *proto.Exit {
	for _, u := range job.URLs {
		if err := fetch(ctx, u); err != nil {
			return &proto.Exit{Error: fmt.Sprintf("fetching input %s: %v", u.URL, err)}
		}
	}
	if err := snapshot(); err != nil {
		return &proto.Exit{Error: err.Error()}
	}
	exe := argv[0]
	if job.StagedExecutable {
		p := filepath.Join(scratchDir, exe)
		if err := os.Chmod(p, 0o755); err != nil {
			return &proto.Exit{Error: fmt.Sprintf("executable %s: %v", exe, err)}
		}
		exe = p
	}
	cmd := exec.Command(exe, argv[1:]...)
	cmd.Dir = scratchDir
	cmd.Env = jobEnv()
	cmd.SysProcAttr = &syscall.SysProcAttr{Setpgid: true}
	var closers []io.Closer
	defer func() {
		for _, c := range closers {
			c.Close()
		}
	}()
	open := func(name string, write bool) (*os.File, error) {
		if name == "" {
			return os.OpenFile(os.DevNull, os.O_RDWR, 0)
		}
		p := filepath.Join(scratchDir, name)
		if write {
			return os.OpenFile(p, os.O_CREATE|os.O_WRONLY|os.O_APPEND, 0o644)
		}
		return os.Open(p)
	}
	var err error
	if cmd.Stdin, err = openTracked(open, job.Stdin, false, &closers); err != nil {
		return &proto.Exit{Error: fmt.Sprintf("stdin: %v", err)}
	}
	stdout, err := openTracked(open, job.Stdout, true, &closers)
	if err != nil {
		return &proto.Exit{Error: fmt.Sprintf("stdout: %v", err)}
	}
	cmd.Stdout = stdout
	if job.Stderr != "" && job.Stderr == job.Stdout {
		cmd.Stderr = stdout
	} else if cmd.Stderr, err = openTracked(open, job.Stderr, true, &closers); err != nil {
		return &proto.Exit{Error: fmt.Sprintf("stderr: %v", err)}
	}

	ooms := oomKills()
	start := time.Now()
	if err := cmd.Start(); err != nil {
		return &proto.Exit{Error: fmt.Sprintf("starting %s: %v", argv[0], err)}
	}
	done := make(chan struct{})
	var timedOut atomic.Bool
	go func() {
		var limit <-chan time.Time
		if job.MaxSeconds > 0 {
			t := time.NewTimer(time.Duration(job.MaxSeconds) * time.Second)
			defer t.Stop()
			limit = t.C
		}
		select {
		case <-done:
			return
		case <-ctx.Done():
		case <-limit:
			timedOut.Store(true)
		}
		// Terminate the whole process group, then kill what remains.
		_ = syscall.Kill(-cmd.Process.Pid, syscall.SIGTERM)
		select {
		case <-done:
		case <-time.After(10 * time.Second):
			_ = syscall.Kill(-cmd.Process.Pid, syscall.SIGKILL)
		}
	}()
	waitErr := cmd.Wait()
	close(done)
	ex := &proto.Exit{WallSeconds: time.Since(start).Seconds(), TimedOut: timedOut.Load()}
	if st := cmd.ProcessState; st != nil {
		ex.UserSeconds = st.UserTime().Seconds()
		ex.SysSeconds = st.SystemTime().Seconds()
		if ru, ok := st.SysUsage().(*syscall.Rusage); ok {
			ex.MaxRSSKB = int64(ru.Maxrss)
			if runtime.GOOS == "darwin" { // bytes there, KiB on Linux
				ex.MaxRSSKB /= 1024
			}
		}
		if ws, ok := st.Sys().(syscall.WaitStatus); ok && ws.Signaled() {
			ex.Signal = int(ws.Signal())
		} else {
			ex.ExitCode = st.ExitCode()
		}
	} else if waitErr != nil {
		ex.Error = waitErr.Error()
	}
	ex.OOMKilled = ex.Signal == int(syscall.SIGKILL) && oomKills() > ooms
	return ex
}

func openTracked(open func(string, bool) (*os.File, error), name string, write bool, closers *[]io.Closer) (*os.File, error) {
	f, err := open(name, write)
	if err != nil {
		return nil, err
	}
	*closers = append(*closers, f)
	return f, nil
}

// jobEnv is the container's environment (the job's, from the pod spec),
// minus the runner's own variable, plus _CONDOR_SCRATCH_DIR.
func jobEnv() []string {
	var env []string
	for _, kv := range os.Environ() {
		if strings.HasPrefix(kv, proto.Env+"=") || strings.HasPrefix(kv, "K8S_GAHP_RUNNER_") {
			continue
		}
		env = append(env, kv)
	}
	return append(env, "_CONDOR_SCRATCH_DIR="+scratchDir)
}

// oomKills reads the memory cgroup's OOM kill count (cgroup v2, then v1).
func oomKills() int64 {
	for _, f := range []string{"/sys/fs/cgroup/memory.events", "/sys/fs/cgroup/memory/memory.oom_control"} {
		b, err := os.ReadFile(f)
		if err != nil {
			continue
		}
		for _, line := range strings.Split(string(b), "\n") {
			if v, ok := strings.CutPrefix(line, "oom_kill "); ok {
				n, _ := strconv.ParseInt(strings.TrimSpace(v), 10, 64)
				return n
			}
		}
	}
	return 0
}

func fetch(ctx context.Context, u proto.URLInput) error {
	if u.Name == "" || strings.Contains(u.Name, "/") || u.Name == "." || u.Name == ".." {
		return fmt.Errorf("bad name %q", u.Name)
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, u.URL, nil)
	if err != nil {
		return err
	}
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return fmt.Errorf("HTTP %s", resp.Status)
	}
	f, err := os.OpenFile(filepath.Join(scratchDir, u.Name), os.O_CREATE|os.O_TRUNC|os.O_WRONLY, 0o644)
	if err != nil {
		return err
	}
	if _, err := io.Copy(f, resp.Body); err != nil {
		f.Close()
		return err
	}
	return f.Close()
}

type snapEntry struct {
	Size    int64 `json:"size"`
	ModNano int64 `json:"mod"`
}

// snapshot records the scratch directory's top-level files before the job.
func snapshot() error {
	m := map[string]snapEntry{}
	ents, err := os.ReadDir(scratchDir)
	if err != nil {
		return err
	}
	for _, e := range ents {
		if fi, err := e.Info(); err == nil && fi.Mode().IsRegular() {
			m[e.Name()] = snapEntry{fi.Size(), fi.ModTime().UnixNano()}
		}
	}
	return writeJSON(filepath.Join(controlDir, proto.Snapshot), m)
}

// ---- untar ----

// cleanRel validates a scratch-relative path from a tar entry or a request.
func cleanRel(name string) (string, error) {
	c := path.Clean(strings.TrimPrefix(name, "./"))
	if c == "." || path.IsAbs(c) || c == ".." || strings.HasPrefix(c, "../") {
		return "", fmt.Errorf("path %q leaves the scratch directory", name)
	}
	return c, nil
}

func untar(r io.Reader) error {
	done := filepath.Join(controlDir, proto.InputsDone)
	if exists(done) {
		// A repeated stage-in (the GAHP restarted after delivering): the
		// job may already be running on these files, so leave them.
		_, _ = io.Copy(io.Discard, r)
		fmt.Println("already staged")
		return nil
	}
	tr := tar.NewReader(r)
	for {
		h, err := tr.Next()
		if err == io.EOF {
			break
		}
		if err != nil {
			return err
		}
		rel, err := cleanRel(h.Name)
		if err != nil {
			return err
		}
		p := filepath.Join(scratchDir, filepath.FromSlash(rel))
		switch h.Typeflag {
		case tar.TypeDir:
			if err := os.MkdirAll(p, 0o755); err != nil {
				return err
			}
		case tar.TypeReg:
			if err := os.MkdirAll(filepath.Dir(p), 0o755); err != nil {
				return err
			}
			f, err := os.OpenFile(p, os.O_CREATE|os.O_TRUNC|os.O_WRONLY, fs.FileMode(h.Mode)&0o777|0o600)
			if err != nil {
				return err
			}
			if _, err := io.Copy(f, tr); err != nil {
				f.Close()
				return err
			}
			if err := f.Close(); err != nil {
				return err
			}
		default:
			return fmt.Errorf("unsupported tar entry %s (type %c)", h.Name, h.Typeflag)
		}
	}
	if err := giveToOwner(); err != nil {
		return err
	}
	return touch(done)
}

// The stager runs as the runner image's user, root, and the job as its own
// image's, often not root. Inputs the stager unpacked would be root's: a
// job could not make its executable executable, read an input sent with
// mode 0600, or write into an input directory. As HTCondor's starter gives
// a job's sandbox to the job's user, the runner records the job container's
// user as it starts, and the stager gives everything it unpacked to it.

func recordOwner() error {
	p := filepath.Join(controlDir, proto.Owner)
	tmp := p + ".tmp"
	if err := os.WriteFile(tmp, []byte(fmt.Sprintf("%d:%d\n", os.Getuid(), os.Getgid())), 0o644); err != nil {
		return err
	}
	return os.Rename(tmp, p)
}

func giveToOwner() error {
	// Only root can give files away. A stager that is not root runs as
	// the user the pod's security context gives every container.
	if geteuid() != 0 {
		return nil
	}
	p := filepath.Join(controlDir, proto.Owner)
	if err := waitFor(context.Background(), p, ownerWait); err != nil {
		return fmt.Errorf("the job container never recorded its user: %w", err)
	}
	b, err := os.ReadFile(p)
	if err != nil {
		return err
	}
	var uid, gid int
	if _, err := fmt.Sscanf(strings.TrimSpace(string(b)), "%d:%d", &uid, &gid); err != nil {
		return fmt.Errorf("%s: %q: %w", proto.Owner, b, err)
	}
	if uid == geteuid() {
		return nil
	}
	return filepath.WalkDir(scratchDir, func(p string, _ fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		return lchown(p, uid, gid)
	})
}

// ---- tar ----

// writeOutputs streams the requested outputs, then the exit record and the
// list of requested paths that did not exist.
func writeOutputs(w io.Writer, args []string) error {
	var paths []string
	if len(args) == 1 && args[0] == "--all" {
		var err error
		if paths, err = changedFiles(); err != nil {
			return err
		}
	} else {
		if len(args) > 0 && args[0] == "--" {
			args = args[1:]
		}
		paths = args
	}
	tw := tar.NewWriter(w)
	var missing []string
	for _, p := range paths {
		rel, err := cleanRel(p)
		if err != nil {
			return err
		}
		if strings.HasPrefix(rel+"/", proto.TarControlPrefix) {
			return fmt.Errorf("path %q is reserved", p)
		}
		root := filepath.Join(scratchDir, filepath.FromSlash(rel))
		fi, err := os.Stat(root) // a symlink named outright is followed
		if err != nil {
			missing = append(missing, p)
			continue
		}
		if !fi.IsDir() {
			err := addFile(tw, rel, root)
			if errors.Is(err, errNotRegular) {
				missing = append(missing, p+" (not a regular file)")
				continue
			}
			if err != nil {
				return err
			}
			continue
		}
		err = filepath.WalkDir(root, func(fp string, d fs.DirEntry, err error) error {
			if err != nil {
				return err
			}
			sub, _ := filepath.Rel(root, fp)
			name := path.Join(rel, filepath.ToSlash(sub))
			switch {
			case d.IsDir():
				return tw.WriteHeader(&tar.Header{Name: name + "/", Typeflag: tar.TypeDir, Mode: 0o755})
			case d.Type().IsRegular():
				if err := addFile(tw, name, fp); !errors.Is(err, errNotRegular) {
					return err
				}
				return nil
			default: // symlinks, FIFOs and devices inside a directory are skipped
				return nil
			}
		})
		if err != nil {
			return err
		}
	}
	// No exit record means the job container was killed outright; the
	// GAHP reads how from the container status.
	if exitRec, err := os.ReadFile(filepath.Join(controlDir, proto.ExitFile)); err == nil {
		if err := addBytes(tw, proto.TarExit, exitRec); err != nil {
			return err
		}
	}
	m, _ := json.Marshal(proto.Missing{Paths: missing})
	if err := addBytes(tw, proto.TarMissing, m); err != nil {
		return err
	}
	return tw.Close()
}

var errNotRegular = errors.New("not a regular file")

// addFile adds the regular file at p. The job leaves the scratch directory
// behind, so p may be anything: it is opened without blocking (a FIFO would
// block the open until a writer came, which never does) and checked to be
// a regular file through the open descriptor.
func addFile(tw *tar.Writer, name, p string) error {
	f, err := os.OpenFile(p, os.O_RDONLY|syscall.O_NONBLOCK|syscall.O_NOCTTY, 0)
	if err != nil {
		return err
	}
	defer f.Close()
	fi, err := f.Stat()
	if err != nil {
		return err
	}
	if !fi.Mode().IsRegular() {
		return errNotRegular
	}
	if err := syscall.SetNonblock(int(f.Fd()), false); err != nil {
		return err
	}
	if err := tw.WriteHeader(&tar.Header{Name: name, Typeflag: tar.TypeReg, Mode: int64(fi.Mode().Perm()), Size: fi.Size(), ModTime: fi.ModTime()}); err != nil {
		return err
	}
	// A file still growing past its stat size would corrupt the stream;
	// copy exactly the size announced.
	_, err = io.CopyN(tw, f, fi.Size())
	return err
}

func addBytes(tw *tar.Writer, name string, b []byte) error {
	if err := tw.WriteHeader(&tar.Header{Name: name, Typeflag: tar.TypeReg, Mode: 0o644, Size: int64(len(b))}); err != nil {
		return err
	}
	_, err := tw.Write(b)
	return err
}

// changedFiles lists top-level regular files that are new or modified since
// the snapshot, like the starter's default output transfer.
func changedFiles() ([]string, error) {
	before := map[string]snapEntry{}
	if b, err := os.ReadFile(filepath.Join(controlDir, proto.Snapshot)); err == nil {
		_ = json.Unmarshal(b, &before)
	}
	ents, err := os.ReadDir(scratchDir)
	if err != nil {
		return nil, err
	}
	var out []string
	for _, e := range ents {
		fi, err := e.Info()
		if err != nil || !fi.Mode().IsRegular() {
			continue
		}
		if old, ok := before[e.Name()]; ok && old.Size == fi.Size() && old.ModNano == fi.ModTime().UnixNano() {
			continue
		}
		out = append(out, e.Name())
	}
	sort.Strings(out)
	return out, nil
}

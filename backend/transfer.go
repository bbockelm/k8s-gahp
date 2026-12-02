package backend

import (
	"archive/tar"
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"os"
	"path"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/util/httpstream"
	"k8s.io/client-go/kubernetes"
	"k8s.io/client-go/kubernetes/scheme"
	"k8s.io/client-go/rest"
	"k8s.io/client-go/tools/remotecommand"

	"github.com/bbockelm/k8s-gahp/internal/jobspec"
	"github.com/bbockelm/k8s-gahp/internal/podspec"
	"github.com/bbockelm/k8s-gahp/internal/proto"
)

// Execer runs a command in a pod's container, streaming stdin and stdout.
type Execer interface {
	Exec(ctx context.Context, ns, pod, container string, cmd []string, stdin io.Reader, stdout io.Writer) error
}

// RESTExecer is the Kubernetes exec API: WebSocket, falling back to SPDY
// for API servers that do not speak it, as kubectl does.
type RESTExecer struct {
	Client kubernetes.Interface
	Config *rest.Config
}

// cappedBuffer keeps the first max bytes written. A cancelled exec returns
// while client-go may still be copying stderr into it, hence the lock.
type cappedBuffer struct {
	mu  sync.Mutex
	buf bytes.Buffer
	max int
}

func (c *cappedBuffer) Write(p []byte) (int, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if room := c.max - c.buf.Len(); room > 0 {
		if len(p) > room {
			c.buf.Write(p[:room])
		} else {
			c.buf.Write(p)
		}
	}
	return len(p), nil
}

func (c *cappedBuffer) String() string {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.buf.String()
}

func (e *RESTExecer) Exec(ctx context.Context, ns, pod, container string, cmd []string, stdin io.Reader, stdout io.Writer) error {
	req := e.Client.CoreV1().RESTClient().Post().Resource("pods").Namespace(ns).Name(pod).SubResource("exec").
		VersionedParams(&corev1.PodExecOptions{
			Container: container,
			Command:   cmd,
			Stdin:     stdin != nil,
			Stdout:    true,
			Stderr:    true,
		}, scheme.ParameterCodec)
	ws, err := remotecommand.NewWebSocketExecutor(e.Config, "GET", req.URL().String())
	if err != nil {
		return err
	}
	spdy, err := remotecommand.NewSPDYExecutor(e.Config, "POST", req.URL())
	if err != nil {
		return err
	}
	ex, err := remotecommand.NewFallbackExecutor(ws, spdy, func(err error) bool {
		return httpstream.IsUpgradeFailure(err) || httpstream.IsHTTPSProxyError(err)
	})
	if err != nil {
		return err
	}
	stderr := &cappedBuffer{max: 4096}
	err = ex.StreamWithContext(ctx, remotecommand.StreamOptions{Stdin: stdin, Stdout: stdout, Stderr: stderr})
	if err != nil {
		if msg := strings.TrimSpace(stderr.String()); msg != "" {
			return fmt.Errorf("%w: %s", err, msg)
		}
		return err
	}
	return nil
}

// writeInputs streams the job's local inputs as a tar archive.
func writeInputs(w io.Writer, inputs []jobspec.Input) error {
	tw := tar.NewWriter(w)
	for _, in := range inputs {
		fi, err := os.Stat(in.Local) // follow a symlink named outright
		if err != nil {
			return fmt.Errorf("input %s: %w", in.Local, err)
		}
		if !fi.IsDir() {
			if err := addFile(tw, in.Remote, in.Local, fi); err != nil {
				return err
			}
			continue
		}
		err = filepath.WalkDir(in.Local, func(p string, d fs.DirEntry, err error) error {
			if err != nil {
				return err
			}
			rel, _ := filepath.Rel(in.Local, p)
			name := path.Join(in.Remote, filepath.ToSlash(rel))
			if d.IsDir() {
				if name == "." {
					return nil
				}
				return tw.WriteHeader(&tar.Header{Name: name + "/", Typeflag: tar.TypeDir, Mode: 0o755})
			}
			info, err := os.Stat(p) // a symlinked file inside is sent as a file
			if err != nil || !info.Mode().IsRegular() {
				return nil
			}
			return addFile(tw, name, p, info)
		})
		if err != nil {
			return fmt.Errorf("input %s: %w", in.Local, err)
		}
	}
	return tw.Close()
}

func addFile(tw *tar.Writer, name, p string, fi fs.FileInfo) error {
	f, err := os.Open(p)
	if err != nil {
		return err
	}
	defer f.Close()
	if err := tw.WriteHeader(&tar.Header{Name: name, Typeflag: tar.TypeReg, Mode: int64(fi.Mode().Perm()), Size: fi.Size(), ModTime: fi.ModTime()}); err != nil {
		return err
	}
	_, err = io.CopyN(tw, f, fi.Size())
	return err
}

// target maps an output tar entry to its path on the access point, or ""
// to skip it.
func target(tr *podspec.Transfer, name string) (string, error) {
	c := path.Clean(name)
	if c == "." || path.IsAbs(c) || c == ".." || strings.HasPrefix(c, "../") {
		return "", fmt.Errorf("output entry %q leaves the job directory", name)
	}
	for _, o := range tr.Outputs {
		if c == o.Remote {
			return o.Local, nil
		}
		if rest, ok := strings.CutPrefix(c, o.Remote+"/"); ok {
			return filepath.Join(o.Local, filepath.FromSlash(rest)), nil
		}
	}
	if tr.AllOutputs && !strings.Contains(c, "/") && c != proto.Stdout && c != proto.Stderr {
		return filepath.Join(tr.Iwd, c), nil
	}
	return "", nil
}

// readOutputs unpacks an output tar stream into place and returns the
// runner's exit record (if the job container left one) and missing list.
func readOutputs(r io.Reader, tr *podspec.Transfer, mode fs.FileMode) (*Result, bool, error) {
	res := &Result{}
	var gotExit bool
	t := tar.NewReader(r)
	for {
		h, err := t.Next()
		if err == io.EOF {
			break
		}
		if err != nil {
			return nil, false, err
		}
		switch h.Name {
		case proto.TarExit:
			if err := json.NewDecoder(io.LimitReader(t, 1<<20)).Decode(&res.Exit); err != nil {
				return nil, false, fmt.Errorf("exit record: %w", err)
			}
			gotExit = true
			continue
		case proto.TarMissing:
			var m proto.Missing
			if err := json.NewDecoder(io.LimitReader(t, 1<<20)).Decode(&m); err != nil {
				return nil, false, fmt.Errorf("missing list: %w", err)
			}
			res.Missing = m.Paths
			continue
		}
		dst, err := target(tr, strings.TrimSuffix(h.Name, "/"))
		if err != nil {
			return nil, false, err
		}
		if dst == "" {
			continue
		}
		switch h.Typeflag {
		case tar.TypeDir:
			if err := os.MkdirAll(dst, withExec(mode)); err != nil {
				return nil, false, err
			}
		case tar.TypeReg:
			perm := mode
			if h.Mode&0o111 != 0 {
				perm = withExec(mode)
			}
			if err := writeAtomic(dst, t, perm); err != nil {
				return nil, false, fmt.Errorf("writing %s: %w", dst, err)
			}
		}
	}
	return res, gotExit, nil
}

// exitFromContainer describes a job container that ended without the
// runner recording how: killed with the runner, which an OOM kill does.
func exitFromContainer(t *corev1.ContainerStateTerminated) proto.Exit {
	if t.Reason == "OOMKilled" {
		return proto.Exit{Signal: 9, OOMKilled: true}
	}
	msg := fmt.Sprintf("the job container ended (exit code %d, %s) without the runner recording the job's exit", t.ExitCode, t.Reason)
	if m := strings.TrimSpace(t.Message); m != "" {
		msg += ": " + m
	}
	return proto.Exit{Error: msg}
}

// withExec adds execute permission wherever mode grants read: mode is the
// user's default file mode (0666 &^ umask).
func withExec(mode fs.FileMode) fs.FileMode { return mode | (mode&0o444)>>2 }

// writeAtomic writes r to p through a temporary file in the same
// directory, so a reader never sees a partial file and an existing
// symlink at p is replaced rather than followed.
func writeAtomic(p string, r io.Reader, perm fs.FileMode) error {
	if err := os.MkdirAll(filepath.Dir(p), 0o777); err != nil {
		return err
	}
	f, err := os.CreateTemp(filepath.Dir(p), ".k8s-gahp-*")
	if err != nil {
		return err
	}
	tmp := f.Name()
	if _, err := io.Copy(f, r); err != nil {
		f.Close()
		os.Remove(tmp)
		return err
	}
	if err := f.Chmod(perm); err != nil {
		f.Close()
		os.Remove(tmp)
		return err
	}
	if err := f.Close(); err != nil {
		os.Remove(tmp)
		return err
	}
	if err := os.Rename(tmp, p); err != nil {
		os.Remove(tmp)
		return err
	}
	return nil
}

// errStalled is the cause of a transfer abandoned for moving no data.
var errStalled = errors.New("no data moved")

// watchStall returns a context that is cancelled once progress has not
// been called for d. stop releases it.
func watchStall(parent context.Context, d time.Duration) (ctx context.Context, progress func(), stop func()) {
	ctx, cancel := context.WithCancelCause(parent)
	var last atomic.Int64
	last.Store(time.Now().UnixNano())
	done := make(chan struct{})
	go func() {
		t := time.NewTicker(max(d/10, time.Millisecond))
		defer t.Stop()
		for {
			select {
			case <-done:
				return
			case <-ctx.Done():
				return
			case <-t.C:
				if time.Since(time.Unix(0, last.Load())) > d {
					cancel(fmt.Errorf("%w for %v", errStalled, d))
					return
				}
			}
		}
	}()
	return ctx, func() { last.Store(time.Now().UnixNano()) }, func() { close(done); cancel(nil) }
}

// stallCause explains err by a stall, when one cancelled ctx.
func stallCause(ctx context.Context, err error) error {
	if c := context.Cause(ctx); errors.Is(c, errStalled) {
		return fmt.Errorf("%w (%v)", c, err)
	}
	return err
}

type progressReader struct {
	r        io.Reader
	progress func()
}

func (p progressReader) Read(b []byte) (int, error) {
	n, err := p.r.Read(b)
	if n > 0 {
		p.progress()
	}
	return n, err
}

type progressWriter struct {
	w        io.Writer
	progress func()
}

func (p progressWriter) Write(b []byte) (int, error) {
	n, err := p.w.Write(b)
	if n > 0 {
		p.progress()
	}
	return n, err
}

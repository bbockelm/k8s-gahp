package main

import (
	"archive/tar"
	"bytes"
	"encoding/json"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"reflect"
	"sort"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/bbockelm/k8s-gahp/internal/proto"
)

func setup(t *testing.T) {
	t.Helper()
	scratchDir, controlDir = t.TempDir(), t.TempDir()
	pollEvery = 10 * time.Millisecond
}

func tarOf(t *testing.T, files map[string]string) *bytes.Buffer {
	t.Helper()
	var buf bytes.Buffer
	tw := tar.NewWriter(&buf)
	names := make([]string, 0, len(files))
	for n := range files {
		names = append(names, n)
	}
	sort.Strings(names)
	for _, n := range names {
		if strings.HasSuffix(n, "/") {
			tw.WriteHeader(&tar.Header{Name: n, Typeflag: tar.TypeDir, Mode: 0o755})
			continue
		}
		tw.WriteHeader(&tar.Header{Name: n, Typeflag: tar.TypeReg, Mode: 0o644, Size: int64(len(files[n]))})
		tw.Write([]byte(files[n]))
	}
	tw.Close()
	return &buf
}

func readTar(t *testing.T, r io.Reader) map[string]string {
	t.Helper()
	out := map[string]string{}
	tr := tar.NewReader(r)
	for {
		h, err := tr.Next()
		if err == io.EOF {
			return out
		}
		if err != nil {
			t.Fatal(err)
		}
		b, _ := io.ReadAll(tr)
		out[h.Name] = string(b)
	}
}

// runAsync runs the job and returns a channel with run's result.
func runAsync(t *testing.T, job proto.Job, argv ...string) chan int {
	t.Helper()
	b, _ := json.Marshal(job)
	t.Setenv(proto.Env, string(b))
	ch := make(chan int, 1)
	go func() {
		code, err := run(append([]string{"--"}, argv...))
		if err != nil {
			t.Log("run:", err)
		}
		ch <- code
	}()
	return ch
}

func waitExit(t *testing.T) proto.Exit {
	t.Helper()
	p := filepath.Join(controlDir, proto.ExitFile)
	deadline := time.Now().Add(20 * time.Second)
	for !exists(p) {
		if time.Now().After(deadline) {
			t.Fatal("job never finished")
		}
		time.Sleep(10 * time.Millisecond)
	}
	var ex proto.Exit
	b, _ := os.ReadFile(p)
	if err := json.Unmarshal(b, &ex); err != nil {
		t.Fatal(err)
	}
	return ex
}

func TestFullCycle(t *testing.T) {
	setup(t)
	script := "#!/bin/sh\necho out:$1:$FOO; echo err >&2; cat; mkdir -p d/e; echo deep > d/e/f; echo r > result; exit 3\n"
	if err := untar(tarOf(t, map[string]string{"job.sh": script, proto.Stdin: "from-stdin\n", "sub/": "", "sub/in.txt": "x"})); err != nil {
		t.Fatal(err)
	}
	t.Setenv("FOO", "bar")
	ch := runAsync(t, proto.Job{Stdin: proto.Stdin, Stdout: proto.Stdout, Stderr: proto.Stderr, StagedExecutable: true, StageTimeout: 5, CollectTimeout: 30}, "job.sh", "a b")
	ex := waitExit(t)
	if ex.ExitCode != 3 || ex.Signal != 0 || ex.Error != "" {
		t.Fatalf("exit %+v", ex)
	}
	var buf bytes.Buffer
	if err := writeOutputs(&buf, []string{"--", proto.Stdout, proto.Stderr, "d", "result", "nope"}); err != nil {
		t.Fatal(err)
	}
	got := readTar(t, &buf)
	if got[proto.Stdout] != "out:a b:bar\nfrom-stdin\n" || got[proto.Stderr] != "err\n" || got["d/e/f"] != "deep\n" || got["result"] != "r\n" {
		t.Fatalf("outputs %q", got)
	}
	var m proto.Missing
	json.Unmarshal([]byte(got[proto.TarMissing]), &m)
	if !reflect.DeepEqual(m.Paths, []string{"nope"}) {
		t.Fatalf("missing %v", m.Paths)
	}
	if !strings.Contains(got[proto.TarExit], `"exitCode":3`) {
		t.Fatalf("exit record %s", got[proto.TarExit])
	}
	if code := <-ch; code != 3 {
		t.Fatalf("run exited %d, want the job's 3", code)
	}
	want := fmt.Sprintf("%d:%d\n", os.Getuid(), os.Getgid())
	if b, _ := os.ReadFile(filepath.Join(controlDir, proto.Owner)); string(b) != want {
		t.Fatalf("the runner recorded its user as %q, want %q", b, want)
	}
}

// asRootStager makes untar behave as the stager does in a pod: root,
// giving files away. It returns the chowns untar made.
func asRootStager(t *testing.T) *map[string][2]int {
	t.Helper()
	got := map[string][2]int{}
	oldChown, oldEuid, oldWait := lchown, geteuid, ownerWait
	lchown = func(p string, uid, gid int) error {
		rel, _ := filepath.Rel(scratchDir, p)
		got[rel] = [2]int{uid, gid}
		return nil
	}
	geteuid = func() int { return 0 }
	ownerWait = 2 * time.Second
	t.Cleanup(func() { lchown, geteuid, ownerWait = oldChown, oldEuid, oldWait })
	return &got
}

func TestUntarGivesInputsToTheJobUser(t *testing.T) {
	setup(t)
	got := asRootStager(t)
	// The job container records its user a moment after the stager starts.
	go func() {
		time.Sleep(50 * time.Millisecond)
		os.WriteFile(filepath.Join(controlDir, proto.Owner), []byte("1000:1001\n"), 0o644)
	}()
	if err := untar(tarOf(t, map[string]string{"glidein_startup.sh": "x", "conf/": "", "conf/token": "t", "a/b/c": "deep"})); err != nil {
		t.Fatal(err)
	}
	want := map[string][2]int{}
	for _, p := range []string{".", "glidein_startup.sh", "conf", "conf/token", "a", "a/b", "a/b/c"} {
		want[p] = [2]int{1000, 1001}
	}
	if !reflect.DeepEqual(*got, want) {
		t.Fatalf("chowns %v, want %v", *got, want)
	}
	if !exists(filepath.Join(controlDir, proto.InputsDone)) {
		t.Fatal("inputs not marked done")
	}
}

func TestUntarLeavesARootJobsInputsAlone(t *testing.T) {
	setup(t)
	got := asRootStager(t)
	os.WriteFile(filepath.Join(controlDir, proto.Owner), []byte("0:0\n"), 0o644)
	if err := untar(tarOf(t, map[string]string{"a": "1"})); err != nil {
		t.Fatal(err)
	}
	if len(*got) != 0 {
		t.Fatalf("chowned %v for a job that runs as root", *got)
	}
}

func TestUntarWithoutTheJobUserFails(t *testing.T) {
	setup(t)
	asRootStager(t)
	ownerWait = 50 * time.Millisecond
	err := untar(tarOf(t, map[string]string{"a": "1"}))
	if err == nil || !strings.Contains(err.Error(), "never recorded its user") {
		t.Fatalf("err %v", err)
	}
	if exists(filepath.Join(controlDir, proto.InputsDone)) {
		t.Fatal("inputs marked done although they are not the job's")
	}
}

func TestAllOutputsAndMergedStreams(t *testing.T) {
	setup(t)
	if err := untar(tarOf(t, map[string]string{"old.txt": "o", "changed.txt": "1"})); err != nil {
		t.Fatal(err)
	}
	ch := runAsync(t, proto.Job{Stdout: proto.Stdout, Stderr: proto.Stdout, StageTimeout: 5, CollectTimeout: 30},
		"/bin/sh", "-c", "echo 1; echo 2 >&2; echo 22 > changed.txt; echo n > new.txt")
	<-ch
	var buf bytes.Buffer
	if err := writeOutputs(&buf, []string{"--all"}); err != nil {
		t.Fatal(err)
	}
	got := readTar(t, &buf)
	delete(got, proto.TarExit)
	delete(got, proto.TarMissing)
	want := map[string]string{"changed.txt": "22\n", "new.txt": "n\n", proto.Stdout: "1\n2\n"}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("got %q want %q", got, want)
	}
}

func TestTimeoutAndSignal(t *testing.T) {
	setup(t)
	untar(tarOf(t, nil))
	ch := runAsync(t, proto.Job{MaxSeconds: 1, StageTimeout: 5, CollectTimeout: 30}, "/bin/sh", "-c", "sleep 30")
	ex := waitExit(t)
	if !ex.TimedOut || ex.Signal == 0 {
		t.Fatalf("exit %+v", ex)
	}
	if code := <-ch; code != 128+ex.Signal {
		t.Fatalf("run exited %d", code)
	}
}

func TestStartFailureIsRecorded(t *testing.T) {
	setup(t)
	untar(tarOf(t, nil))
	ch := runAsync(t, proto.Job{StageTimeout: 5, CollectTimeout: 30}, "/no/such/program")
	if ex := waitExit(t); ex.Error == "" {
		t.Fatalf("exit %+v", ex)
	}
	if code := <-ch; code != 127 {
		t.Fatalf("run exited %d", code)
	}
}

func TestStageTimeout(t *testing.T) {
	setup(t)
	ch := runAsync(t, proto.Job{Stdout: proto.Stdout, StageTimeout: 1, CollectTimeout: 30}, "/bin/sh", "-c", "echo ran")
	if code := <-ch; code != 127 {
		t.Fatalf("run exited %d, want 127", code)
	}
	if ex := waitExit(t); !strings.Contains(ex.Error, "inputs never arrived") {
		t.Fatalf("exit %+v", ex)
	}
	if exists(filepath.Join(scratchDir, proto.Stdout)) {
		t.Fatal("the job ran without inputs")
	}
}

func TestStageWaitsForCollection(t *testing.T) {
	setup(t)
	b, _ := json.Marshal(proto.Job{CollectTimeout: 1})
	t.Setenv(proto.Env, string(b))
	ch := make(chan int, 1)
	go func() { code, _ := stage(); ch <- code }()
	select {
	case <-ch:
		t.Fatal("stage exited before the job ended")
	case <-time.After(1500 * time.Millisecond): // no exit record: no timeout
	}
	touch(filepath.Join(controlDir, proto.Collected))
	if code := <-ch; code != 0 {
		t.Fatalf("stage exited %d", code)
	}

	setup(t)
	writeJSON(filepath.Join(controlDir, proto.ExitFile), proto.Exit{})
	if code, err := stage(); code != 3 || err == nil {
		t.Fatalf("stage after an uncollected job: %d %v", code, err)
	}
}

func TestTarWithoutExitRecord(t *testing.T) {
	setup(t)
	os.WriteFile(filepath.Join(scratchDir, "partial"), []byte("p"), 0o644)
	var buf bytes.Buffer
	if err := writeOutputs(&buf, []string{"--", "partial"}); err != nil {
		t.Fatal(err)
	}
	got := readTar(t, &buf)
	if _, ok := got[proto.TarExit]; ok || got["partial"] != "p" {
		t.Fatalf("got %q", got)
	}
}

func TestUntarIsOnceOnly(t *testing.T) {
	setup(t)
	if err := untar(tarOf(t, map[string]string{"a": "1"})); err != nil {
		t.Fatal(err)
	}
	if err := untar(tarOf(t, map[string]string{"a": "2"})); err != nil {
		t.Fatal(err)
	}
	if b, _ := os.ReadFile(filepath.Join(scratchDir, "a")); string(b) != "1" {
		t.Fatalf("second stage-in overwrote the inputs: %q", b)
	}
}

func TestUntarRejectsEscapes(t *testing.T) {
	for _, name := range []string{"../x", "/etc/x", "a/../../x"} {
		setup(t)
		if err := untar(tarOf(t, map[string]string{name: "x"})); err == nil {
			t.Errorf("%s accepted", name)
		}
	}
	setup(t)
	var buf bytes.Buffer
	tw := tar.NewWriter(&buf)
	tw.WriteHeader(&tar.Header{Name: "link", Typeflag: tar.TypeSymlink, Linkname: "/etc/passwd"})
	tw.Close()
	if err := untar(&buf); err == nil {
		t.Error("symlink accepted")
	}
}

func TestTarRefusesEscapesAndSkipsInnerSymlinks(t *testing.T) {
	setup(t)
	untar(tarOf(t, nil))
	writeJSON(filepath.Join(controlDir, proto.ExitFile), proto.Exit{})
	if err := writeOutputs(io.Discard, []string{"--", "../etc"}); err == nil {
		t.Error("../etc accepted")
	}
	if err := writeOutputs(io.Discard, []string{"--", proto.TarExit}); err == nil {
		t.Error("control name accepted")
	}
	os.MkdirAll(filepath.Join(scratchDir, "d"), 0o755)
	os.WriteFile(filepath.Join(scratchDir, "d", "real"), []byte("r"), 0o644)
	os.Symlink("/etc/passwd", filepath.Join(scratchDir, "d", "link"))
	var buf bytes.Buffer
	if err := writeOutputs(&buf, []string{"--", "d"}); err != nil {
		t.Fatal(err)
	}
	got := readTar(t, &buf)
	if _, ok := got["d/link"]; ok || got["d/real"] != "r" {
		t.Fatalf("got %q", got)
	}
}

// A FIFO left under an output's name does not block collection (which would
// hold one of the GAHP's transfer slots until the collect timeout): it is
// reported missing, and skipped inside a directory.
func TestTarDoesNotBlockOnFIFOs(t *testing.T) {
	setup(t)
	if err := syscall.Mkfifo(filepath.Join(scratchDir, "out"), 0o644); err != nil {
		t.Fatal(err)
	}
	os.MkdirAll(filepath.Join(scratchDir, "d"), 0o755)
	os.WriteFile(filepath.Join(scratchDir, "d", "ok"), []byte("ok"), 0o644)
	if err := syscall.Mkfifo(filepath.Join(scratchDir, "d", "fifo"), 0o644); err != nil {
		t.Fatal(err)
	}
	os.Symlink("out", filepath.Join(scratchDir, "link"))
	type res struct {
		got map[string]string
		err error
	}
	done := make(chan res, 1)
	go func() {
		var buf bytes.Buffer
		err := writeOutputs(&buf, []string{"--", "out", "link", "d"})
		done <- res{readTar(t, &buf), err}
	}()
	var r res
	select {
	case r = <-done:
	case <-time.After(10 * time.Second):
		t.Fatal("tar blocked on a FIFO")
	}
	if r.err != nil {
		t.Fatal(r.err)
	}
	if r.got["d/ok"] != "ok" {
		t.Fatalf("got %q", r.got)
	}
	if _, ok := r.got["d/fifo"]; ok {
		t.Fatal("a FIFO inside a directory was sent")
	}
	var m proto.Missing
	json.Unmarshal([]byte(r.got[proto.TarMissing]), &m)
	if !reflect.DeepEqual(m.Paths, []string{"out (not a regular file)", "link (not a regular file)"}) {
		t.Fatalf("missing %v", m.Paths)
	}
}

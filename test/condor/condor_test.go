// Package condor_test runs k8s_gahp under a real, miniature HTCondor pool
// (golang-htcondor's test harness), with condor_gridmanager driving the
// GAHP and k3s in Docker as the cluster. It skips without HTCondor or
// Docker; CI fails on a skip.
package condor_test

import (
	"context"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"strconv"
	"strings"
	"syscall"
	"testing"
	"time"

	htcondor "github.com/htcondor/golang-htcondor"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	"github.com/bbockelm/k8s-gahp/backend"
	"github.com/bbockelm/k8s-gahp/internal/testk3s"
)

var (
	cluster *testk3s.Cluster
	binDir  string
	skipWhy string
)

func TestMain(m *testing.M) {
	if _, err := exec.LookPath("condor_gridmanager"); err != nil {
		skipWhy = "condor_gridmanager not found in PATH"
	} else if err := testk3s.DockerError(); err != nil {
		skipWhy = err.Error()
	}
	if skipWhy != "" {
		fmt.Println("SKIP:", skipWhy)
		os.Exit(m.Run())
	}
	dir, _ := os.MkdirTemp("", "k8s-gahp-condor")
	binDir = filepath.Join(dir, "bin")
	cmd := exec.Command("go", "build", "-o", binDir+"/", "./cmd/k8s_gahp")
	cmd.Dir = testk3s.ModuleRoot()
	if out, err := cmd.CombinedOutput(); err != nil {
		fmt.Printf("go build: %v\n%s", err, out)
		os.Exit(1)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Minute)
	c, stop, err := testk3s.Start(ctx, dir)
	cancel()
	if err != nil {
		fmt.Println("starting k3s:", err)
		os.Exit(1)
	}
	cluster = c
	code := m.Run()
	stop()
	os.RemoveAll(dir)
	os.Exit(code)
}

type pool struct {
	t *testing.T
	h *htcondor.CondorTestHarness
}

func newPool(t *testing.T, extra string) *pool {
	t.Helper()
	if skipWhy != "" {
		t.Skip(skipWhy)
	}
	state := t.TempDir()
	p := &pool{t: t}
	p.h = htcondor.SetupCondorHarnessWithConfig(t, fmt.Sprintf(`
DAEMON_LIST = MASTER, COLLECTOR, SCHEDD

# grid_resource = batch kubernetes runs k8s_gahp; nothing else is changed.
KUBERNETES_GAHP = %s
K8S_GAHP_KUBECONFIG = %s
K8S_GAHP_RUNNER_IMAGE = %s
K8S_GAHP_DEFAULT_IMAGE = %s
K8S_GAHP_STATE_DIR = %s
K8S_GAHP_LOG = $(LOG)/K8sGahpLog
K8S_GAHP_DEBUG = true

GRIDMANAGER_JOB_PROBE_INTERVAL = 1
GRIDMANAGER_JOB_PROBE_RATE = 50
GRIDMANAGER_RESOURCE_PROBE_INTERVAL = 5
GRIDMANAGER_DEBUG = D_FULLDEBUG
%s
`, filepath.Join(binDir, "k8s_gahp"), cluster.Kubeconfig, testk3s.RunnerImage, testk3s.JobImage, state, extra))
	t.Cleanup(func() {
		if t.Failed() {
			p.dumpLogs()
		}
	})
	return p
}

func (p *pool) run(dir, name string, args ...string) string {
	p.t.Helper()
	cmd := exec.Command(name, args...)
	cmd.Dir = dir
	cmd.Env = append(os.Environ(), "CONDOR_CONFIG="+p.h.GetConfigFile())
	var stderr strings.Builder
	cmd.Stderr = &stderr
	out, err := cmd.Output()
	if err != nil {
		p.t.Fatalf("%s %s: %v\nstdout: %s\nstderr: %s", name, strings.Join(args, " "), err, out, stderr.String())
	}
	return string(out)
}

func (p *pool) dumpLogs() {
	files, _ := filepath.Glob(filepath.Join(p.h.GetLogDir(), "*"))
	for _, f := range files {
		base := filepath.Base(f)
		if !strings.HasPrefix(base, "Gridmanager") && base != "K8sGahpLog" && base != "SchedLog" {
			continue
		}
		data, _ := os.ReadFile(f)
		if len(data) > 20000 {
			data = data[len(data)-20000:]
		}
		p.t.Logf("==== %s ====\n%s", base, data)
	}
}

func (p *pool) submit(dir, subFile string) string {
	p.t.Helper()
	out := p.run(dir, "condor_submit", subFile)
	m := regexp.MustCompile(`submitted to cluster (\d+)`).FindStringSubmatch(out)
	if m == nil {
		p.t.Fatalf("condor_submit output: %s", out)
	}
	return m[1]
}

func (p *pool) waitEvent(logPath, code string, timeout time.Duration) string {
	p.t.Helper()
	deadline := time.Now().Add(timeout)
	re := regexp.MustCompile(`(?m)^` + code + ` \(`)
	for {
		data, _ := os.ReadFile(logPath)
		if re.Match(data) {
			return string(data)
		}
		if time.Now().After(deadline) {
			p.t.Fatalf("no event %s in %s after %v; log:\n%s", code, logPath, timeout, data)
		}
		time.Sleep(500 * time.Millisecond)
	}
}

func (p *pool) attr(dir, cluster, name string) string {
	p.t.Helper()
	return strings.TrimSpace(p.run(dir, "condor_q", cluster, "-af", name))
}

func (p *pool) waitAttr(dir, cluster, name string, ok func(string) bool, timeout time.Duration) string {
	p.t.Helper()
	deadline := time.Now().Add(timeout)
	for {
		v := p.attr(dir, cluster, name)
		if ok(v) {
			return v
		}
		if time.Now().After(deadline) {
			p.t.Fatalf("job %s: %s is %q", cluster, name, v)
		}
		time.Sleep(500 * time.Millisecond)
	}
}

func writeFile(t *testing.T, p, s string, mode os.FileMode) {
	t.Helper()
	if err := os.MkdirAll(filepath.Dir(p), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(p, []byte(s), mode); err != nil {
		t.Fatal(err)
	}
}

func read(t *testing.T, p string) string {
	t.Helper()
	b, err := os.ReadFile(p)
	if err != nil {
		t.Fatal(err)
	}
	return string(b)
}

func TestJobRunsAndReturnsOutputs(t *testing.T) {
	p := newPool(t, "")
	dir := t.TempDir()
	writeFile(t, filepath.Join(dir, "job.sh"), "#!/bin/sh\necho \"hello $1 from $(hostname)\"\ncat input.txt > result.txt\nmkdir -p out/deep && echo leaf > out/deep/leaf\nexit 7\n", 0o755)
	writeFile(t, filepath.Join(dir, "input.txt"), "from the access point\n", 0o644)
	writeFile(t, filepath.Join(dir, "job.sub"), `universe = grid
grid_resource = batch kubernetes
executable = job.sh
arguments = "'big world'"
transfer_input_files = input.txt
transfer_output_files = result.txt, out
transfer_output_remaps = "result.txt = results/result.txt"
output = job.out
error = job.err
log = job.log
request_memory = 64
queue
`, 0o644)
	cl := p.submit(dir, "job.sub")
	log := p.waitEvent(filepath.Join(dir, "job.log"), "005", 4*time.Minute)
	if !strings.Contains(log, "(return value 7)") {
		t.Fatalf("terminate event: %s", log)
	}
	if got := read(t, filepath.Join(dir, "job.out")); !strings.HasPrefix(got, "hello big world from condor-") {
		t.Errorf("stdout %q", got)
	}
	if got := read(t, filepath.Join(dir, "results", "result.txt")); got != "from the access point\n" {
		t.Errorf("result %q", got)
	}
	if got := read(t, filepath.Join(dir, "out", "deep", "leaf")); got != "leaf\n" {
		t.Errorf("directory output %q", got)
	}
	if !strings.Contains(log, "kubernetes/default/condor-") {
		t.Errorf("no grid submit event with the pod id: %s", log)
	}
	_ = cl
}

func TestBadImageIsHeld(t *testing.T) {
	p := newPool(t, "")
	dir := t.TempDir()
	writeFile(t, filepath.Join(dir, "job.sub"), `universe = grid
grid_resource = batch kubernetes
executable = /bin/true
transfer_executable = false
+remote_k8s_image = "Not A Valid Image!"
log = job.log
queue
`, 0o644)
	cl := p.submit(dir, "job.sub")
	p.waitEvent(filepath.Join(dir, "job.log"), "012", 3*time.Minute)
	reason := p.waitAttr(dir, cl, "HoldReason", func(s string) bool { return s != "undefined" && s != "" }, time.Minute)
	if !strings.Contains(reason, "InvalidImageName") {
		t.Fatalf("HoldReason %q", reason)
	}
}

func podFor(t *testing.T, p *pool, dir, cl string) (ns, name string) {
	t.Helper()
	gid := p.waitAttr(dir, cl, "GridJobId", func(s string) bool { return strings.Contains(s, "kubernetes/") }, 3*time.Minute)
	f := strings.Fields(gid)
	ns, name, err := backend.ParseJobID(f[len(f)-1])
	if err != nil {
		t.Fatal(err)
	}
	return ns, name
}

func TestCondorRmDeletesThePod(t *testing.T) {
	p := newPool(t, "")
	dir := t.TempDir()
	writeFile(t, filepath.Join(dir, "job.sub"), `universe = grid
grid_resource = batch kubernetes
executable = /bin/sleep
transfer_executable = false
arguments = 600
log = job.log
queue
`, 0o644)
	cl := p.submit(dir, "job.sub")
	ns, name := podFor(t, p, dir, cl)
	p.waitAttr(dir, cl, "JobStatus", func(s string) bool { return s == "2" }, 3*time.Minute)
	p.run(dir, "condor_rm", cl)
	deadline := time.Now().Add(2 * time.Minute)
	for {
		_, err := cluster.Client.CoreV1().Pods(ns).Get(context.Background(), name, metav1.GetOptions{})
		if apierrors.IsNotFound(err) {
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("pod %s/%s still exists after condor_rm (%v)", ns, name, err)
		}
		time.Sleep(time.Second)
	}
}

// The gridmanager restarts a GAHP that dies; the new one finishes the job
// from what is recorded on the pod.
func TestGAHPKilledMidJob(t *testing.T) {
	p := newPool(t, "")
	dir := t.TempDir()
	writeFile(t, filepath.Join(dir, "job.sub"), `universe = grid
grid_resource = batch kubernetes
executable = /bin/sh
transfer_executable = false
arguments = "-c 'sleep 15; echo survived'"
output = job.out
log = job.log
queue
`, 0o644)
	cl := p.submit(dir, "job.sub")
	p.waitAttr(dir, cl, "JobStatus", func(s string) bool { return s == "2" }, 3*time.Minute)
	out, err := exec.Command("pgrep", "-f", filepath.Join(binDir, "k8s_gahp")).Output()
	if err != nil {
		t.Fatalf("no k8s_gahp process: %v", err)
	}
	pids := strings.Fields(string(out))
	for _, s := range pids {
		pid, _ := strconv.Atoi(s)
		_ = syscall.Kill(pid, syscall.SIGKILL)
	}
	p.waitEvent(filepath.Join(dir, "job.log"), "005", 4*time.Minute)
	if got := read(t, filepath.Join(dir, "job.out")); got != "survived\n" {
		t.Fatalf("stdout %q", got)
	}
	out, _ = exec.Command("pgrep", "-f", filepath.Join(binDir, "k8s_gahp")).Output()
	if len(strings.Fields(string(out))) == 0 || strings.Join(strings.Fields(string(out)), " ") == strings.Join(pids, " ") {
		t.Fatalf("the GAHP was not restarted (before %v, after %q)", pids, out)
	}
}

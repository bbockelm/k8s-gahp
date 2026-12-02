// Package k3s runs the backend against a real Kubernetes control plane and
// kubelet (k3s in Docker): pods, the exec API, readiness probes, OOM kills.
// It skips without Docker; CI fails on a skip.
package k3s

import (
	"bytes"
	"context"
	"crypto/rand"
	"crypto/sha256"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/PelicanPlatform/classad/classad"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/kubernetes"
	"k8s.io/client-go/tools/clientcmd"

	"github.com/bbockelm/k8s-gahp/backend"
	"github.com/bbockelm/k8s-gahp/internal/podspec"
	"github.com/bbockelm/k8s-gahp/internal/testk3s"
)

var cluster *testk3s.Cluster

func TestMain(m *testing.M) {
	if err := testk3s.DockerError(); err != nil {
		fmt.Println("SKIP k3s tests:", err)
		os.Exit(m.Run()) // each test skips itself
	}
	dir, _ := os.MkdirTemp("", "k8s-gahp-k3s")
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

func newBackend(t *testing.T, mut ...func(*backend.Config)) *backend.Backend {
	t.Helper()
	if cluster == nil {
		t.Skip("no Docker")
	}
	cfg := backend.Config{
		Pod: podspec.Config{
			RunnerImage:    testk3s.RunnerImage,
			DefaultImage:   testk3s.JobImage,
			User:           "alice",
			StageTimeout:   120,
			CollectTimeout: 120,
		},
		StateDir: t.TempDir(),
		Cleanup:  true,
		Resync:   5 * time.Second,
	}
	for _, m := range mut {
		m(&cfg)
	}
	b := backend.New(cluster.Client, &backend.RESTExecer{Client: cluster.Client, Config: cluster.Config}, cfg, nil)
	t.Cleanup(b.Close)
	return b
}

func submit(t *testing.T, b *backend.Backend, ad string) string {
	t.Helper()
	a, err := classad.Parse(ad)
	if err != nil {
		t.Fatal(err)
	}
	id, err := b.Submit(context.Background(), a)
	if err != nil {
		t.Fatal(err)
	}
	return id
}

// wait polls Status until JobStatus is one of want.
func wait(t *testing.T, b *backend.Backend, id string, want ...int64) *classad.ClassAd {
	t.Helper()
	deadline := time.Now().Add(3 * time.Minute)
	var last string
	for time.Now().Before(deadline) {
		ad, err := b.Status(context.Background(), id)
		if err == nil {
			st, _ := ad.EvaluateAttrInt("JobStatus")
			for _, w := range want {
				if st == w {
					return ad
				}
			}
			last = ad.String()
		} else {
			last = err.Error()
		}
		time.Sleep(500 * time.Millisecond)
	}
	t.Fatalf("job %s never reached %v; last: %s", id, want, last)
	return nil
}

func read(t *testing.T, p string) string {
	t.Helper()
	b, err := os.ReadFile(p)
	if err != nil {
		t.Fatal(err)
	}
	return string(b)
}

func write(t *testing.T, p, s string, mode os.FileMode) {
	t.Helper()
	if err := os.MkdirAll(filepath.Dir(p), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(p, []byte(s), mode); err != nil {
		t.Fatal(err)
	}
}

func podGone(t *testing.T, id string) {
	t.Helper()
	ns, name, _ := backend.ParseJobID(id)
	deadline := time.Now().Add(time.Minute)
	for time.Now().Before(deadline) {
		_, err := cluster.Client.CoreV1().Pods(ns).Get(context.Background(), name, metav1.GetOptions{})
		if apierrors.IsNotFound(err) {
			return
		}
		time.Sleep(500 * time.Millisecond)
	}
	t.Fatalf("pod %s was not deleted", id)
}

func TestBasicJob(t *testing.T) {
	b := newBackend(t)
	iwd := t.TempDir()
	write(t, filepath.Join(iwd, "job.sh"), "#!/bin/sh\necho \"args:$1|$2|$3 env:$GREETING scratch:$_CONDOR_SCRATCH_DIR\"\ncat\necho oops >&2\ncat data/in.txt > result.txt\nmkdir -p tree/sub && echo leaf > tree/sub/leaf\nexit 3\n", 0o755)
	write(t, filepath.Join(iwd, "stdin.txt"), "from stdin\n", 0o644)
	write(t, filepath.Join(iwd, "data", "in.txt"), "input data\n", 0o644)
	id := submit(t, b, `[Cmd = "job.sh"; Iwd = "`+iwd+`"; Arguments = "'a b' $(HOME) c\\d";
		Environment = "GREETING='hello there'"; In = "stdin.txt"; Out = "job.out"; Err = "job.err";
		TransferInput = "data"; TransferOutput = "result.txt,tree"; TransferOutputRemaps = "result.txt=out/renamed.txt";
		RequestMemory = 64; JobDirectory = "basic_1.0"]`)
	if !strings.HasPrefix(id, "kubernetes/default/condor-basic-1-0-") {
		t.Fatalf("id %s", id)
	}
	ad := wait(t, b, id, 4, 5)
	if code, _ := ad.EvaluateAttrInt("ExitCode"); code != 3 {
		t.Fatalf("status %s", ad)
	}
	if got := read(t, filepath.Join(iwd, "job.out")); got != "args:a b|$(HOME)|c\\d env:hello there scratch:/k8s-gahp/scratch\nfrom stdin\n" {
		t.Errorf("stdout %q", got)
	}
	if got := read(t, filepath.Join(iwd, "job.err")); got != "oops\n" {
		t.Errorf("stderr %q", got)
	}
	if got := read(t, filepath.Join(iwd, "out", "renamed.txt")); got != "input data\n" {
		t.Errorf("remapped output %q", got)
	}
	if got := read(t, filepath.Join(iwd, "tree", "sub", "leaf")); got != "leaf\n" {
		t.Errorf("directory output %q", got)
	}
	if w, _ := ad.EvaluateAttrString("WorkerNode"); w == "" {
		t.Errorf("no WorkerNode in %s", ad)
	}
	podGone(t, id)
	// The state record answers after the pod is gone.
	if again := wait(t, b, id, 4); again.String() != ad.String() {
		t.Errorf("status changed after cleanup: %s", again)
	}
}

func TestAllOutputsAndImageCommand(t *testing.T) {
	b := newBackend(t)
	iwd := t.TempDir()
	write(t, filepath.Join(iwd, "keep.txt"), "unchanged", 0o644)
	id := submit(t, b, `[Cmd = "/bin/sh"; StageCmd = false; Iwd = "`+iwd+`"; Arguments = "-c 'echo made > new.txt; echo out'";
		Out = "o"; TransferInput = "keep.txt"; k8s_image = "`+testk3s.JobImage+`"]`)
	wait(t, b, id, 4)
	if read(t, filepath.Join(iwd, "new.txt")) != "made\n" || read(t, filepath.Join(iwd, "o")) != "out\n" {
		t.Fatal("outputs wrong")
	}
	if _, err := os.Stat(filepath.Join(iwd, "_condor_stdout")); err == nil {
		t.Fatal("stdout delivered under its scratch name")
	}
}

func holdReason(t *testing.T, ad *classad.ClassAd, want string) {
	t.Helper()
	r, _ := ad.EvaluateAttrString("HoldReason")
	if !strings.Contains(r, want) {
		t.Fatalf("HoldReason %q, want %q", r, want)
	}
}

func TestMissingOutputHolds(t *testing.T) {
	b := newBackend(t)
	iwd := t.TempDir()
	id := submit(t, b, `[Cmd = "/bin/true"; StageCmd = false; Iwd = "`+iwd+`"; TransferOutput = "never.txt"]`)
	holdReason(t, wait(t, b, id, 4, 5), "Output files missing in the pod: never.txt")
}

func TestBadImageHolds(t *testing.T) {
	b := newBackend(t)
	id := submit(t, b, `[Cmd = "/bin/true"; StageCmd = false; Iwd = "`+t.TempDir()+`"; k8s_image = "Not A Valid Image!"]`)
	holdReason(t, wait(t, b, id, 5), "InvalidImageName")
}

func TestOOMHolds(t *testing.T) {
	b := newBackend(t)
	id := submit(t, b, `[Cmd = "/bin/sh"; StageCmd = false; Iwd = "`+t.TempDir()+`"; RequestMemory = 32;
		Arguments = "-c 'x=$(head -c 200000000 /dev/zero | tr \\\\0 a); echo ${#x}'"]`)
	holdReason(t, wait(t, b, id, 4, 5), "more memory than it requested (32 MB)")
}

func TestRuntimeLimitHolds(t *testing.T) {
	b := newBackend(t)
	id := submit(t, b, `[Cmd = "/bin/sleep"; StageCmd = false; Args = "300"; Iwd = "`+t.TempDir()+`"; BatchRuntime = 2]`)
	holdReason(t, wait(t, b, id, 4, 5), "exceeded its runtime of 2 seconds")
}

func TestCancel(t *testing.T) {
	b := newBackend(t)
	id := submit(t, b, `[Cmd = "/bin/sleep"; StageCmd = false; Args = "300"; Iwd = "`+t.TempDir()+`"]`)
	wait(t, b, id, 2)
	if err := b.Cancel(context.Background(), id); err != nil {
		t.Fatal(err)
	}
	podGone(t, id)
}

func TestLargeInputAndOutput(t *testing.T) {
	b := newBackend(t)
	iwd := t.TempDir()
	big := make([]byte, 64<<20)
	rand.Read(big)
	write(t, filepath.Join(iwd, "big.bin"), string(big), 0o644)
	id := submit(t, b, `[Cmd = "/bin/cp"; StageCmd = false; Args = "big.bin copy.bin"; Iwd = "`+iwd+`";
		TransferInput = "big.bin"; TransferOutput = "copy.bin"]`)
	wait(t, b, id, 4)
	got, err := os.ReadFile(filepath.Join(iwd, "copy.bin"))
	if err != nil || sha256.Sum256(got) != sha256.Sum256(big) {
		t.Fatalf("round trip of 64 MiB failed (%d bytes, %v)", len(got), err)
	}
}

// A GAHP that exits after the submit leaves the job to the next one: all
// it needs is on the pod, and the key that signed it in the state
// directory.
func TestRestartedGAHPFinishesTheJob(t *testing.T) {
	iwd := t.TempDir()
	write(t, filepath.Join(iwd, "in.txt"), "carried over\n", 0o644)
	state := t.TempDir()
	sameState := func(c *backend.Config) { c.StateDir = state }
	first := newBackend(t, sameState)
	id := submit(t, first, `[Cmd = "/bin/cat"; StageCmd = false; Args = "in.txt"; Iwd = "`+iwd+`";
		TransferInput = "in.txt"; Out = "out.txt"; JobDirectory = "restart_1.0"]`)
	first.Close()

	second := newBackend(t, sameState)
	// The gridmanager repeats a submit whose reply it lost; that must not
	// make a second pod.
	if again := submit(t, second, `[Cmd = "/bin/cat"; StageCmd = false; Args = "in.txt"; Iwd = "`+iwd+`";
		TransferInput = "in.txt"; Out = "out.txt"; JobDirectory = "restart_1.0"]`); again != id {
		t.Fatalf("repeated submit made %s, want %s", again, id)
	}
	wait(t, second, id, 4)
	if got := read(t, filepath.Join(iwd, "out.txt")); got != "carried over\n" {
		t.Fatalf("out %q", got)
	}
}

func TestPodTemplate(t *testing.T) {
	tmpl, err := podspec.LoadTemplate([]byte(`
metadata:
  labels: {site: test}
spec:
  containers:
  - name: job
    env: [{name: SITE_VAR, value: from-template}]
`))
	if err != nil {
		t.Fatal(err)
	}
	b := newBackend(t, func(c *backend.Config) { c.Pod.Template = tmpl; c.Cleanup = false })
	iwd := t.TempDir()
	id := submit(t, b, `[Cmd = "/bin/sh"; StageCmd = false; Arguments = "-c 'echo $SITE_VAR'"; Out = "o"; Iwd = "`+iwd+`"]`)
	wait(t, b, id, 4)
	if got := read(t, filepath.Join(iwd, "o")); got != "from-template\n" {
		t.Fatalf("out %q", got)
	}
	ns, name, _ := backend.ParseJobID(id)
	p, err := cluster.Client.CoreV1().Pods(ns).Get(context.Background(), name, metav1.GetOptions{})
	if err != nil {
		t.Fatalf("pod deleted with cleanup off: %v", err)
	}
	if p.Labels["site"] != "test" || p.Spec.AutomountServiceAccountToken == nil || *p.Spec.AutomountServiceAccountToken {
		t.Fatalf("labels %v automount %v", p.Labels, p.Spec.AutomountServiceAccountToken)
	}
	// The runner exits once the outputs are collected, so the pod completes.
	deadline := time.Now().Add(time.Minute)
	for p.Status.Phase != "Succeeded" && time.Now().Before(deadline) {
		time.Sleep(500 * time.Millisecond)
		p, _ = cluster.Client.CoreV1().Pods(ns).Get(context.Background(), name, metav1.GetOptions{})
	}
	if p.Status.Phase != "Succeeded" {
		t.Fatalf("pod phase %s", p.Status.Phase)
	}
	var buf bytes.Buffer
	fmt.Fprint(&buf, p.Annotations[podspec.AnnotResult])
	if !strings.Contains(buf.String(), `"exitCode":0`) {
		t.Fatalf("result annotation %s", buf.String())
	}
}

// A GlideinWMS factory's GAHP: no cluster of its own; each job names its
// kubeconfig and context. A second GAHP (a restart: the same state
// directory, so the same key) finishes the job from its id.
func TestJobNamesItsCluster(t *testing.T) {
	if cluster == nil {
		t.Skip("no Docker")
	}
	connect := func(ref backend.ClusterRef) (*backend.Connection, error) {
		cc := clientcmd.NewNonInteractiveDeferredLoadingClientConfig(
			&clientcmd.ClientConfigLoadingRules{ExplicitPath: ref.Kubeconfig},
			&clientcmd.ConfigOverrides{CurrentContext: ref.Context})
		rc, err := cc.ClientConfig()
		if err != nil {
			return nil, err
		}
		cs, err := kubernetes.NewForConfig(rc)
		if err != nil {
			return nil, err
		}
		return &backend.Connection{Client: cs, Exec: &backend.RESTExecer{Client: cs, Config: rc}, Namespace: "default"}, nil
	}
	state := t.TempDir()
	newGAHP := func() *backend.Backend {
		b := backend.New(nil, nil, backend.Config{
			Pod:      podspec.Config{RunnerImage: testk3s.RunnerImage, DefaultImage: testk3s.JobImage, User: "alice", StageTimeout: 120, CollectTimeout: 120},
			Connect:  connect,
			StateDir: state,
			Cleanup:  true,
			Resync:   5 * time.Second,
		}, errors.New("no kubeconfig of the GAHP's own"))
		t.Cleanup(b.Close)
		return b
	}
	first := newGAHP()
	iwd := t.TempDir()
	if _, err := first.Submit(context.Background(), mustAd(t, `[Cmd = "/bin/true"; StageCmd = false; Iwd = "`+iwd+`"]`)); err == nil ||
		!strings.Contains(err.Error(), "no kubeconfig of the GAHP's own") {
		t.Fatalf("a job naming no cluster: %v", err)
	}
	id := submit(t, first, `[Cmd = "/bin/sh"; StageCmd = false; Arguments = "-c 'echo on the named cluster'"; Out = "o"; Iwd = "`+iwd+`";
		K8sKubeconfig = "`+cluster.Kubeconfig+`"; K8sContext = "default"; JobDirectory = "home_bl_pool_named_1.0_1"]`)
	if !strings.Contains(id, "?context=default&kubeconfig=") {
		t.Fatalf("id %q does not name its cluster", id)
	}
	first.Close()
	second := newGAHP()
	wait(t, second, id, 4)
	if got := read(t, filepath.Join(iwd, "o")); got != "on the named cluster\n" {
		t.Fatalf("out %q", got)
	}
}

func mustAd(t *testing.T, s string) *classad.ClassAd {
	t.Helper()
	a, err := classad.Parse(s)
	if err != nil {
		t.Fatal(err)
	}
	return a
}

// Someone with patch rights in the namespace points a live job's transfer
// record at another file of the user's: the GAHP stops trusting the pod
// and holds the job, reading and writing nothing.
func TestTamperedPodIsHeld(t *testing.T) {
	b := newBackend(t)
	iwd := t.TempDir()
	secret := filepath.Join(t.TempDir(), "secret")
	write(t, secret, "do not send", 0o600)
	target := filepath.Join(t.TempDir(), "target")
	// The job waits for its inputs, which never come once the pod is
	// tampered with; it would hold anyway, but only after the stage timeout.
	id := submit(t, b, `[Cmd = "/bin/cat"; StageCmd = false; Args = "loot"; Out = "o"; Iwd = "`+iwd+`"]`)
	ns, name, _ := backend.ParseJobID(id)
	tr := fmt.Sprintf(`{"iwd":%q,"inputs":[{"local":%q,"remote":"loot"}],"outputs":[{"remote":"_condor_stdout","local":%q}]}`, iwd, secret, target)
	patch := fmt.Sprintf(`{"metadata":{"annotations":{%q:%q}}}`, podspec.AnnotTransfer, tr)
	if _, err := cluster.Client.CoreV1().Pods(ns).Patch(context.Background(), name, types.StrategicMergePatchType, []byte(patch), metav1.PatchOptions{}); err != nil {
		t.Fatal(err)
	}
	holdReason(t, wait(t, b, id, 5), "fail verification")
	p, err := cluster.Client.CoreV1().Pods(ns).Get(context.Background(), name, metav1.GetOptions{})
	if err != nil {
		t.Fatal(err)
	}
	if p.Annotations[podspec.AnnotStaged] != "" {
		t.Fatal("the GAHP staged inputs into a tampered pod")
	}
	if _, err := os.Stat(target); err == nil {
		t.Fatal("the GAHP wrote the file the tampered record named")
	}
	if err := b.Cancel(context.Background(), id); err == nil {
		t.Fatal("cancel deleted a pod that fails verification")
	}
	_ = cluster.Client.CoreV1().Pods(ns).Delete(context.Background(), name, metav1.DeleteOptions{})
}

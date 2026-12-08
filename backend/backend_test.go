package backend

import (
	"archive/tar"
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/PelicanPlatform/classad/classad"
	authzv1 "k8s.io/api/authorization/v1"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/kubernetes/fake"
	k8stesting "k8s.io/client-go/testing"

	"github.com/bbockelm/golang-gahp/blahtest"

	"github.com/bbockelm/k8s-gahp/internal/jobspec"
	"github.com/bbockelm/k8s-gahp/internal/podspec"
	"github.com/bbockelm/k8s-gahp/internal/proto"
)

func attrInt(t *testing.T, ad *classad.ClassAd, name string) int64 {
	t.Helper()
	n, ok := ad.EvaluateAttrInt(name)
	if !ok {
		t.Fatalf("%s missing from %s", name, ad)
	}
	return n
}

func attrStr(ad *classad.ClassAd, name string) string {
	s, _ := ad.EvaluateAttrString(name)
	return s
}

func pod(phase corev1.PodPhase, annotations map[string]string, statuses ...corev1.ContainerStatus) *corev1.Pod {
	return &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{Namespace: "ns", Name: "p", Annotations: annotations},
		Status:     corev1.PodStatus{Phase: phase, ContainerStatuses: statuses},
	}
}

func resultAnnot(t *testing.T, r Result, tr podspec.Transfer) map[string]string {
	rb, _ := json.Marshal(r)
	tb, _ := json.Marshal(tr)
	return map[string]string{podspec.AnnotResult: string(rb), podspec.AnnotTransfer: string(tb)}
}

func TestPodStatus(t *testing.T) {
	id := "kubernetes/ns/p"
	tr := podspec.Transfer{MemoryMB: 100, MaxSeconds: 60}
	cases := []struct {
		name   string
		pod    *corev1.Pod
		status int64
		reason string
	}{
		{"pending", pod(corev1.PodPending, nil), 1, ""},
		{"bad image", pod(corev1.PodPending, nil, corev1.ContainerStatus{Name: "job", State: corev1.ContainerState{Waiting: &corev1.ContainerStateWaiting{Reason: "ImagePullBackOff", Message: "pull access denied"}}}), 5, "ImagePullBackOff: pull access denied"},
		{"pulling", pod(corev1.PodPending, nil, corev1.ContainerStatus{Name: "job", State: corev1.ContainerState{Waiting: &corev1.ContainerStateWaiting{Reason: "ContainerCreating"}}}), 1, ""},
		{"running", pod(corev1.PodRunning, nil), 2, ""},
		{"done", pod(corev1.PodRunning, resultAnnot(t, Result{Exit: proto.Exit{ExitCode: 7, WallSeconds: 3}}, tr)), 4, ""},
		{"missing", pod(corev1.PodSucceeded, resultAnnot(t, Result{Missing: []string{"a", "b"}}, tr)), 5, "Output files missing in the pod: a, b"},
		{"oom", pod(corev1.PodSucceeded, resultAnnot(t, Result{Exit: proto.Exit{Signal: 9, OOMKilled: true}}, tr)), 5, "requested (100 MB)"},
		{"timeout", pod(corev1.PodSucceeded, resultAnnot(t, Result{Exit: proto.Exit{Signal: 15, TimedOut: true}}, tr)), 5, "runtime of 60 seconds"},
		{"no start", pod(corev1.PodSucceeded, resultAnnot(t, Result{Exit: proto.Exit{Error: "starting x: no such file"}}, tr)), 5, "did not run: starting x"},
		{"evicted", &corev1.Pod{Status: corev1.PodStatus{Phase: corev1.PodFailed, Reason: "Evicted", Message: "node low on memory"}}, 5, "Evicted: node low on memory"},
		{"runner oom", pod(corev1.PodFailed, nil, corev1.ContainerStatus{Name: "job", State: corev1.ContainerState{Terminated: &corev1.ContainerStateTerminated{Reason: "OOMKilled", ExitCode: 137}}}), 5, "memory limit"},
		{"deleted", &corev1.Pod{ObjectMeta: metav1.ObjectMeta{DeletionTimestamp: &metav1.Time{}}, Status: corev1.PodStatus{Phase: corev1.PodRunning}}, 5, "deleted"},
	}
	for _, c := range cases {
		ad, err := podStatus(id, c.pod, nil)
		if err != nil {
			t.Fatalf("%s: %v", c.name, err)
		}
		if got := attrInt(t, ad, "JobStatus"); got != c.status {
			t.Errorf("%s: JobStatus %d want %d (%s)", c.name, got, c.status, ad)
		}
		if r := attrStr(ad, "HoldReason"); !strings.Contains(r, c.reason) {
			t.Errorf("%s: HoldReason %q want %q", c.name, r, c.reason)
		}
	}
	ad, _ := podStatus(id, pod(corev1.PodRunning, resultAnnot(t, Result{Exit: proto.Exit{ExitCode: 7}}, tr)), nil)
	if attrInt(t, ad, "ExitCode") != 7 {
		t.Fatal(ad)
	}
	if _, err := podStatus(id, pod(corev1.PodRunning, nil), errors.New("exec refused")); err == nil {
		t.Fatal("a transfer failure was not reported")
	}
}

func TestParseJobID(t *testing.T) {
	if ns, n, err := ParseJobID("kubernetes/a/b"); err != nil || ns != "a" || n != "b" {
		t.Fatal(ns, n, err)
	}
	if ns, n, err := ParseJobID("kubernetes/condor-1"); err != nil || ns != "" || n != "condor-1" {
		t.Fatal(ns, n, err)
	}
	for _, bad := range []string{"", "tapis/x", "kubernetes/", "kubernetes//x", "kubernetes/a/b/c"} {
		if _, _, err := ParseJobID(bad); err == nil {
			t.Errorf("accepted %q", bad)
		}
	}
}

func outputTar(t *testing.T, entries map[string]string, exit proto.Exit, missing []string) *bytes.Buffer {
	t.Helper()
	var buf bytes.Buffer
	tw := tar.NewWriter(&buf)
	for n, v := range entries {
		if strings.HasSuffix(n, "/") {
			tw.WriteHeader(&tar.Header{Name: n, Typeflag: tar.TypeDir, Mode: 0o755})
			continue
		}
		tw.WriteHeader(&tar.Header{Name: n, Typeflag: tar.TypeReg, Mode: 0o755, Size: int64(len(v))})
		tw.Write([]byte(v))
	}
	eb, _ := json.Marshal(exit)
	tw.WriteHeader(&tar.Header{Name: proto.TarExit, Typeflag: tar.TypeReg, Size: int64(len(eb))})
	tw.Write(eb)
	mb, _ := json.Marshal(proto.Missing{Paths: missing})
	tw.WriteHeader(&tar.Header{Name: proto.TarMissing, Typeflag: tar.TypeReg, Size: int64(len(mb))})
	tw.Write(mb)
	tw.Close()
	return &buf
}

func TestReadOutputs(t *testing.T) {
	iwd := t.TempDir()
	tr := &podspec.Transfer{Iwd: iwd, Outputs: []jobspec.Output{
		{Remote: proto.Stdout, Local: filepath.Join(iwd, "job.out")},
		{Remote: "res", Local: filepath.Join(iwd, "renamed")},
	}}
	// A symlink already in Iwd is replaced, not written through.
	outside := filepath.Join(t.TempDir(), "victim")
	os.WriteFile(outside, []byte("safe"), 0o644)
	os.Symlink(outside, filepath.Join(iwd, "job.out"))
	res, gotExit, err := readOutputs(outputTar(t, map[string]string{proto.Stdout: "hi\n", "res/": "", "res/a/b": "deep", "other": "skipped"}, proto.Exit{ExitCode: 2}, []string{"x"}), tr, 0o640)
	if err != nil || !gotExit {
		t.Fatal(err)
	}
	if res.Exit.ExitCode != 2 || len(res.Missing) != 1 {
		t.Fatalf("%+v", res)
	}
	if b, _ := os.ReadFile(filepath.Join(iwd, "job.out")); string(b) != "hi\n" {
		t.Fatalf("stdout %q", b)
	}
	if b, _ := os.ReadFile(outside); string(b) != "safe" {
		t.Fatal("wrote through a symlink")
	}
	if b, _ := os.ReadFile(filepath.Join(iwd, "renamed", "a", "b")); string(b) != "deep" {
		t.Fatalf("remapped dir %q", b)
	}
	if fi, _ := os.Stat(filepath.Join(iwd, "renamed", "a", "b")); fi.Mode().Perm() != 0o750 {
		t.Fatalf("mode %v", fi.Mode())
	}
	if _, err := os.Stat(filepath.Join(iwd, "other")); err == nil {
		t.Fatal("an unrequested output was written")
	}
	for _, bad := range []string{"../escape", "/etc/passwd", "res/../../escape"} {
		_, _, err := readOutputs(outputTar(t, map[string]string{bad: "x"}, proto.Exit{}, nil), tr, 0o644)
		if err == nil {
			t.Errorf("%s accepted", bad)
		}
	}
	if _, gotExit, err := readOutputs(bytes.NewReader(nil), tr, 0o644); err != nil || gotExit {
		t.Errorf("empty stream: %v %v", gotExit, err)
	}
	if ex := exitFromContainer(&corev1.ContainerStateTerminated{Reason: "OOMKilled", ExitCode: 137}); !ex.OOMKilled {
		t.Errorf("OOM kill not recognized: %+v", ex)
	}
}

func TestReadAllOutputs(t *testing.T) {
	iwd := t.TempDir()
	tr := &podspec.Transfer{Iwd: iwd, AllOutputs: true, Outputs: []jobspec.Output{{Remote: proto.Stdout, Local: filepath.Join(iwd, "o")}}}
	if _, _, err := readOutputs(outputTar(t, map[string]string{proto.Stdout: "1", proto.Stderr: "2", "new.txt": "n"}, proto.Exit{}, nil), tr, 0o644); err != nil {
		t.Fatal(err)
	}
	ents, _ := os.ReadDir(iwd)
	var names []string
	for _, e := range ents {
		names = append(names, e.Name())
	}
	if strings.Join(names, ",") != "new.txt,o" {
		t.Fatalf("iwd has %v", names)
	}
}

func fakeBackend(t *testing.T, allowed bool) (*Backend, *fake.Clientset) {
	t.Helper()
	cs := fakeCluster(allowed)
	b := New(cs, nil, Config{
		Pod:               podspec.Config{RunnerImage: "r", DefaultImage: "alpine", User: "alice"},
		AllowedNamespaces: []string{"default", "team"},
		StateDir:          t.TempDir(),
	}, nil)
	t.Cleanup(b.Close)
	return b, cs
}

// fakeCluster is a fake API server that names and assigns UIDs to created
// pods and answers access reviews (exec allowed when allowed).
func fakeCluster(allowed bool) *fake.Clientset {
	cs := fake.NewClientset()
	cs.PrependReactor("create", "selfsubjectaccessreviews", func(a k8stesting.Action) (bool, runtime.Object, error) {
		r := a.(k8stesting.CreateAction).GetObject().(*authzv1.SelfSubjectAccessReview)
		r.Status.Allowed = allowed || r.Spec.ResourceAttributes.Subresource != "exec"
		return true, r, nil
	})
	n := 0
	cs.PrependReactor("create", "pods", func(a k8stesting.Action) (bool, runtime.Object, error) {
		p := a.(k8stesting.CreateAction).GetObject().(*corev1.Pod)
		if p.Name == "" {
			n++
			p.Name = p.GenerateName + string(rune('a'+n))
		}
		if p.UID == "" {
			p.UID = types.UID(fmt.Sprintf("uid-%s-%d", p.Name, time.Now().UnixNano()))
		}
		return false, nil, nil
	})
	return cs
}

func TestSubmitIsIdempotentAndChecked(t *testing.T) {
	b, cs := fakeBackend(t, true)
	iwd := t.TempDir()
	os.WriteFile(filepath.Join(iwd, "in"), []byte("x"), 0o644)
	ad, _ := classad.Parse(`[Cmd = "/bin/true"; StageCmd = false; Iwd = "` + iwd + `"; TransferInput = "in"; JobDirectory = "ap_1.0_5"]`)
	id1, err := b.Submit(context.Background(), ad)
	if err != nil {
		t.Fatal(err)
	}
	id2, err := b.Submit(context.Background(), ad)
	if err != nil || id2 != id1 {
		t.Fatalf("repeated submit: %s %s %v", id1, id2, err)
	}
	pods, _ := cs.CoreV1().Pods("default").List(context.Background(), metav1.ListOptions{})
	if len(pods.Items) != 1 {
		t.Fatalf("%d pods", len(pods.Items))
	}
	st, err := b.Status(context.Background(), id1)
	if err != nil || attrInt(t, st, "JobStatus") != 1 {
		t.Fatalf("status %v %v", st, err)
	}

	bad, _ := classad.Parse(`[Cmd = "/bin/true"; StageCmd = false; Iwd = "` + iwd + `"; k8s_namespace = "kube-system"]`)
	if _, err := b.Submit(context.Background(), bad); err == nil || !strings.Contains(err.Error(), "not allowed") {
		t.Fatalf("namespace: %v", err)
	}
	missing, _ := classad.Parse(`[Cmd = "/bin/true"; StageCmd = false; Iwd = "` + iwd + `"; TransferInput = "nope"]`)
	if _, err := b.Submit(context.Background(), missing); err == nil || !strings.Contains(err.Error(), "no such file") {
		t.Fatalf("missing input: %v", err)
	}
	if err := b.Cancel(context.Background(), id1); err != nil {
		t.Fatal(err)
	}
	if st, _ := b.Status(context.Background(), id1); attrInt(t, st, "JobStatus") != 3 {
		t.Fatalf("after cancel: %v", st)
	}
}

func TestSubmitNeedsExec(t *testing.T) {
	b, _ := fakeBackend(t, false)
	ad, _ := classad.Parse(`[Cmd = "/bin/true"; StageCmd = false; Iwd = "/tmp"]`)
	if _, err := b.Submit(context.Background(), ad); err == nil || !strings.Contains(err.Error(), "create pods/exec") {
		t.Fatalf("got %v", err)
	}
}

// Exec over WebSockets, which client-go tries first, is authorized as get
// on pods/exec: a Role granting only create passes a create check and
// fails every transfer.
func TestSubmitNeedsExecGet(t *testing.T) {
	cs := fakeCluster(true)
	cs.PrependReactor("create", "selfsubjectaccessreviews", func(a k8stesting.Action) (bool, runtime.Object, error) {
		r := a.(k8stesting.CreateAction).GetObject().(*authzv1.SelfSubjectAccessReview)
		ra := r.Spec.ResourceAttributes
		r.Status.Allowed = !(ra.Subresource == "exec" && ra.Verb == "get")
		return true, r, nil
	})
	b := New(cs, nil, Config{
		Pod:      podspec.Config{RunnerImage: "r", DefaultImage: "alpine", User: "alice"},
		StateDir: t.TempDir(),
	}, nil)
	t.Cleanup(b.Close)
	ad, _ := classad.Parse(`[Cmd = "/bin/true"; StageCmd = false; Iwd = "/tmp"]`)
	if _, err := b.Submit(context.Background(), ad); err == nil || !strings.Contains(err.Error(), "get pods/exec") {
		t.Fatalf("got %v", err)
	}
}

func TestInitErrorHoldsSubmits(t *testing.T) {
	b := New(fake.NewClientset(), nil, Config{}, errors.New("no kubeconfig at /home/u/.kube/config"))
	defer b.Close()
	ad, _ := classad.Parse(`[Cmd = "/bin/true"; Iwd = "/tmp"]`)
	if _, err := b.Submit(context.Background(), ad); err == nil || !strings.Contains(err.Error(), "kubeconfig") {
		t.Fatal(err)
	}
	if err := b.Ping(context.Background(), "kubernetes"); err != nil {
		t.Fatalf("ping failed on a configuration error: %v", err)
	}
}

func TestJobIDWithCluster(t *testing.T) {
	for _, ref := range []ClusterRef{{}, {Kubeconfig: "/etc/fe a/kube&config"}, {Context: "entry-1"}, {Kubeconfig: "/k", Context: "c"}} {
		c := &cluster{ref: ref, key: ref.encode()}
		id := jobIDOn(c, "ns", "condor-x")
		ns, name, got, err := parseJobID(id)
		if err != nil || ns != "ns" || name != "condor-x" || got != ref {
			t.Errorf("%+v -> %q -> %s %s %+v %v", ref, id, ns, name, got, err)
		}
	}
	for _, bad := range []string{"kubernetes/ns/p?kubeconfig=relative", "kubernetes/p?context=c", "kubernetes/ns/p?%zz"} {
		if _, _, _, err := parseJobID(bad); err == nil {
			t.Errorf("accepted %q", bad)
		}
	}
}

func TestSubmitIsIdempotentContract(t *testing.T) {
	b, _ := fakeBackend(t, true)
	ad, _ := classad.Parse(`[Cmd = "/bin/true"; StageCmd = false; Iwd = "/tmp"; JobDirectory = "home_bl_pool_schedd_3.0_17"]`)
	blahtest.SubmitIsIdempotent(t, b, ad)
}

func TestJobNamingAClusterWithoutConnect(t *testing.T) {
	b, _ := fakeBackend(t, true)
	ad, _ := classad.Parse(`[Cmd = "/bin/true"; StageCmd = false; Iwd = "/tmp"; K8sContext = "other"]`)
	if _, err := b.Submit(context.Background(), ad); err == nil || !strings.Contains(err.Error(), "does not let jobs choose a cluster") {
		t.Fatalf("got %v", err)
	}
}

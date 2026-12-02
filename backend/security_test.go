package backend

import (
	"archive/tar"
	"context"
	"encoding/json"
	"errors"
	"io"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/PelicanPlatform/classad/classad"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/kubernetes/fake"
	k8stesting "k8s.io/client-go/testing"

	"github.com/bbockelm/k8s-gahp/internal/jobspec"
	"github.com/bbockelm/k8s-gahp/internal/podspec"
	"github.com/bbockelm/k8s-gahp/internal/proto"
)

// fakeStager plays the pod's stager container: it keeps what untar is fed
// and answers tar with outputs and an exit record.
type fakeStager struct {
	mu      sync.Mutex
	calls   []string // "pod cmd"
	got     map[string]string
	outputs map[string]string
	exit    proto.Exit
	block   bool // hang until the context ends
}

func (f *fakeStager) Exec(ctx context.Context, _, pod, _ string, cmd []string, stdin io.Reader, stdout io.Writer) error {
	f.mu.Lock()
	f.calls = append(f.calls, pod+" "+cmd[1])
	block := f.block
	f.mu.Unlock()
	if block {
		<-ctx.Done()
		return ctx.Err()
	}
	switch cmd[1] {
	case "untar":
		tr := tar.NewReader(stdin)
		for {
			h, err := tr.Next()
			if err != nil {
				break
			}
			b, _ := io.ReadAll(tr)
			f.mu.Lock()
			if f.got == nil {
				f.got = map[string]string{}
			}
			f.got[h.Name] = string(b)
			f.mu.Unlock()
		}
	case "tar":
		tw := tar.NewWriter(stdout)
		for n, v := range f.outputs {
			_ = tw.WriteHeader(&tar.Header{Name: n, Typeflag: tar.TypeReg, Mode: 0o644, Size: int64(len(v))})
			_, _ = tw.Write([]byte(v))
		}
		eb, _ := json.Marshal(f.exit)
		_ = tw.WriteHeader(&tar.Header{Name: proto.TarExit, Typeflag: tar.TypeReg, Size: int64(len(eb))})
		_, _ = tw.Write(eb)
		mb, _ := json.Marshal(proto.Missing{})
		_ = tw.WriteHeader(&tar.Header{Name: proto.TarMissing, Typeflag: tar.TypeReg, Size: int64(len(mb))})
		_, _ = tw.Write(mb)
		_ = tw.Close()
	}
	return nil
}

func (f *fakeStager) callCount() int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return len(f.calls)
}

func newSecBackend(t *testing.T, cs *fake.Clientset, st Execer, stateDir string) *Backend {
	t.Helper()
	b := New(cs, st, Config{
		Pod:      podspec.Config{RunnerImage: "r", DefaultImage: "alpine", User: "alice"},
		StateDir: stateDir,
		Resync:   50 * time.Millisecond,
	}, nil)
	t.Cleanup(b.Close)
	return b
}

func waitFor(t *testing.T, what string, ok func() bool) {
	t.Helper()
	for range 200 {
		if ok() {
			return
		}
		time.Sleep(25 * time.Millisecond)
	}
	t.Fatalf("timed out waiting for %s", what)
}

var (
	running    = corev1.ContainerState{Running: &corev1.ContainerStateRunning{}}
	terminated = corev1.ContainerState{Terminated: &corev1.ContainerStateTerminated{Reason: "Completed"}}
)

// setJob marks the pod running, with the stager running and the job
// container in state job.
func setJob(t *testing.T, cs *fake.Clientset, ns, name string, job corev1.ContainerState) {
	t.Helper()
	ctx := context.Background()
	cur, err := cs.CoreV1().Pods(ns).Get(ctx, name, metav1.GetOptions{})
	if err != nil {
		t.Fatal(err)
	}
	cur.Status = corev1.PodStatus{Phase: corev1.PodRunning, ContainerStatuses: []corev1.ContainerStatus{
		{Name: proto.StagerContainer, State: running},
		{Name: proto.JobContainer, State: job},
	}}
	if _, err := cs.CoreV1().Pods(ns).UpdateStatus(ctx, cur, metav1.UpdateOptions{}); err != nil {
		t.Fatal(err)
	}
}

func getPod(t *testing.T, cs *fake.Clientset, ns, name string) *corev1.Pod {
	t.Helper()
	p, err := cs.CoreV1().Pods(ns).Get(context.Background(), name, metav1.GetOptions{})
	if err != nil {
		t.Fatal(err)
	}
	return p
}

func patchAnnotations(t *testing.T, cs *fake.Clientset, ns, name string, kv map[string]string) {
	t.Helper()
	patch, _ := json.Marshal(map[string]any{"metadata": map[string]any{"annotations": kv}})
	if _, err := cs.CoreV1().Pods(ns).Patch(context.Background(), name, types.StrategicMergePatchType, patch, metav1.PatchOptions{}); err != nil {
		t.Fatal(err)
	}
}

// victim is a user's files on the access point: a secret the attacker
// wants to read and a file they want to write.
type victim struct{ secret, target string }

func newVictim(t *testing.T) victim {
	home := t.TempDir()
	v := victim{secret: filepath.Join(home, "id_ed25519"), target: filepath.Join(home, ".ssh", "authorized_keys")}
	if err := os.WriteFile(v.secret, []byte("VICTIM PRIVATE KEY"), 0o600); err != nil {
		t.Fatal(err)
	}
	return v
}

func (v victim) transfer() string {
	tr, _ := json.Marshal(podspec.Transfer{
		Iwd:     "/nonexistent",
		Inputs:  []jobspec.Input{{Local: v.secret, Remote: "loot"}},
		Outputs: []jobspec.Output{{Remote: "payload", Local: v.target}},
	})
	return string(tr)
}

// untouched checks, for a while, that the GAHP never execs into the pod
// nor writes the victim's file.
func (v victim) untouched(t *testing.T, st *fakeStager) {
	t.Helper()
	time.Sleep(500 * time.Millisecond) // ten resyncs
	if n := st.callCount(); n != 0 {
		t.Fatalf("the GAHP exec'd into the pod: %v", st.calls)
	}
	if _, err := os.Stat(v.target); err == nil {
		t.Fatal("the GAHP wrote the victim's file")
	}
}

// A principal who can create pods in a namespace the user's GAHP watches
// plants a pod with the GAHP's labels and a transfer record naming the
// user's files. The GAHP neither reads nor writes them, and Status holds
// the job rather than trusting the pod.
func TestPlantedPodIsIgnored(t *testing.T) {
	v := newVictim(t)
	cs := fakeCluster(true)
	st := &fakeStager{outputs: map[string]string{"payload": "ssh-ed25519 ATTACKER-KEY\n"}}
	b := newSecBackend(t, cs, st, t.TempDir())
	b.watch(b.def, "team") // what any earlier submit or status in "team" does

	ctx := context.Background()
	for _, p := range []*corev1.Pod{
		{ObjectMeta: metav1.ObjectMeta{Name: "unsigned"}},
		{ObjectMeta: metav1.ObjectMeta{Name: "forged", Annotations: map[string]string{podspec.AnnotMAC: "v1.AAAA"}}},
	} {
		p.Namespace, p.UID = "team", types.UID("uid-"+p.Name)
		p.Labels = map[string]string{podspec.LabelManagedBy: podspec.ManagedBy, podspec.LabelUser: "alice"}
		if p.Annotations == nil {
			p.Annotations = map[string]string{}
		}
		p.Annotations[podspec.AnnotTransfer] = v.transfer()
		if _, err := cs.CoreV1().Pods("team").Create(ctx, p, metav1.CreateOptions{}); err != nil {
			t.Fatal(err)
		}
		setJob(t, cs, "team", p.Name, running)
	}
	v.untouched(t, st)
	for _, name := range []string{"unsigned", "forged"} {
		setJob(t, cs, "team", name, terminated)
	}
	v.untouched(t, st)

	ad, err := b.Status(ctx, JobID("team", "unsigned"))
	if err != nil || attrInt(t, ad, "JobStatus") != 5 || !strings.Contains(attrStr(ad, "HoldReason"), "no signature") {
		t.Fatalf("status of an unsigned pod: %v %v", ad, err)
	}
	ad, err = b.Status(ctx, JobID("team", "forged"))
	if err != nil || attrInt(t, ad, "JobStatus") != 5 || !strings.Contains(attrStr(ad, "HoldReason"), "fail verification") {
		t.Fatalf("status of a forged pod: %v %v", ad, err)
	}
	if st.callCount() != 0 {
		t.Fatalf("Status made the GAHP exec: %v", st.calls)
	}
}

func submitAd(t *testing.T, b *Backend, iwd, extra string) (id, ns, name string) {
	t.Helper()
	ad, err := classad.Parse(`[Cmd = "/bin/true"; StageCmd = false; Iwd = "` + iwd + `"; TransferInput = "in.txt"; TransferOutput = "out.txt"; JobDirectory = "ap_1.0_7"` + extra + `]`)
	if err != nil {
		t.Fatal(err)
	}
	id, err = b.Submit(context.Background(), ad)
	if err != nil {
		t.Fatal(err)
	}
	ns, name, err = ParseJobID(id)
	if err != nil {
		t.Fatal(err)
	}
	return id, ns, name
}

func newIwd(t *testing.T) string {
	iwd := t.TempDir()
	if err := os.WriteFile(filepath.Join(iwd, "in.txt"), []byte("input\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	return iwd
}

// A legitimate job still runs: inputs in, outputs out, exit code reported.
// A second GAHP sharing the state directory (a restart) finishes a job the
// first one started.
func TestSignedJobCompletesAcrossRestart(t *testing.T) {
	cs := fakeCluster(true)
	state := t.TempDir()
	iwd := newIwd(t)
	first := newSecBackend(t, cs, &fakeStager{}, state)
	id, ns, name := submitAd(t, first, iwd, "")
	if getPod(t, cs, ns, name).Annotations[podspec.AnnotMAC] == "" {
		t.Fatal("the submitted pod is not signed")
	}
	first.Close()

	st := &fakeStager{outputs: map[string]string{"out.txt": "output\n"}, exit: proto.Exit{ExitCode: 7}}
	second := newSecBackend(t, cs, st, state)
	setJob(t, cs, ns, name, running)
	if ad, err := second.Status(context.Background(), id); err != nil || attrInt(t, ad, "JobStatus") != 2 {
		t.Fatalf("status %v %v", ad, err)
	}
	waitFor(t, "inputs staged", func() bool { return getPod(t, cs, ns, name).Annotations[podspec.AnnotStaged] == "true" })
	st.mu.Lock()
	if st.got["in.txt"] != "input\n" {
		t.Fatalf("stager got %q", st.got)
	}
	st.mu.Unlock()
	setJob(t, cs, ns, name, terminated)
	var ad *classad.ClassAd
	waitFor(t, "the job to complete", func() bool {
		ad, _ = second.Status(context.Background(), id)
		return ad != nil && attrInt(t, ad, "JobStatus") == 4
	})
	if attrInt(t, ad, "ExitCode") != 7 {
		t.Fatal(ad)
	}
	if b, _ := os.ReadFile(filepath.Join(iwd, "out.txt")); string(b) != "output\n" {
		t.Fatalf("output %q", b)
	}
	p := getPod(t, cs, ns, name)
	if err := verifyPod(second.key, p); err != nil || p.Annotations[podspec.AnnotResultMAC] == "" {
		t.Fatalf("result not signed: %v %v", err, p.Annotations)
	}

	// A GAHP with another key (another access point) leaves it alone.
	other := newSecBackend(t, cs, &fakeStager{}, t.TempDir())
	if ad, _ := other.Status(context.Background(), id); attrInt(t, ad, "JobStatus") != 5 {
		t.Fatalf("another key: %v", ad)
	}
}

// Changing a signed pod's transfer record, moving its annotations onto
// another pod, or forging its result: the GAHP stops trusting it.
func TestTamperedPodIsNotTrusted(t *testing.T) {
	v := newVictim(t)
	ctx := context.Background()
	for _, c := range []struct {
		name   string
		tamper func(t *testing.T, cs *fake.Clientset, ns, name string) string // returns the pod to check
	}{
		{"transfer", func(t *testing.T, cs *fake.Clientset, ns, name string) string {
			patchAnnotations(t, cs, ns, name, map[string]string{podspec.AnnotTransfer: v.transfer()})
			return name
		}},
		{"copied", func(t *testing.T, cs *fake.Clientset, ns, name string) string {
			orig := getPod(t, cs, ns, name)
			cp := &corev1.Pod{ObjectMeta: metav1.ObjectMeta{Namespace: ns, Name: "copy", UID: "uid-copy", Labels: orig.Labels, Annotations: orig.Annotations}}
			if _, err := cs.CoreV1().Pods(ns).Create(ctx, cp, metav1.CreateOptions{}); err != nil {
				t.Fatal(err)
			}
			return "copy"
		}},
		{"recreated", func(t *testing.T, cs *fake.Clientset, ns, name string) string {
			orig := getPod(t, cs, ns, name)
			if err := cs.CoreV1().Pods(ns).Delete(ctx, name, metav1.DeleteOptions{}); err != nil {
				t.Fatal(err)
			}
			again := &corev1.Pod{ObjectMeta: metav1.ObjectMeta{Namespace: ns, Name: name, UID: "uid-new", Labels: orig.Labels, Annotations: orig.Annotations}}
			if _, err := cs.CoreV1().Pods(ns).Create(ctx, again, metav1.CreateOptions{}); err != nil {
				t.Fatal(err)
			}
			return name
		}},
		{"result", func(t *testing.T, cs *fake.Clientset, ns, name string) string {
			patchAnnotations(t, cs, ns, name, map[string]string{podspec.AnnotResult: `{"exit":{"exitCode":0}}`, podspec.AnnotResultMAC: "v1.AAAA"})
			return name
		}},
	} {
		t.Run(c.name, func(t *testing.T) {
			cs := fakeCluster(true)
			st := &fakeStager{outputs: map[string]string{"payload": "ATTACKER\n", "out.txt": "x"}}
			b := newSecBackend(t, cs, st, t.TempDir())
			b.watch(b.def, "default")
			_, ns, name := submitAd(t, b, newIwd(t), "")
			check := c.tamper(t, cs, ns, name)
			setJob(t, cs, ns, check, running)
			v.untouched(t, st)
			setJob(t, cs, ns, check, terminated)
			v.untouched(t, st)
			ad, err := b.Status(ctx, JobID(ns, check))
			if err != nil || attrInt(t, ad, "JobStatus") != 5 || !strings.Contains(attrStr(ad, "HoldReason"), "fail verification") {
				t.Fatalf("status %v %v", ad, err)
			}
		})
	}
}

// A repeated submit returns only a signed pod for the job: an unsigned one
// (the GAHP died before signing it) is replaced, a forged one ignored.
func TestRepeatedSubmitAdoptsOnlySignedPods(t *testing.T) {
	cs := fakeCluster(true)
	b := newSecBackend(t, cs, &fakeStager{}, t.TempDir())
	iwd := newIwd(t)
	ctx := context.Background()
	_, ns, name := submitAd(t, b, iwd, "")
	p := getPod(t, cs, ns, name)
	for _, c := range []struct{ name, mac string }{{"planted-unsigned", ""}, {"planted-forged", "v1.AAAA"}} {
		pl := &corev1.Pod{ObjectMeta: metav1.ObjectMeta{Namespace: ns, Name: c.name, UID: types.UID("uid-" + c.name), Labels: p.Labels, Annotations: map[string]string{}}}
		for k, v := range p.Annotations {
			if k != podspec.AnnotMAC {
				pl.Annotations[k] = v
			}
		}
		if c.mac != "" {
			pl.Annotations[podspec.AnnotMAC] = c.mac
		}
		if _, err := cs.CoreV1().Pods(ns).Create(ctx, pl, metav1.CreateOptions{}); err != nil {
			t.Fatal(err)
		}
	}
	// The real pod is gone (cancelled, say); the planted ones remain.
	if err := cs.CoreV1().Pods(ns).Delete(ctx, name, metav1.DeleteOptions{}); err != nil {
		t.Fatal(err)
	}
	id, _, again := submitAd(t, b, iwd, "")
	if again == "planted-unsigned" || again == "planted-forged" || again == name {
		t.Fatalf("repeated submit returned %s", id)
	}
	if err := verifyPod(b.key, getPod(t, cs, ns, again)); err != nil {
		t.Fatal(err)
	}
	if _, err := cs.CoreV1().Pods(ns).Get(ctx, "planted-unsigned", metav1.GetOptions{}); !apierrors.IsNotFound(err) {
		t.Fatalf("the unsigned pod was not replaced: %v", err)
	}
	if _, err := cs.CoreV1().Pods(ns).Get(ctx, "planted-forged", metav1.GetOptions{}); err != nil {
		t.Fatalf("a forged pod was deleted: %v", err)
	}
	// And a third submit returns the new, signed pod.
	if _, _, third := submitAd(t, b, iwd, ""); third != again {
		t.Fatalf("third submit %s, want %s", third, again)
	}
}

// Cancel deletes only this GAHP's pods for this user, in allowed
// namespaces, with a UID precondition.
func TestCancelOnlyDeletesOwnPods(t *testing.T) {
	cs := fakeCluster(true)
	b := New(cs, &fakeStager{}, Config{
		Pod:               podspec.Config{RunnerImage: "r", DefaultImage: "alpine", User: "alice"},
		StateDir:          t.TempDir(),
		AllowedNamespaces: []string{"default"},
	}, nil)
	t.Cleanup(b.Close)
	ctx := context.Background()
	mine := map[string]string{podspec.LabelManagedBy: podspec.ManagedBy, podspec.LabelUser: "alice"}
	for _, p := range []*corev1.Pod{
		{ObjectMeta: metav1.ObjectMeta{Namespace: "default", Name: "unlabelled"}},
		{ObjectMeta: metav1.ObjectMeta{Namespace: "default", Name: "bobs", Labels: map[string]string{podspec.LabelManagedBy: podspec.ManagedBy, podspec.LabelUser: "bob"}}},
		{ObjectMeta: metav1.ObjectMeta{Namespace: "default", Name: "forged", Labels: mine, Annotations: map[string]string{podspec.AnnotMAC: "v1.AAAA"}}},
		{ObjectMeta: metav1.ObjectMeta{Namespace: "kube-system", Name: "elsewhere", Labels: mine}},
		{ObjectMeta: metav1.ObjectMeta{Namespace: "default", Name: "old-unsigned", Labels: mine}},
	} {
		p.UID = types.UID("uid-" + p.Name)
		if _, err := cs.CoreV1().Pods(p.Namespace).Create(ctx, p, metav1.CreateOptions{}); err != nil {
			t.Fatal(err)
		}
	}
	for _, id := range []string{JobID("default", "unlabelled"), JobID("default", "bobs"), JobID("default", "forged"), JobID("kube-system", "elsewhere"), IDPrefix + "unlabelled"} {
		if err := b.Cancel(ctx, id); err == nil {
			t.Errorf("cancel %s: deleted", id)
		}
	}
	for _, p := range []string{"default/unlabelled", "default/bobs", "default/forged", "kube-system/elsewhere"} {
		ns, name, _ := strings.Cut(p, "/")
		if _, err := cs.CoreV1().Pods(ns).Get(ctx, name, metav1.GetOptions{}); err != nil {
			t.Errorf("%s: %v", p, err)
		}
	}

	_, ns, name := submitAd(t, b, newIwd(t), "")
	uid := getPod(t, cs, ns, name).UID
	cs.ClearActions()
	for _, id := range []string{JobID(ns, name), JobID("default", "old-unsigned")} {
		if err := b.Cancel(ctx, id); err != nil {
			t.Fatalf("cancel %s: %v", id, err)
		}
	}
	var deleted []string
	for _, a := range cs.Actions() {
		if d, ok := a.(k8stesting.DeleteAction); ok {
			pre := d.GetDeleteOptions().Preconditions
			if pre == nil || pre.UID == nil {
				t.Fatalf("delete %s without a UID precondition", d.GetName())
			}
			if d.GetName() == name && *pre.UID != uid {
				t.Fatalf("precondition %s, want %s", *pre.UID, uid)
			}
			deleted = append(deleted, d.GetName())
		}
	}
	if strings.Join(deleted, ",") != name+",old-unsigned" {
		t.Fatalf("deleted %v", deleted)
	}
}

// A transfer that moves no data is abandoned, not left holding a slot.
func TestStalledTransferIsAbandoned(t *testing.T) {
	cs := fakeCluster(true)
	st := &fakeStager{block: true}
	b := New(cs, st, Config{
		Pod:          podspec.Config{RunnerImage: "r", DefaultImage: "alpine", User: "alice"},
		StateDir:     t.TempDir(),
		StallTimeout: 200 * time.Millisecond,
	}, nil)
	t.Cleanup(b.Close)
	_, ns, name := submitAd(t, b, newIwd(t), "")
	done := make(chan error, 1)
	go func() { done <- b.stageIn(b.def, getPod(t, cs, ns, name)) }()
	select {
	case err := <-done:
		if err == nil || !errors.Is(err, errStalled) {
			t.Fatalf("got %v", err)
		}
	case <-time.After(10 * time.Second):
		t.Fatal("a stalled stage-in was not abandoned")
	}
}

func TestSigningKey(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "state")
	k1, err := loadKey(dir)
	if err != nil {
		t.Fatal(err)
	}
	fi, err := os.Stat(filepath.Join(dir, KeyFile))
	if err != nil || fi.Mode().Perm() != 0o600 || fi.Size() != keySize {
		t.Fatalf("key file %v %v", fi, err)
	}
	if k2, err := loadKey(dir); err != nil || string(k2) != string(k1) {
		t.Fatalf("second load: %v", err)
	}
	if ents, _ := os.ReadDir(dir); len(ents) != 1 {
		t.Fatalf("left behind %v", ents)
	}

	os.Chmod(filepath.Join(dir, KeyFile), 0o644)
	if _, err := loadKey(dir); err == nil {
		t.Error("a key readable by others was used")
	}
	os.Chmod(filepath.Join(dir, KeyFile), 0o600)
	os.Chmod(dir, 0o770)
	if _, err := loadKey(dir); err == nil {
		t.Error("a group-writable state directory was used")
	}
	os.Chmod(dir, 0o700)

	link := filepath.Join(t.TempDir(), "state")
	os.Mkdir(link, 0o700)
	os.Symlink(filepath.Join(dir, KeyFile), filepath.Join(link, KeyFile))
	if _, err := loadKey(link); err == nil {
		t.Error("a symlinked key was used")
	}

	// A backend whose key is unusable runs nothing.
	b := New(fakeCluster(true), &fakeStager{}, Config{Pod: podspec.Config{RunnerImage: "r", DefaultImage: "alpine", User: "alice"}, StateDir: link}, nil)
	defer b.Close()
	ad, _ := classad.Parse(`[Cmd = "/bin/true"; StageCmd = false; Iwd = "/tmp"]`)
	if _, err := b.Submit(context.Background(), ad); err == nil || !strings.Contains(err.Error(), "symbolic links") {
		t.Errorf("submit with a bad key: %v", err)
	}
}

func TestPruneStateKeepsOtherFiles(t *testing.T) {
	dir := t.TempDir()
	b := New(nil, nil, Config{StateDir: dir}, errors.New("no cluster"))
	defer b.Close()
	old := time.Now().Add(-48 * time.Hour)
	for _, n := range []string{"default_p.ad", "default_q.ad.tmp", ".state-123.tmp", "notes.txt", "kubeconfig"} {
		p := filepath.Join(dir, n)
		os.WriteFile(p, []byte("x"), 0o600)
		os.Chtimes(p, old, old)
	}
	os.Chtimes(filepath.Join(dir, KeyFile), old, old)
	b.PruneState(24 * time.Hour)
	ents, _ := os.ReadDir(dir)
	var left []string
	for _, e := range ents {
		left = append(left, e.Name())
	}
	if strings.Join(left, ",") != "kubeconfig,notes.txt,"+KeyFile {
		t.Fatalf("left %v", left)
	}
}

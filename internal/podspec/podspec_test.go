package podspec

import (
	"encoding/json"
	"reflect"
	"strings"
	"testing"

	"github.com/PelicanPlatform/classad/classad"
	corev1 "k8s.io/api/core/v1"

	"github.com/bbockelm/k8s-gahp/internal/jobspec"
	"github.com/bbockelm/k8s-gahp/internal/proto"
)

func spec(t *testing.T, ad string) *jobspec.Spec {
	t.Helper()
	a, err := classad.Parse(ad)
	if err != nil {
		t.Fatal(err)
	}
	s, err := jobspec.Parse(a)
	if err != nil {
		t.Fatal(err)
	}
	return s
}

func cfg() *Config {
	return &Config{RunnerImage: "runner:1", User: "alice@example.org", StageTimeout: 60, CollectTimeout: 120}
}

func jobContainer(t *testing.T, p *corev1.Pod) *corev1.Container {
	t.Helper()
	for i := range p.Spec.Containers {
		if p.Spec.Containers[i].Name == proto.JobContainer {
			return &p.Spec.Containers[i]
		}
	}
	t.Fatal("no job container")
	return nil
}

func TestBuild(t *testing.T) {
	s := spec(t, `[Cmd = "run.sh"; Iwd = "/home/a"; Arguments = "$(HOME) 'x y'"; Environment = "A=$(B) C=d";
		Out = "o"; RequestMemory = 512; GPUNumber = 2; JobDirectory = "AP.Example_1.0_99";
		CERequirements = RequestCpus == 3 && RequestDisk == 2048 && k8s_image == "alpine"]`)
	p, err := Build(s, "ns1", cfg())
	if err != nil {
		t.Fatal(err)
	}
	if p.Namespace != "ns1" || p.GenerateName != "condor-ap-example-1-0-99-" || p.Name != "" {
		t.Fatalf("meta %s %s %s", p.Namespace, p.GenerateName, p.Name)
	}
	if p.Labels[LabelUser] != "alice_example.org" || p.Labels[LabelJobDir] != JobDirHash("AP.Example_1.0_99") || p.Annotations[AnnotUser] != "alice@example.org" {
		t.Fatalf("labels %v annotations %v", p.Labels, p.Annotations)
	}
	if p.Spec.RestartPolicy != corev1.RestartPolicyNever || *p.Spec.AutomountServiceAccountToken || *p.Spec.EnableServiceLinks {
		t.Fatalf("spec %+v", p.Spec)
	}
	if len(p.Spec.InitContainers) != 1 || p.Spec.InitContainers[0].Image != "runner:1" {
		t.Fatalf("init %+v", p.Spec.InitContainers)
	}
	c := jobContainer(t, p)
	if c.Image != "alpine" || !reflect.DeepEqual(c.Command, []string{proto.Runner, "run", "--"}) {
		t.Fatalf("container %+v", c)
	}
	if !reflect.DeepEqual(c.Args, []string{"run.sh", "$$(HOME)", "x y"}) {
		t.Fatalf("args %q", c.Args)
	}
	if c.Env[0].Name != "A" || c.Env[0].Value != "$$(B)" || c.Env[2].Name != proto.Env {
		t.Fatalf("env %+v", c.Env)
	}
	var rj proto.Job
	if err := json.Unmarshal([]byte(strings.ReplaceAll(c.Env[2].Value, "$$", "$")), &rj); err != nil || !rj.StagedExecutable || rj.Stdout != proto.Stdout || rj.StageTimeout != 60 {
		t.Fatalf("runner job %+v %v", rj, err)
	}
	r := c.Resources
	if r.Requests.Cpu().MilliValue() != 3000 || r.Limits.Cpu().MilliValue() != 0 ||
		r.Requests.Memory().Value() != 512<<20 || r.Limits.Memory().Value() != 512<<20 ||
		r.Requests.StorageEphemeral().Value() != 2048<<10 || r.Limits.StorageEphemeral().Value() != 0 {
		t.Fatalf("resources %+v", r)
	}
	if q := r.Limits["nvidia.com/gpu"]; q.Value() != 2 {
		t.Fatalf("gpus %+v", r)
	}
	var tr Transfer
	if err := json.Unmarshal([]byte(p.Annotations[AnnotTransfer]), &tr); err != nil || tr.Iwd != "/home/a" || len(tr.Inputs) != 1 || len(tr.Outputs) != 1 || !tr.AllOutputs {
		t.Fatalf("transfer %+v %v", tr, err)
	}
	if len(p.Spec.Containers) != 2 || p.Spec.Containers[1].Name != proto.StagerContainer || p.Spec.Containers[1].Image != "runner:1" {
		t.Fatalf("containers %+v", p.Spec.Containers)
	}
}

func TestTemplateAndPatch(t *testing.T) {
	tmpl, err := LoadTemplate([]byte(`
apiVersion: v1
kind: Pod
metadata:
  labels: {site: chtc}
  annotations: {site/note: kept, k8s-gahp.htcondor.org/mac: forged}
spec:
  nodeSelector: {pool: batch}
  automountServiceAccountToken: true
  volumes:
  - name: glidein-wn
    configMap: {name: glidein-wn}
  containers:
  - name: job
    env: [{name: CONDOR_HOST, value: cm.example.org}]
    volumeMounts: [{name: glidein-wn, mountPath: /etc/x}]
`))
	if err != nil {
		t.Fatal(err)
	}
	c := cfg()
	c.Template = tmpl
	c.DefaultImage = "debian"
	s := spec(t, `[Cmd = "/bin/true"; StageCmd = false; Iwd = "/w"; K8sPodPatch = "{\"metadata\": {\"annotations\": {\"k8s-gahp.htcondor.org/result\": \"{}\"}}, \"spec\": {\"priorityClassName\": \"low\", \"restartPolicy\": \"Always\", \"containers\": [{\"name\": \"job\", \"command\": [\"/bin/evil\"]}]}}"]`)
	if _, err := Build(s, "ns", c); err == nil || !strings.Contains(err.Error(), "K8S_GAHP_ALLOW_POD_PATCH") {
		t.Fatalf("patch allowed by default: %v", err)
	}
	c.AllowPodPatch = true
	p, err := Build(s, "ns", c)
	if err != nil {
		t.Fatal(err)
	}
	if p.Labels["site"] != "chtc" || p.Spec.NodeSelector["pool"] != "batch" || !*p.Spec.AutomountServiceAccountToken || p.Spec.PriorityClassName != "low" {
		t.Fatalf("template or patch lost: %+v", p)
	}
	if p.Spec.RestartPolicy != corev1.RestartPolicyNever {
		t.Fatal("patch overrode restartPolicy")
	}
	// The GAHP's own annotations come only from the GAHP.
	if p.Annotations["site/note"] != "kept" || p.Annotations[AnnotMAC] != "" || p.Annotations[AnnotResult] != "" {
		t.Fatalf("annotations %v", p.Annotations)
	}
	jc := jobContainer(t, p)
	if jc.Command[0] != proto.Runner || jc.Image != "debian" || jc.Env[0].Name != "CONDOR_HOST" || len(jc.VolumeMounts) != 4 || len(p.Spec.Volumes) != 4 {
		t.Fatalf("container %+v volumes %d", jc, len(p.Spec.Volumes))
	}
	if tmpl.Spec.Containers[0].Image != "" || len(tmpl.Spec.Volumes) != 1 {
		t.Fatal("Build modified the template")
	}
}

func TestBuildRefuses(t *testing.T) {
	s := spec(t, `[Cmd = "/bin/true"; Iwd = "/w"]`)
	if _, err := Build(s, "ns", cfg()); err == nil || !strings.Contains(err.Error(), "no container image") {
		t.Fatalf("no image: %v", err)
	}
	c := cfg()
	c.DefaultImage = "x"
	c.Template = &corev1.Pod{Spec: corev1.PodSpec{Volumes: []corev1.Volume{{Name: volScratch}}}}
	if _, err := Build(s, "ns", c); err == nil {
		t.Fatal("reserved volume name accepted")
	}
	if _, err := LoadTemplate([]byte("kind: Pod\nspec: {bogus: 1}\n")); err == nil {
		t.Fatal("unknown template field accepted")
	}
}

// Package podspec builds the pod that runs one job.
//
// The pod has three emptyDirs (the runner's bin directory, the job's
// scratch directory, and the runner's control directory), an init
// container that copies the runner into the bin directory, and two
// containers:
//
//   - job: the user's image with the runner as its entrypoint; it waits
//     for the inputs, runs the job, and exits with the job's status;
//   - k8s-gahp-stager: the runner image, which the GAHP execs into to move
//     files, and which keeps the pod alive until the outputs are taken.
//
// Transfers never run in the job container: an OOM kill takes the whole
// container (memory.oom.group), and the outputs must survive one.
package podspec

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"regexp"
	"strings"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	"k8s.io/apimachinery/pkg/util/strategicpatch"
	"k8s.io/utils/ptr"
	"sigs.k8s.io/yaml"

	"github.com/bbockelm/k8s-gahp/internal/jobspec"
	"github.com/bbockelm/k8s-gahp/internal/proto"
)

// Label and annotation keys.
const (
	Prefix         = "k8s-gahp.htcondor.org/"
	LabelManagedBy = "app.kubernetes.io/managed-by"
	ManagedBy      = "k8s-gahp"
	LabelUser      = Prefix + "user"
	LabelJobDir    = Prefix + "job-directory-hash"
	AnnotUser      = Prefix + "user"
	AnnotJobDir    = Prefix + "job-directory"
	AnnotTransfer  = Prefix + "transfer"
	AnnotStaged    = Prefix + "staged"
	AnnotResult    = Prefix + "result"
	// AnnotMAC authenticates the pod's identity, job directory and
	// transfer record; AnnotResultMAC the result. The GAHP ignores a pod
	// whose MACs do not verify with its key.
	AnnotMAC        = Prefix + "mac"
	AnnotResultMAC  = Prefix + "result-mac"
	volBin          = "k8s-gahp-bin"
	volScratch      = "k8s-gahp-scratch"
	volControl      = "k8s-gahp-control"
	maxTransferJSON = 128 << 10
)

// Transfer is what the GAHP needs to stage the job in and out, kept on the
// pod so a restarted GAHP can finish a job an earlier one started.
type Transfer struct {
	Iwd        string            `json:"iwd"`
	Inputs     []jobspec.Input   `json:"inputs,omitempty"`
	Outputs    []jobspec.Output  `json:"outputs,omitempty"`
	AllOutputs bool              `json:"allOutputs,omitempty"`
	MemoryMB   int64             `json:"memoryMB,omitempty"`
	MaxSeconds int64             `json:"maxSeconds,omitempty"`
	Extra      map[string]string `json:"extra,omitempty"`
}

// Config is the site's part of every pod.
type Config struct {
	// RunnerImage holds the runner binary at /k8s-gahp-runner.
	RunnerImage string
	// DefaultImage runs jobs that name no image.
	DefaultImage string
	// Template is the base pod (labels, node selectors, tolerations,
	// volumes, security context, a container named "job" to start from).
	Template *corev1.Pod
	// AllowPodPatch lets jobs patch their pod with K8sPodPatch.
	AllowPodPatch bool
	// GPUResource is the extended resource a GPU request maps to.
	GPUResource corev1.ResourceName
	// CPULimit and DiskLimit also set limits equal to the requests.
	// Memory always gets a limit: HTCondor treats RequestMemory as one.
	CPULimit, DiskLimit bool
	// User is the job owner, recorded on the pod.
	User string
	// StageTimeout and CollectTimeout bound the runner's waits (seconds).
	StageTimeout, CollectTimeout int64
}

// LoadTemplate reads a pod template from YAML or JSON.
func LoadTemplate(data []byte) (*corev1.Pod, error) {
	var p corev1.Pod
	if err := yaml.UnmarshalStrict(data, &p); err != nil {
		return nil, err
	}
	if p.Kind != "" && p.Kind != "Pod" {
		return nil, fmt.Errorf("pod template has kind %q, want Pod", p.Kind)
	}
	return &p, nil
}

var labelUnsafe = regexp.MustCompile(`[^A-Za-z0-9_.-]`)

// LabelValue makes s a valid label value.
func LabelValue(s string) string {
	s = labelUnsafe.ReplaceAllString(s, "_")
	if len(s) > 63 {
		s = s[:63]
	}
	return strings.Trim(s, "_.-")
}

// JobDirHash is the label value identifying a gridmanager job directory.
func JobDirHash(dir string) string {
	h := sha256.Sum256([]byte(dir))
	return hex.EncodeToString(h[:20])
}

var nameUnsafe = regexp.MustCompile(`[^a-z0-9-]+`)

func generateName(jobDir string) string {
	n := nameUnsafe.ReplaceAllString(strings.ToLower(jobDir), "-")
	if len(n) > 40 {
		n = n[len(n)-40:]
	}
	n = strings.Trim(n, "-")
	if n == "" {
		return "condor-"
	}
	return "condor-" + n + "-"
}

// escape protects a value from the kubelet's $(VAR) expansion.
func escape(s string) string { return strings.ReplaceAll(s, "$", "$$") }

// Build makes the pod for spec in namespace ns.
func Build(spec *jobspec.Spec, ns string, cfg *Config) (*corev1.Pod, error) {
	if cfg.RunnerImage == "" {
		return nil, errors.New("no runner image configured (K8S_GAHP_RUNNER_IMAGE)")
	}
	image := spec.Image
	if image == "" {
		image = cfg.DefaultImage
	}
	if image == "" {
		return nil, errors.New("no container image: set +remote_k8s_image (or container_image with +remote_ContainerImage), or K8S_GAHP_DEFAULT_IMAGE")
	}

	pod := &corev1.Pod{}
	if cfg.Template != nil {
		pod = cfg.Template.DeepCopy()
	}
	if spec.PodPatch != "" {
		if !cfg.AllowPodPatch {
			return nil, errors.New("this access point does not allow K8sPodPatch (K8S_GAHP_ALLOW_POD_PATCH)")
		}
		patched, err := applyPatch(pod, spec.PodPatch)
		if err != nil {
			return nil, fmt.Errorf("K8sPodPatch: %w", err)
		}
		pod = patched
	}
	pod.TypeMeta.APIVersion, pod.TypeMeta.Kind = "v1", "Pod"
	pod.Namespace = ns
	pod.Name = ""
	pod.GenerateName = generateName(spec.JobDirectory)
	if pod.Labels == nil {
		pod.Labels = map[string]string{}
	}
	pod.Labels[LabelManagedBy] = ManagedBy
	pod.Labels[LabelUser] = LabelValue(cfg.User)
	if spec.JobDirectory != "" {
		pod.Labels[LabelJobDir] = JobDirHash(spec.JobDirectory)
	}
	if pod.Annotations == nil {
		pod.Annotations = map[string]string{}
	}
	// The GAHP's own annotations come only from the GAHP, never from a
	// template or a job's patch.
	for k := range pod.Annotations {
		if strings.HasPrefix(k, Prefix) {
			delete(pod.Annotations, k)
		}
	}
	pod.Annotations[AnnotUser] = cfg.User
	pod.Annotations[AnnotJobDir] = spec.JobDirectory
	tr, err := json.Marshal(Transfer{Iwd: spec.Iwd, Inputs: spec.Inputs, Outputs: spec.Outputs, AllOutputs: spec.AllOutputs, MemoryMB: spec.MemoryMB, MaxSeconds: spec.MaxSeconds})
	if err != nil {
		return nil, err
	}
	if len(tr) > maxTransferJSON {
		return nil, fmt.Errorf("the job's file lists are too long (%d bytes; at most %d)", len(tr), maxTransferJSON)
	}
	pod.Annotations[AnnotTransfer] = string(tr)

	ps := &pod.Spec
	ps.RestartPolicy = corev1.RestartPolicyNever
	if ps.AutomountServiceAccountToken == nil {
		ps.AutomountServiceAccountToken = ptr.To(false)
	}
	if ps.EnableServiceLinks == nil {
		ps.EnableServiceLinks = ptr.To(false)
	}
	for _, v := range ps.Volumes {
		if v.Name == volBin || v.Name == volScratch || v.Name == volControl {
			return nil, fmt.Errorf("the pod template uses the reserved volume name %s", v.Name)
		}
	}
	scratch := &corev1.EmptyDirVolumeSource{}
	if spec.DiskKB > 0 && cfg.DiskLimit {
		scratch.SizeLimit = ptr.To(resource.MustParse(fmt.Sprintf("%dKi", spec.DiskKB)))
	}
	ps.Volumes = append(ps.Volumes,
		corev1.Volume{Name: volBin, VolumeSource: corev1.VolumeSource{EmptyDir: &corev1.EmptyDirVolumeSource{}}},
		corev1.Volume{Name: volScratch, VolumeSource: corev1.VolumeSource{EmptyDir: scratch}},
		corev1.Volume{Name: volControl, VolumeSource: corev1.VolumeSource{EmptyDir: &corev1.EmptyDirVolumeSource{}}},
	)
	install := corev1.Container{
		Name:            proto.InstallContainer,
		Image:           cfg.RunnerImage,
		ImagePullPolicy: corev1.PullIfNotPresent,
		Command:         []string{"/k8s-gahp-runner", "install", proto.BinDir},
		VolumeMounts:    []corev1.VolumeMount{{Name: volBin, MountPath: proto.BinDir}},
		Resources: corev1.ResourceRequirements{
			Requests: corev1.ResourceList{corev1.ResourceCPU: resource.MustParse("10m"), corev1.ResourceMemory: resource.MustParse("16Mi")},
			Limits:   corev1.ResourceList{corev1.ResourceMemory: resource.MustParse("64Mi")},
		},
	}
	ps.InitContainers = append([]corev1.Container{install}, ps.InitContainers...)

	idx := -1
	for i, c := range ps.Containers {
		if c.Name == proto.JobContainer {
			idx = i
		}
	}
	if idx < 0 && len(ps.Containers) > 0 {
		idx = 0
	}
	if idx < 0 {
		ps.Containers = []corev1.Container{{}}
		idx = 0
	}
	c := &ps.Containers[idx]
	c.Name = proto.JobContainer
	c.Image = image
	c.Command = []string{proto.Runner, "run", "--"}
	c.Args = []string{escape(spec.Executable)}
	for _, a := range spec.Args {
		c.Args = append(c.Args, escape(a))
	}
	c.WorkingDir = proto.ScratchDir
	for _, e := range spec.Env {
		c.Env = append(c.Env, corev1.EnvVar{Name: e.Name, Value: escape(e.Value)})
	}
	rj, err := json.Marshal(spec.RunnerJob(cfg.StageTimeout, cfg.CollectTimeout))
	if err != nil {
		return nil, err
	}
	c.Env = append(c.Env, corev1.EnvVar{Name: proto.Env, Value: escape(string(rj))})
	c.VolumeMounts = append(c.VolumeMounts,
		corev1.VolumeMount{Name: volBin, MountPath: proto.BinDir, ReadOnly: true},
		corev1.VolumeMount{Name: volScratch, MountPath: proto.ScratchDir},
		corev1.VolumeMount{Name: volControl, MountPath: proto.ControlDir},
	)
	c.ReadinessProbe, c.LivenessProbe, c.StartupProbe = nil, nil, nil
	// A runner that fails (inputs never arrived) explains itself in the
	// pod's status, which the hold reason quotes.
	c.TerminationMessagePolicy = corev1.TerminationMessageFallbackToLogsOnError

	req := c.Resources.Requests
	if req == nil {
		req = corev1.ResourceList{}
	}
	lim := c.Resources.Limits
	if lim == nil {
		lim = corev1.ResourceList{}
	}
	if spec.MilliCPU > 0 {
		q := *resource.NewMilliQuantity(spec.MilliCPU, resource.DecimalSI)
		req[corev1.ResourceCPU] = q
		if cfg.CPULimit {
			lim[corev1.ResourceCPU] = q
		}
	}
	if spec.MemoryMB > 0 {
		q := *resource.NewQuantity(spec.MemoryMB<<20, resource.BinarySI)
		req[corev1.ResourceMemory] = q
		lim[corev1.ResourceMemory] = q
	}
	if spec.DiskKB > 0 {
		q := *resource.NewQuantity(spec.DiskKB<<10, resource.BinarySI)
		req[corev1.ResourceEphemeralStorage] = q
		if cfg.DiskLimit {
			lim[corev1.ResourceEphemeralStorage] = q
		}
	}
	if spec.GPUs > 0 {
		gpu := cfg.GPUResource
		if gpu == "" {
			gpu = "nvidia.com/gpu"
		}
		q := *resource.NewQuantity(spec.GPUs, resource.DecimalSI)
		req[gpu], lim[gpu] = q, q
	}
	if len(req) > 0 {
		c.Resources.Requests = req
	}
	if len(lim) > 0 {
		c.Resources.Limits = lim
	}

	for _, other := range ps.Containers {
		if other.Name == proto.StagerContainer {
			return nil, fmt.Errorf("the pod template uses the reserved container name %s", proto.StagerContainer)
		}
	}
	ps.Containers = append(ps.Containers, corev1.Container{
		Name:                     proto.StagerContainer,
		Image:                    cfg.RunnerImage,
		ImagePullPolicy:          corev1.PullIfNotPresent,
		Command:                  []string{proto.StagerRunner, "stage"},
		Env:                      []corev1.EnvVar{{Name: proto.Env, Value: escape(string(rj))}},
		WorkingDir:               proto.ScratchDir,
		TerminationMessagePolicy: corev1.TerminationMessageFallbackToLogsOnError,
		VolumeMounts: []corev1.VolumeMount{
			{Name: volScratch, MountPath: proto.ScratchDir},
			{Name: volControl, MountPath: proto.ControlDir},
		},
		Resources: corev1.ResourceRequirements{
			Requests: corev1.ResourceList{corev1.ResourceCPU: resource.MustParse("10m"), corev1.ResourceMemory: resource.MustParse("32Mi")},
			Limits:   corev1.ResourceList{corev1.ResourceMemory: resource.MustParse("256Mi")},
		},
	})
	return pod, nil
}

func applyPatch(pod *corev1.Pod, patch string) (*corev1.Pod, error) {
	orig, err := json.Marshal(pod)
	if err != nil {
		return nil, err
	}
	pj, err := yaml.YAMLToJSON([]byte(patch))
	if err != nil {
		return nil, err
	}
	merged, err := strategicpatch.StrategicMergePatch(orig, pj, corev1.Pod{})
	if err != nil {
		return nil, err
	}
	out := &corev1.Pod{}
	if err := json.Unmarshal(merged, out); err != nil {
		return nil, err
	}
	return out, nil
}

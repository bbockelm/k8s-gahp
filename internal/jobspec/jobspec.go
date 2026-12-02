// Package jobspec turns the gridmanager's BLAH_JOB_SUBMIT ad into a
// normalized description of what to stage, run and bring back.
//
// Job attributes reach the GAHP two ways, and both are honored:
//
//   - as top-level attributes: the gridmanager copies a fixed set
//     (RequestMemory, GPUNumber, ...) and every REMOTE_<attr> of the job as
//     <attr>, so a submit file writes +remote_k8s_image = "...";
//   - inside CERequirements, a conjunction of `<attr> == <literal>` that the
//     gridmanager builds from the job's CERequirements list. The blahp turns
//     it into the requirements file its kubernetes_submit.sh reads, which is
//     how HTCondor-CE routes pass k8s_image, RequestCpus and RequestDisk.
//
// A top-level attribute wins over the same name in CERequirements.
package jobspec

import (
	"fmt"
	"math"
	"net/url"
	"path"
	"strings"

	"github.com/PelicanPlatform/classad/ast"
	"github.com/PelicanPlatform/classad/classad"

	"github.com/bbockelm/golang-gahp/blah"

	"github.com/bbockelm/k8s-gahp/internal/proto"
)

// Input is one local file or directory to place in the scratch directory.
type Input struct {
	// Local is an absolute path on the access point.
	Local string `json:"local"`
	// Remote is the scratch-relative path, "." for Contents.
	Remote string `json:"remote"`
	// Contents is true when Local named a directory with a trailing slash:
	// its contents, not the directory, go to the scratch directory.
	Contents bool `json:"contents,omitempty"`
}

// Output is one file or directory to bring back.
type Output struct {
	Remote string `json:"remote"` // scratch-relative
	Local  string `json:"local"`  // absolute on the access point
}

// Spec is a normalized job.
type Spec struct {
	Iwd string

	// Executable is a scratch-relative name when staged, else a path in
	// the image.
	Executable       string
	StagedExecutable bool
	Args             []string
	Env              []blah.EnvVar

	// Stdin/Stdout/Stderr are scratch-relative names, "" for /dev/null.
	Stdin, Stdout, Stderr string

	Inputs []Input
	URLs   []proto.URLInput
	// Outputs are what comes back. AllOutputs is set when the ad has no
	// TransferOutput: like the starter, every new or modified top-level
	// file comes back to Iwd (Outputs then holds only stdout and stderr).
	Outputs    []Output
	AllOutputs bool

	// Image and Namespace are empty when the job does not choose.
	Image     string
	Namespace string

	// Resources. MilliCPU, MemoryMB and DiskKB are 0 when not requested.
	MilliCPU   int64
	MemoryMB   int64
	DiskKB     int64
	GPUs       int64
	MaxSeconds int64
	Queue      string

	// PodPatch is the job's strategic-merge patch for its pod
	// (K8sPodPatch), applied only when the administrator allows it.
	PodPatch string

	// JobDirectory is the gridmanager's per-job name, stable across a
	// repeated submit of the same job.
	JobDirectory string

	// Kubeconfig and Context choose the job's cluster (K8sKubeconfig,
	// K8sContext), overriding the GAHP's: one GAHP may serve several.
	Kubeconfig, Context string

	ceReq map[string]classad.Value
	ad    *classad.ClassAd
}

// value looks name up as a top-level attribute, then in CERequirements.
func (s *Spec) value(name string) (classad.Value, bool) {
	if _, ok := s.ad.Lookup(name); ok {
		v := s.ad.EvaluateAttr(name)
		if !v.IsUndefined() && !v.IsError() {
			return v, true
		}
	}
	v, ok := s.ceReq[strings.ToLower(name)]
	return v, ok
}

func (s *Spec) str(name string) string {
	if v, ok := s.value(name); ok {
		if str, err := v.StringValue(); err == nil {
			return str
		}
	}
	return ""
}

func (s *Spec) number(name string) (float64, bool) {
	v, ok := s.value(name)
	if !ok {
		return 0, false
	}
	if n, err := v.IntValue(); err == nil {
		return float64(n), true
	}
	if f, err := v.RealValue(); err == nil {
		return f, true
	}
	return 0, false
}

func (s *Spec) integer(name string) int64 {
	f, _ := s.number(name)
	return int64(math.Ceil(f))
}

func (s *Spec) boolean(name string, def bool) bool {
	if v, ok := s.value(name); ok {
		if b, err := v.BoolValue(); err == nil {
			return b
		}
	}
	return def
}

// ceRequirements collects `attr == literal` terms of a conjunction.
func ceRequirements(ad *classad.ClassAd) map[string]classad.Value {
	out := map[string]classad.Value{}
	e, ok := ad.Lookup("CERequirements")
	if !ok {
		return out
	}
	var walk func(ast.Expr)
	walk = func(n ast.Expr) {
		b, ok := n.(*ast.BinaryOp)
		if !ok {
			return
		}
		switch b.Op {
		case "&&":
			walk(b.Left)
			walk(b.Right)
		case "==", "=?=":
			ref, ok := b.Left.(*ast.AttributeReference)
			if !ok {
				return
			}
			var v classad.Value
			switch lit := b.Right.(type) {
			case *ast.StringLiteral:
				v = classad.NewStringValue(lit.Value)
			case *ast.IntegerLiteral:
				v = classad.NewIntValue(lit.Value)
			case *ast.RealLiteral:
				v = classad.NewRealValue(lit.Value)
			case *ast.BooleanLiteral:
				v = classad.NewBoolValue(lit.Value)
			default:
				return
			}
			out[strings.ToLower(ref.Name)] = v
		}
	}
	walk(e.AST())
	return out
}

func isURL(s string) bool {
	u, err := url.Parse(s)
	return err == nil && (u.Scheme == "http" || u.Scheme == "https") && u.Host != ""
}

// cleanRemote validates a scratch-relative path.
func cleanRemote(p string) (string, error) {
	c := path.Clean(strings.TrimSpace(p))
	if c == "." || path.IsAbs(c) || c == ".." || strings.HasPrefix(c, "../") {
		return "", fmt.Errorf("output path %q leaves the job's scratch directory", p)
	}
	if strings.HasPrefix(c+"/", proto.TarControlPrefix) {
		return "", fmt.Errorf("output path %q is reserved", p)
	}
	return c, nil
}

// Parse builds a Spec from a BLAH_JOB_SUBMIT ad.
func Parse(ad *classad.ClassAd) (*Spec, error) {
	s := &Spec{ad: ad, ceReq: ceRequirements(ad)}
	s.Iwd = s.str("Iwd")
	if s.Iwd == "" || !path.IsAbs(s.Iwd) {
		return nil, fmt.Errorf("submit ad needs an absolute Iwd, got %q", s.Iwd)
	}
	cmd := s.str("Cmd")
	if cmd == "" {
		return nil, blah.Errorf(7, "Cannot parse Cmd attribute in classad")
	}
	if s.boolean("StageCmd", true) {
		local := blah.Resolve(s.Iwd, cmd)
		s.Executable = path.Base(local)
		s.StagedExecutable = true
		s.Inputs = append(s.Inputs, Input{Local: local, Remote: s.Executable})
	} else {
		s.Executable = cmd
	}

	var err error
	if s.Args, err = blah.Arguments(ad); err != nil {
		return nil, err
	}
	if s.Env, err = blah.Environment(ad); err != nil {
		return nil, err
	}

	if in := s.str("In"); in != "" && in != "/dev/null" {
		s.Stdin = proto.Stdin
		s.Inputs = append(s.Inputs, Input{Local: blah.Resolve(s.Iwd, in), Remote: s.Stdin})
	}
	if out := s.str("Out"); out != "" && out != "/dev/null" {
		s.Stdout = proto.Stdout
		s.Outputs = append(s.Outputs, Output{Remote: proto.Stdout, Local: blah.Resolve(s.Iwd, out)})
	}
	if e := s.str("Err"); e != "" && e != "/dev/null" {
		local := blah.Resolve(s.Iwd, e)
		if s.Stdout != "" && local == s.Outputs[0].Local {
			s.Stderr = proto.Stdout // same file: merge, like the starter
		} else {
			s.Stderr = proto.Stderr
			s.Outputs = append(s.Outputs, Output{Remote: proto.Stderr, Local: local})
		}
	}

	seen := map[string]bool{}
	for _, in := range s.Inputs {
		seen[in.Remote] = true
	}
	for _, item := range blah.StringList(s.str("TransferInput")) {
		if isURL(item) {
			u, _ := url.Parse(item)
			name := path.Base(u.Path)
			if name == "/" || name == "." || name == "" {
				return nil, fmt.Errorf("input URL %s names no file", item)
			}
			s.URLs = append(s.URLs, proto.URLInput{URL: item, Name: name})
			continue
		}
		if strings.Contains(item, "://") {
			return nil, fmt.Errorf("input %s: only http and https URLs are supported", item)
		}
		contents := strings.HasSuffix(item, "/")
		local := blah.Resolve(s.Iwd, strings.TrimRight(item, "/"))
		remote := path.Base(local)
		if contents {
			remote = "."
		}
		if !contents && seen[remote] {
			continue
		}
		seen[remote] = true
		s.Inputs = append(s.Inputs, Input{Local: local, Remote: remote, Contents: contents})
	}

	remaps := blah.Remaps(s.str("TransferOutputRemaps"))
	if _, ok := ad.Lookup("TransferOutput"); !ok {
		s.AllOutputs = true
	}
	for _, item := range blah.StringList(s.str("TransferOutput")) {
		remote, err := cleanRemote(item)
		if err != nil {
			return nil, err
		}
		// Like the starter, only the basename comes back unless remapped.
		local := path.Base(remote)
		if dst, ok := remaps[item]; ok {
			local = dst
		} else if dst, ok := remaps[local]; ok {
			local = dst
		}
		s.Outputs = append(s.Outputs, Output{Remote: remote, Local: blah.Resolve(s.Iwd, local)})
	}

	s.Image = strings.TrimPrefix(s.str("k8s_image"), "docker://")
	if s.Image == "" {
		s.Image = strings.TrimPrefix(s.str("ContainerImage"), "docker://")
	}
	s.Namespace = s.str("k8s_namespace")
	if cpus, ok := s.number("RequestCpus"); ok && cpus > 0 {
		s.MilliCPU = int64(math.Ceil(cpus * 1000))
	}
	s.MemoryMB = s.integer("RequestMemory")
	s.DiskKB = s.integer("RequestDisk")
	if s.GPUs = s.integer("GPUNumber"); s.GPUs == 0 {
		s.GPUs = s.integer("RequestGPUs")
	}
	s.MaxSeconds = s.integer("BatchRuntime")
	s.Queue = s.str("Queue")
	s.PodPatch = s.str("K8sPodPatch")
	s.JobDirectory = s.str("JobDirectory")
	s.Kubeconfig = s.str("K8sKubeconfig")
	s.Context = s.str("K8sContext")
	if s.Kubeconfig != "" && !path.IsAbs(s.Kubeconfig) {
		return nil, fmt.Errorf("K8sKubeconfig must be an absolute path, got %q", s.Kubeconfig)
	}
	return s, nil
}

// RunnerJob is the runner's half of the spec.
func (s *Spec) RunnerJob(stageTimeout, collectTimeout int64) proto.Job {
	return proto.Job{
		Stdin:            s.Stdin,
		Stdout:           s.Stdout,
		Stderr:           s.Stderr,
		URLs:             s.URLs,
		MaxSeconds:       s.MaxSeconds,
		StageTimeout:     stageTimeout,
		CollectTimeout:   collectTimeout,
		StagedExecutable: s.StagedExecutable,
	}
}

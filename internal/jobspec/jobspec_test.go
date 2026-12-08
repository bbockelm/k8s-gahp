package jobspec

import (
	"reflect"
	"testing"

	"github.com/PelicanPlatform/classad/classad"

	"github.com/bbockelm/k8s-gahp/internal/proto"
)

func mustParse(t *testing.T, ad string) *Spec {
	t.Helper()
	a, err := classad.Parse(ad)
	if err != nil {
		t.Fatal(err)
	}
	s, err := Parse(a)
	if err != nil {
		t.Fatal(err)
	}
	return s
}

func TestParse(t *testing.T) {
	s := mustParse(t, `[
		Cmd = "/home/u/job/run.sh"; Iwd = "/home/u/job"; gridtype = "kubernetes";
		Arguments = "a 'b c'"; Environment = "X=1";
		In = "in.txt"; Out = "out.txt"; Err = "/home/u/job/out.txt";
		TransferInput = "data.csv,/abs/lib/,https://example.org/f.tgz";
		TransferOutput = "result.dat, sub/deep.txt";
		TransferOutputRemaps = "result.dat=renamed.dat";
		RequestMemory = 2048; GPUNumber = 1; BatchRuntime = 3600;
		JobDirectory = "ap_1.0_123";
		k8s_image = "docker://alpine:3"; k8s_namespace = "team-a"
	]`)
	if s.Executable != "run.sh" || !s.StagedExecutable || s.Stdin != proto.Stdin || s.Stdout != proto.Stdout || s.Stderr != proto.Stdout {
		t.Fatalf("%+v", s)
	}
	if !reflect.DeepEqual(s.Args, []string{"a", "b c"}) || len(s.Env) != 1 {
		t.Fatalf("args %q env %v", s.Args, s.Env)
	}
	wantIn := []Input{
		{Local: "/home/u/job/run.sh", Remote: "run.sh"},
		{Local: "/home/u/job/in.txt", Remote: proto.Stdin},
		{Local: "/home/u/job/data.csv", Remote: "data.csv"},
		{Local: "/abs/lib", Remote: ".", Contents: true},
	}
	if !reflect.DeepEqual(s.Inputs, wantIn) {
		t.Fatalf("inputs %+v", s.Inputs)
	}
	if !reflect.DeepEqual(s.URLs, []proto.URLInput{{URL: "https://example.org/f.tgz", Name: "f.tgz"}}) {
		t.Fatalf("urls %+v", s.URLs)
	}
	wantOut := []Output{
		{Remote: proto.Stdout, Local: "/home/u/job/out.txt"},
		{Remote: "result.dat", Local: "/home/u/job/renamed.dat"},
		{Remote: "sub/deep.txt", Local: "/home/u/job/deep.txt"},
	}
	if !reflect.DeepEqual(s.Outputs, wantOut) || s.AllOutputs {
		t.Fatalf("outputs %+v", s.Outputs)
	}
	if s.Image != "alpine:3" || s.Namespace != "team-a" || s.MemoryMB != 2048 || s.GPUs != 1 ||
		s.MaxSeconds != 3600 || s.JobDirectory != "ap_1.0_123" || s.MilliCPU != 0 || s.DiskKB != 0 {
		t.Fatalf("%+v", s)
	}
}

// What the gridmanager builds from +CERequirements = "RequestCpus,RequestDisk,k8s_image".
func TestCERequirements(t *testing.T) {
	s := mustParse(t, `[
		Cmd = "/bin/hostname"; StageCmd = false; Iwd = "/tmp";
		CERequirements = RequestCpus == 2.5 && RequestDisk == 1048576 && k8s_image == "busybox" && k8s_namespace == "ce" && Other =?= true;
		k8s_namespace = "top-level-wins"
	]`)
	if s.Executable != "/bin/hostname" || s.StagedExecutable || len(s.Inputs) != 0 {
		t.Fatalf("%+v", s)
	}
	if v, ok := s.value("Other"); !ok || v.String() != "true" {
		t.Errorf("an =?= term was not read: %v %v", v, ok)
	}
	if s.MilliCPU != 2500 || s.DiskKB != 1048576 || s.Image != "busybox" || s.Namespace != "top-level-wins" {
		t.Fatalf("%+v", s)
	}
}

// What an HTCondor-CE route gives every batch GAHP for xcount = 8: the
// cores as SMPGranularity (per node) and NodeNumber (in all).
func TestCECores(t *testing.T) {
	s := mustParse(t, `[Cmd = "x"; Iwd = "/w"; SMPGranularity = 8; NodeNumber = 8]`)
	if s.MilliCPU != 8000 {
		t.Fatalf("MilliCPU %d, want 8000", s.MilliCPU)
	}
	s = mustParse(t, `[Cmd = "x"; Iwd = "/w"; SMPGranularity = 8; NodeNumber = 8; RequestCpus = 2]`)
	if s.MilliCPU != 2000 {
		t.Fatalf("RequestCpus should win: MilliCPU %d", s.MilliCPU)
	}
}

func TestNoTransferOutputMeansAll(t *testing.T) {
	s := mustParse(t, `[Cmd = "x"; Iwd = "/w"; Out = "o"; ContainerImage = "debian"]`)
	if !s.AllOutputs || len(s.Outputs) != 1 || s.Stderr != "" || s.Image != "debian" {
		t.Fatalf("%+v", s)
	}
}

func TestParseRejects(t *testing.T) {
	for _, ad := range []string{
		`[Cmd = "/bin/x"]`,
		`[Iwd = "/x"]`,
		`[Cmd = "/bin/x"; Iwd = "/x"; TransferOutput = "../escape"]`,
		`[Cmd = "/bin/x"; Iwd = "/x"; TransferOutput = "/etc/passwd"]`,
		`[Cmd = "/bin/x"; Iwd = "/x"; TransferOutput = ".k8s-gahp-control/exit.json"]`,
		`[Cmd = "/bin/x"; Iwd = "/x"; TransferInput = "osdf:///ns/file"]`,
		`[Cmd = "/bin/x"; Iwd = "/x"; TransferInput = "https://example.org/"]`,
	} {
		a, err := classad.Parse(ad)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := Parse(a); err == nil {
			t.Errorf("accepted %s", ad)
		}
	}
}

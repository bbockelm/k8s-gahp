// Package proto is the contract between the GAHP and the runner it puts in
// each job's pod: paths, file names, and the JSON they exchange. The runner
// imports only this package and the standard library.
package proto

// Paths inside the pod.
const (
	// BinDir is an emptyDir the install init container copies the runner
	// into, so it runs in the user's image without the image providing it.
	BinDir = "/k8s-gahp/bin"
	// Runner is the runner's path inside the job container.
	Runner = BinDir + "/k8s-gahp-runner"
	// ScratchDir is the job's working directory, an emptyDir. Inputs land
	// here and outputs are collected from here.
	ScratchDir = "/k8s-gahp/scratch"
	// ControlDir holds the runner's markers and records, an emptyDir kept
	// out of the scratch directory so output collection never sees it. The
	// job container mounts it read-write, because the runner there writes
	// the exit record and the snapshot; a job can therefore rewrite its own
	// exit record, which trusts the job no further than its exit status.
	ControlDir = "/k8s-gahp/control"
)

// Files in ControlDir.
const (
	// InputsDone is created once every input has been unpacked; the runner
	// starts the job only after it exists.
	InputsDone = "inputs-done"
	// ExitFile is the job's Exit record, written when the job ends. A job
	// container killed outright (an OOM kill takes the whole container)
	// leaves none; its container status says what happened instead.
	ExitFile = "exit.json"
	// Snapshot records the scratch directory's top-level files before the
	// job ran, so "all new and modified files" can be computed afterwards.
	Snapshot = "snapshot.json"
	// Collected is created by the GAHP once it holds the outputs; the
	// stager then exits and the pod completes.
	Collected = "collected"
	// Owner is the job container's user, "uid:gid", written by the runner
	// as it starts. The stager gives the inputs it unpacks to that user.
	Owner = "owner"
)

// Names in the scratch directory.
const (
	Stdin  = ".k8s-gahp-stdin"
	Stdout = "_condor_stdout"
	Stderr = "_condor_stderr"
)

// TarControlPrefix prefixes the entries of an output tar stream that carry
// records rather than outputs; output paths never start with it because
// the runner refuses to collect hidden control names.
const TarControlPrefix = ".k8s-gahp-control/"

// Entries under TarControlPrefix.
const (
	TarExit    = TarControlPrefix + ExitFile
	TarMissing = TarControlPrefix + "missing.json"
)

// Env is the environment variable carrying the Job to the runner.
const Env = "K8S_GAHP_JOB"

// Container names in the pod. The stager runs the runner image and does
// all file transfer, so it survives whatever happens to the job container.
const (
	JobContainer     = "job"
	StagerContainer  = "k8s-gahp-stager"
	InstallContainer = "k8s-gahp-install"
	// StagerRunner is the runner's path in the stager (the runner image).
	StagerRunner = "/k8s-gahp-runner"
)

// Job is what the runner needs beyond its command line (which is the job's
// executable and arguments).
type Job struct {
	// Stdin, Stdout, Stderr are scratch-relative names, or "" for
	// /dev/null. Stdout and Stderr may be equal (merged).
	Stdin  string `json:"stdin,omitempty"`
	Stdout string `json:"stdout,omitempty"`
	Stderr string `json:"stderr,omitempty"`
	// URLs are fetched by the runner into the scratch directory before the
	// job starts: inputs the access point never touches.
	URLs []URLInput `json:"urls,omitempty"`
	// MaxSeconds stops the job after this long (0: no limit).
	MaxSeconds int64 `json:"maxSeconds,omitempty"`
	// StageTimeout bounds how long the job waits for its inputs, and
	// CollectTimeout how long the stager keeps a finished pod for the GAHP
	// to take the outputs, in seconds.
	StageTimeout   int64 `json:"stageTimeout"`
	CollectTimeout int64 `json:"collectTimeout"`
	// Executable is staged (a scratch-relative name the runner makes
	// executable) rather than a path in the image.
	StagedExecutable bool `json:"stagedExecutable,omitempty"`
}

// URLInput is one URL to fetch.
type URLInput struct {
	URL  string `json:"url"`
	Name string `json:"name"`
}

// Exit records how the job ended.
type Exit struct {
	// ExitCode is set when the job exited normally.
	ExitCode int `json:"exitCode"`
	// Signal is set (non-zero) when the job was killed by a signal.
	Signal int `json:"signal,omitempty"`
	// OOMKilled is set when the kernel's OOM killer fired in the pod's
	// memory cgroup while the job ran.
	OOMKilled bool `json:"oomKilled,omitempty"`
	// TimedOut is set when the runner stopped the job at MaxSeconds.
	TimedOut bool `json:"timedOut,omitempty"`
	// Error is set when the job could not be started (or an input URL
	// could not be fetched); nothing ran.
	Error string `json:"error,omitempty"`

	WallSeconds float64 `json:"wallSeconds"`
	UserSeconds float64 `json:"userSeconds"`
	SysSeconds  float64 `json:"sysSeconds"`
	// MaxRSSKB is the job's peak resident set size.
	MaxRSSKB int64 `json:"maxRssKB,omitempty"`
}

// Missing lists requested outputs that did not exist.
type Missing struct {
	Paths []string `json:"paths"`
}

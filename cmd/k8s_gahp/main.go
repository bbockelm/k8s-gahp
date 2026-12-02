// Command k8s_gahp is a batch GAHP that runs HTCondor jobs as Kubernetes
// pods. It speaks the blahp's protocol on stdin/stdout, so HTCondor uses it
// with no code changes:
//
//	# condor_config
//	KUBERNETES_GAHP = /usr/libexec/condor/k8s_gahp
//	K8S_GAHP_RUNNER_IMAGE = ghcr.io/bbockelm/k8s-gahp-runner:v0.1.0
//
//	# submit file
//	universe = grid
//	grid_resource = batch kubernetes
//	+remote_k8s_image = "python:3.13"
//
// Each setting is read, in order of precedence, from a command-line flag,
// an environment variable of the same name, or the HTCondor configuration.
package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"io"
	"log/slog"
	"os"
	"os/signal"
	"os/user"
	"path/filepath"
	"regexp"
	"strconv"
	"strings"
	"syscall"
	"time"

	"github.com/htcondor/golang-htcondor/config"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/client-go/kubernetes"
	"k8s.io/client-go/rest"
	"k8s.io/client-go/tools/clientcmd"

	"github.com/bbockelm/golang-gahp/blah"
	"github.com/bbockelm/golang-gahp/server"

	"github.com/bbockelm/k8s-gahp/backend"
	"github.com/bbockelm/k8s-gahp/internal/podspec"
)

// version is set at build time with -ldflags "-X main.version=...": the
// git tag (v1.2.3) for a release, git describe output otherwise.
var version = "dev"

// RunnerRepo is where release workflows push the runner image, tagged with
// the git tag (.github/workflows/release-container.yml).
const RunnerRepo = "ghcr.io/bbockelm/k8s-gahp-runner"

var releaseVersion = regexp.MustCompile(`^v[0-9]+\.[0-9]+\.[0-9]+$`)

// defaultRunnerImage is the runner image a release build uses when
// K8S_GAHP_RUNNER_IMAGE is unset: the image published for the same tag.
// Other builds have no published image and must be configured.
func defaultRunnerImage(version string) string {
	if releaseVersion.MatchString(version) {
		return RunnerRepo + ":" + version
	}
	return ""
}

type settings struct {
	flags  map[string]*string
	condor *config.Config
}

func (s *settings) get(name string) string {
	if p, ok := s.flags[name]; ok && *p != "" {
		return *p
	}
	if v, ok := os.LookupEnv(name); ok {
		return v
	}
	if s.condor != nil {
		if v, ok := s.condor.Get(name); ok {
			return v
		}
	}
	return ""
}

func (s *settings) boolean(name string, def bool) bool {
	switch strings.ToLower(strings.TrimSpace(s.get(name))) {
	case "true", "yes", "1", "on":
		return true
	case "false", "no", "0", "off":
		return false
	}
	return def
}

func (s *settings) integer(name string, def int) int {
	if n, err := strconv.Atoi(strings.TrimSpace(s.get(name))); err == nil {
		return n
	}
	return def
}

func (s *settings) list(name string) []string {
	var out []string
	for _, f := range strings.FieldsFunc(s.get(name), func(r rune) bool { return r == ',' || r == ' ' || r == '\t' }) {
		out = append(out, f)
	}
	return out
}

var knobs = []struct{ name, help string }{
	{"K8S_GAHP_KUBECONFIG", "kubeconfig file (default: $KUBECONFIG, then ~/.kube/config of the job owner)"},
	{"K8S_GAHP_CONTEXT", "kubeconfig context (default: the current context)"},
	{"K8S_GAHP_IN_CLUSTER", "use the pod's service account (the access point runs in the cluster)"},
	{"K8S_GAHP_NAMESPACE", "namespace for jobs that name none (default: the context's, else default)"},
	{"K8S_GAHP_ALLOWED_NAMESPACES", "namespaces jobs may choose (default: any)"},
	{"K8S_GAHP_ALLOW_JOB_KUBECONFIG_PLUGINS", "let a kubeconfig a job names (K8sKubeconfig) run exec or auth-provider credential plugins (default false)"},
	{"K8S_GAHP_RUNNER_IMAGE", "image holding the in-pod runner"},
	{"K8S_GAHP_DEFAULT_IMAGE", "image for jobs that name none"},
	{"K8S_GAHP_POD_TEMPLATE", "YAML pod template every job's pod starts from"},
	{"K8S_GAHP_ALLOW_POD_PATCH", "let jobs patch their pod with +remote_K8sPodPatch (default false)"},
	{"K8S_GAHP_GPU_RESOURCE", "extended resource for GPUs (default nvidia.com/gpu)"},
	{"K8S_GAHP_CPU_LIMIT", "also set a CPU limit equal to the request (default false)"},
	{"K8S_GAHP_DISK_LIMIT", "also limit ephemeral storage to RequestDisk (default false)"},
	{"K8S_GAHP_STAGE_TIMEOUT", "seconds a started pod waits for its inputs (default 21600)"},
	{"K8S_GAHP_COLLECT_TIMEOUT", "seconds a finished pod waits for its outputs to be taken (default 86400)"},
	{"K8S_GAHP_STATE_DIR", "local record of delivered jobs and the pod-signing key (default ~/.k8s_gahp)"},
	{"K8S_GAHP_CLEANUP", "delete pods once their outputs are delivered (default true)"},
	{"K8S_GAHP_QPS", "requests per second to each API server (default 20)"},
	{"K8S_GAHP_BURST", "request burst to each API server (default 40)"},
	{"K8S_GAHP_MAX_TRANSFERS", "concurrent stage-ins and stage-outs (default 8)"},
	{"K8S_GAHP_LOG", "log file (default: stderr, which the gridmanager logs)"},
	{"K8S_GAHP_DEBUG", "log at debug level"},
}

func main() {
	if err := run(); err != nil && !errors.Is(err, server.ErrQuit) && !errors.Is(err, io.EOF) {
		fmt.Fprintln(os.Stderr, "k8s_gahp:", err)
		os.Exit(1)
	}
}

func run() error {
	s := &settings{flags: map[string]*string{}}
	fs := flag.NewFlagSet("k8s_gahp", flag.ContinueOnError)
	for _, k := range knobs {
		name := strings.ToLower(strings.ReplaceAll(strings.TrimPrefix(k.name, "K8S_GAHP_"), "_", "-"))
		s.flags[k.name] = fs.String(name, "", k.help+" ("+k.name+")")
	}
	noCondor := fs.Bool("no-condor-config", false, "do not read the HTCondor configuration")
	showVersion := fs.Bool("version", false, "print the version and exit")
	if err := fs.Parse(os.Args[1:]); err != nil {
		return err
	}
	if *showVersion {
		fmt.Println("k8s_gahp", version)
		return nil
	}
	if !*noCondor {
		if cfg, err := config.NewWithOptions(config.ConfigOptions{Subsystem: "K8S_GAHP"}); err == nil {
			s.condor = cfg
		} else {
			fmt.Fprintln(os.Stderr, "k8s_gahp: reading HTCondor configuration:", err)
		}
	}
	log, closeLog, err := newLogger(s)
	if err != nil {
		return err
	}
	defer closeLog()

	me, err := user.Current()
	if err != nil {
		return fmt.Errorf("who am I: %w", err)
	}
	// The gridmanager may start GAHPs without HOME; the kubeconfig and the
	// state directory default to the owner's home.
	if os.Getenv("HOME") == "" && me.HomeDir != "" {
		os.Setenv("HOME", me.HomeDir)
	}

	// Configuration errors do not stop the GAHP: every submit fails with
	// the error, so jobs are held with it instead of idling silently.
	var initErr error
	cs, rc, ns, err := kubeClient(s, s.get("K8S_GAHP_KUBECONFIG"), s.get("K8S_GAHP_CONTEXT"), s.boolean("K8S_GAHP_IN_CLUSTER", false))
	if err != nil {
		initErr = err
		log.Warn("no Kubernetes cluster of the GAHP's own; only jobs naming one (K8sKubeconfig, K8sContext) can run", "err", err)
	}
	allowPlugins := s.boolean("K8S_GAHP_ALLOW_JOB_KUBECONFIG_PLUGINS", false)
	connect := func(ref backend.ClusterRef) (*backend.Connection, error) {
		var (
			jcs kubernetes.Interface
			jrc *rest.Config
			jns string
			err error
		)
		if ref.Kubeconfig == "" {
			// Another context of the administrator's kubeconfig.
			jcs, jrc, jns, err = kubeClient(s, s.get("K8S_GAHP_KUBECONFIG"), ref.Context, false)
		} else {
			var cc clientcmd.ClientConfig
			if cc, err = jobKubeconfig(ref.Kubeconfig, ref.Context, allowPlugins); err == nil {
				jcs, jrc, jns, err = clientFrom(s, cc)
			}
		}
		if err != nil {
			return nil, err
		}
		return &backend.Connection{Client: jcs, Exec: &backend.RESTExecer{Client: jcs, Config: jrc}, Namespace: jns}, nil
	}
	if s.condor != nil {
		for _, w := range blah.IdentityWarnings(s.condor.Get) {
			log.Warn(w)
		}
	}
	if v := s.get("K8S_GAHP_NAMESPACE"); v != "" {
		ns = v
	}
	podCfg := podspec.Config{
		RunnerImage:    s.get("K8S_GAHP_RUNNER_IMAGE"),
		DefaultImage:   s.get("K8S_GAHP_DEFAULT_IMAGE"),
		AllowPodPatch:  s.boolean("K8S_GAHP_ALLOW_POD_PATCH", false),
		GPUResource:    corev1.ResourceName(s.get("K8S_GAHP_GPU_RESOURCE")),
		CPULimit:       s.boolean("K8S_GAHP_CPU_LIMIT", false),
		DiskLimit:      s.boolean("K8S_GAHP_DISK_LIMIT", false),
		User:           me.Username,
		StageTimeout:   int64(s.integer("K8S_GAHP_STAGE_TIMEOUT", 6*3600)),
		CollectTimeout: int64(s.integer("K8S_GAHP_COLLECT_TIMEOUT", 24*3600)),
	}
	if podCfg.RunnerImage == "" {
		podCfg.RunnerImage = defaultRunnerImage(version)
	}
	if p := s.get("K8S_GAHP_POD_TEMPLATE"); p != "" {
		data, err := os.ReadFile(expandHome(p))
		if err == nil {
			podCfg.Template, err = podspec.LoadTemplate(data)
		}
		if err != nil && initErr == nil {
			initErr = fmt.Errorf("K8S_GAHP_POD_TEMPLATE %s: %w", p, err)
		}
	}
	stateDir := s.get("K8S_GAHP_STATE_DIR")
	if stateDir == "" {
		stateDir = filepath.Join(me.HomeDir, ".k8s_gahp")
	}
	var execer backend.Execer
	if cs != nil {
		execer = &backend.RESTExecer{Client: cs, Config: rc}
	}
	be := backend.New(cs, execer, backend.Config{
		Pod:               podCfg,
		DefaultNamespace:  ns,
		AllowedNamespaces: s.list("K8S_GAHP_ALLOWED_NAMESPACES"),
		Connect:           connect,
		StateDir:          expandHome(stateDir),
		Cleanup:           s.boolean("K8S_GAHP_CLEANUP", true),
		MaxTransfers:      s.integer("K8S_GAHP_MAX_TRANSFERS", 8),
		FileMode:          0o666 &^ currentUmask(),
		Logger:            log,
	}, initErr)
	defer be.Close()
	be.PruneState(30 * 24 * time.Hour)

	srv := blah.NewServer(be, blah.Options{Logger: log})
	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGTERM, syscall.SIGINT)
	defer stop()
	log.Info("k8s_gahp starting", "version", version, "namespace", ns, "pid", os.Getpid())
	err = srv.Serve(ctx, os.Stdin, os.Stdout)
	log.Info("k8s_gahp exiting", "reason", err)
	return err
}

// kubeClient loads a client configuration (a kubeconfig and context, or
// the pod's service account) and its default namespace.
func kubeClient(s *settings, kubeconfig, kubeContext string, inCluster bool) (kubernetes.Interface, *rest.Config, string, error) {
	var rc *rest.Config
	ns := "default"
	if inCluster {
		var err error
		if rc, err = rest.InClusterConfig(); err != nil {
			return nil, nil, ns, fmt.Errorf("in-cluster configuration: %w", err)
		}
		if b, err := os.ReadFile("/var/run/secrets/kubernetes.io/serviceaccount/namespace"); err == nil {
			ns = strings.TrimSpace(string(b))
		}
	} else {
		rules := clientcmd.NewDefaultClientConfigLoadingRules()
		if kubeconfig != "" {
			rules.ExplicitPath = expandHome(kubeconfig)
		}
		cc := clientcmd.NewNonInteractiveDeferredLoadingClientConfig(rules, &clientcmd.ConfigOverrides{CurrentContext: kubeContext})
		var err error
		if rc, err = cc.ClientConfig(); err != nil {
			return nil, nil, ns, fmt.Errorf("no usable kubeconfig (%s): %w", strings.Join(rules.GetLoadingPrecedence(), ", "), err)
		}
		if n, _, err := cc.Namespace(); err == nil && n != "" {
			ns = n
		}
	}
	return newClient(s, rc, ns)
}

// clientFrom makes a client from a loaded configuration.
func clientFrom(s *settings, cc clientcmd.ClientConfig) (kubernetes.Interface, *rest.Config, string, error) {
	rc, err := cc.ClientConfig()
	if err != nil {
		return nil, nil, "", err
	}
	ns := "default"
	if n, _, err := cc.Namespace(); err == nil && n != "" {
		ns = n
	}
	return newClient(s, rc, ns)
}

// jobKubeconfig loads a kubeconfig a job names. The ad's author need not
// be the user the GAHP runs as (a GlideinWMS factory, a CE), so the file
// must be the GAHP user's or root's and writable by no one else, and its
// credential plugins, which run commands as the GAHP user, are refused
// unless allowPlugins. The file is read once, through the descriptor
// checked, so it cannot be swapped between check and use.
func jobKubeconfig(path, kubeContext string, allowPlugins bool) (clientcmd.ClientConfig, error) {
	data, err := readTrusted(path)
	if err != nil {
		return nil, fmt.Errorf("K8sKubeconfig %s: %w", path, err)
	}
	cfg, err := clientcmd.Load(data)
	if err != nil {
		return nil, fmt.Errorf("K8sKubeconfig %s: %w", path, err)
	}
	// Relative certificate and token paths are relative to the file, as
	// clientcmd's own loader makes them.
	for _, c := range cfg.Clusters {
		c.LocationOfOrigin = path
	}
	for _, a := range cfg.AuthInfos {
		a.LocationOfOrigin = path
	}
	if err := clientcmd.ResolveLocalPaths(cfg); err != nil {
		return nil, fmt.Errorf("K8sKubeconfig %s: %w", path, err)
	}
	name := kubeContext
	if name == "" {
		name = cfg.CurrentContext
	}
	kctx, ok := cfg.Contexts[name]
	if !ok {
		return nil, fmt.Errorf("K8sKubeconfig %s has no context %q", path, name)
	}
	if ai := cfg.AuthInfos[kctx.AuthInfo]; ai != nil && (ai.Exec != nil || ai.AuthProvider != nil) && !allowPlugins {
		return nil, fmt.Errorf("K8sKubeconfig %s: user %q uses a credential plugin (exec or auth-provider), which this access point does not allow in a kubeconfig a job names (K8S_GAHP_ALLOW_JOB_KUBECONFIG_PLUGINS)", path, kctx.AuthInfo)
	}
	return clientcmd.NewNonInteractiveClientConfig(*cfg, name, &clientcmd.ConfigOverrides{}, nil), nil
}

// readTrusted reads a regular file owned by this user or root and
// writable by neither group nor others.
func readTrusted(path string) ([]byte, error) {
	f, err := os.Open(path)
	if err != nil {
		return nil, err
	}
	defer f.Close()
	fi, err := f.Stat()
	if err != nil {
		return nil, err
	}
	if !fi.Mode().IsRegular() {
		return nil, errors.New("not a regular file")
	}
	if fi.Mode().Perm()&0o022 != 0 {
		return nil, fmt.Errorf("writable by group or others (mode %v)", fi.Mode().Perm())
	}
	st, ok := fi.Sys().(*syscall.Stat_t)
	if !ok {
		return nil, errors.New("cannot read the owner")
	}
	if uid := int(st.Uid); uid != os.Getuid() && uid != 0 {
		return nil, fmt.Errorf("owned by uid %d, neither this user (uid %d) nor root", uid, os.Getuid())
	}
	return io.ReadAll(io.LimitReader(f, 16<<20))
}

func newClient(s *settings, rc *rest.Config, ns string) (kubernetes.Interface, *rest.Config, string, error) {
	rc.UserAgent = "k8s_gahp/" + version
	rc.QPS = float32(s.integer("K8S_GAHP_QPS", 20))
	rc.Burst = s.integer("K8S_GAHP_BURST", 40)
	cs, err := kubernetes.NewForConfig(rc)
	if err != nil {
		return nil, nil, ns, err
	}
	return cs, rc, ns, nil
}

func currentUmask() os.FileMode {
	old := syscall.Umask(0o022)
	syscall.Umask(old)
	return os.FileMode(old)
}

func expandHome(p string) string {
	if p == "~" || strings.HasPrefix(p, "~/") {
		if home, err := os.UserHomeDir(); err == nil {
			return filepath.Join(home, p[1:])
		}
	}
	return p
}

func newLogger(s *settings) (*slog.Logger, func(), error) {
	level := slog.LevelInfo
	if s.boolean("K8S_GAHP_DEBUG", false) {
		level = slog.LevelDebug
	}
	var w io.Writer = os.Stderr
	closer := func() {}
	if p := s.get("K8S_GAHP_LOG"); p != "" {
		f, err := os.OpenFile(expandHome(p), os.O_CREATE|os.O_APPEND|os.O_WRONLY, 0o600)
		if err != nil {
			return nil, nil, fmt.Errorf("K8S_GAHP_LOG: %w", err)
		}
		w = f
		closer = func() { f.Close() }
	} else if level == slog.LevelInfo {
		// The gridmanager copies every stderr line into its log.
		level = slog.LevelWarn
	}
	slog.SetDefault(slog.New(slog.NewTextHandler(w, &slog.HandlerOptions{Level: slog.LevelWarn})))
	return slog.New(slog.NewTextHandler(w, &slog.HandlerOptions{Level: level})), closer, nil
}

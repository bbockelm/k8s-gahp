// Package backend runs blahp-protocol jobs as Kubernetes pods.
//
// BLAH_JOB_SUBMIT creates a pod (see podspec) and returns at once. A
// controller watching the pods this GAHP owns drives each one forward
// through the exec API into the pod's stager container: once the stager
// runs it streams the inputs in, and once the job container has ended it
// streams the outputs out into Iwd, records the result on the pod and in
// the state directory, lets the stager exit, and deletes the pod.
// BLAH_JOB_STATUS only reads: JobStatus 4 means the outputs are in place.
//
// Everything needed to finish a job is on its pod, and the job id names the
// pod and, when the job chose one, its cluster (kubeconfig and context), so
// a restarted GAHP finishes jobs an earlier one started. What the pod
// carries is trusted only under a MAC made with a key kept in the state
// directory (see sign.go). One GAHP serves every job of a user on a
// schedd, which in a GlideinWMS factory spans several clusters.
package backend

import (
	"context"
	"crypto/rand"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"log/slog"
	"maps"
	"net/url"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/PelicanPlatform/classad/classad"
	authzv1 "k8s.io/api/authorization/v1"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/labels"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/informers"
	"k8s.io/client-go/kubernetes"
	listersv1 "k8s.io/client-go/listers/core/v1"
	"k8s.io/client-go/tools/cache"
	"k8s.io/client-go/util/workqueue"

	"github.com/bbockelm/golang-gahp/blah"

	"github.com/bbockelm/k8s-gahp/internal/jobspec"
	"github.com/bbockelm/k8s-gahp/internal/podspec"
	"github.com/bbockelm/k8s-gahp/internal/proto"
)

// IDPrefix starts every job id, as with the blahp's kubernetes scripts.
const IDPrefix = "kubernetes/"

// ClusterRef names a cluster: a kubeconfig file and a context in it. The
// zero value is the GAHP's own cluster.
type ClusterRef struct {
	Kubeconfig string
	Context    string
}

func (r ClusterRef) isDefault() bool { return r == ClusterRef{} }

func (r ClusterRef) encode() string {
	v := url.Values{}
	if r.Kubeconfig != "" {
		v.Set("kubeconfig", r.Kubeconfig)
	}
	if r.Context != "" {
		v.Set("context", r.Context)
	}
	return v.Encode()
}

// Connection is a client for one cluster.
type Connection struct {
	Client kubernetes.Interface
	Exec   Execer
	// Namespace is the cluster's default namespace for jobs that name none.
	Namespace string
}

// Config configures a Backend.
type Config struct {
	Pod podspec.Config
	// DefaultNamespace runs jobs that name none on the GAHP's own cluster.
	DefaultNamespace string
	// AllowedNamespaces, when not empty, are the only namespaces jobs may
	// choose.
	AllowedNamespaces []string
	// Connect returns a client for a cluster a job names (K8sKubeconfig,
	// K8sContext); nil refuses such jobs.
	Connect func(ClusterRef) (*Connection, error)
	// StateDir records delivered jobs, so a status query after the pod is
	// deleted still answers, and holds the key that signs pods. Without it
	// pods are kept, and the key lasts only as long as the Backend: a
	// restarted GAHP cannot finish the jobs.
	StateDir string
	// Cleanup deletes a pod once its outputs are delivered.
	Cleanup bool
	// MaxTransfers bounds concurrent stage-ins and stage-outs.
	MaxTransfers int
	// FileMode is the mode of delivered files (0666 &^ umask).
	FileMode fs.FileMode
	// Resync re-examines every pod this often, retrying stalled work.
	Resync time.Duration
	// StallTimeout abandons (and retries) a transfer that has moved no data
	// for this long.
	StallTimeout time.Duration
	Logger       *slog.Logger
}

// cluster is one API server and identity, with its watches.
type cluster struct {
	ref        ClusterRef
	key        string // ref.encode(); "" for the GAHP's own
	cs         kubernetes.Interface
	exec       Execer
	defaultNS  string
	namespaces map[string]*nsWatch
	execOK     map[string]error
}

// Backend implements blah.Backend.
type Backend struct {
	cfg Config
	log *slog.Logger
	// def is the GAHP's own cluster; nil when its configuration failed
	// (defErr), in which case only jobs naming a cluster can run.
	def    *cluster
	defErr error
	// key signs and verifies what the GAHP records on its pods; keyErr is
	// why there is none (an unsafe state directory), which fails every
	// submit and leaves every pod alone.
	key    []byte
	keyErr error

	ctx    context.Context
	cancel context.CancelFunc
	queue  workqueue.TypedRateLimitingInterface[string]
	slots  chan struct{}
	wg     sync.WaitGroup

	mu       sync.Mutex
	clusters map[string]*cluster
	failures map[string]error
	// cancelled are jobs this GAHP deleted; their status is Removed
	// whatever a lagging cache still shows.
	cancelled map[string]bool
}

type nsWatch struct {
	factory informers.SharedInformerFactory
	lister  listersv1.PodLister
	synced  cache.InformerSynced
}

// New starts a backend on the GAHP's own cluster cs. initErr, when set,
// is why there is none: jobs that do not name a cluster fail with it.
func New(cs kubernetes.Interface, ex Execer, cfg Config, initErr error) *Backend {
	if cfg.MaxTransfers <= 0 {
		cfg.MaxTransfers = 8
	}
	if cfg.Resync <= 0 {
		cfg.Resync = 5 * time.Minute
	}
	if cfg.FileMode == 0 {
		cfg.FileMode = 0o644
	}
	if cfg.DefaultNamespace == "" {
		cfg.DefaultNamespace = "default"
	}
	if cfg.StallTimeout <= 0 {
		cfg.StallTimeout = 10 * time.Minute
	}
	log := cfg.Logger
	if log == nil {
		log = slog.New(slog.NewTextHandler(io.Discard, nil))
	}
	ctx, cancel := context.WithCancel(context.Background())
	b := &Backend{
		cfg:       cfg,
		log:       log,
		defErr:    initErr,
		ctx:       ctx,
		cancel:    cancel,
		queue:     workqueue.NewTypedRateLimitingQueue(workqueue.NewTypedItemExponentialFailureRateLimiter[string](time.Second, 2*time.Minute)),
		slots:     make(chan struct{}, cfg.MaxTransfers),
		clusters:  map[string]*cluster{},
		failures:  map[string]error{},
		cancelled: map[string]bool{},
	}
	if cfg.StateDir != "" {
		b.key, b.keyErr = loadKey(cfg.StateDir)
		if b.keyErr != nil {
			log.Error("no signing key; no job can run", "err", b.keyErr)
		}
	} else {
		b.key = make([]byte, keySize)
		_, b.keyErr = rand.Read(b.key)
	}
	if initErr == nil && cs != nil {
		b.def = &cluster{cs: cs, exec: ex, defaultNS: cfg.DefaultNamespace, namespaces: map[string]*nsWatch{}, execOK: map[string]error{}}
		b.clusters[""] = b.def
	}
	for range cfg.MaxTransfers * 2 {
		b.wg.Add(1)
		go func() {
			defer b.wg.Done()
			for b.processNext() {
			}
		}()
	}
	return b
}

// Close stops the controller and waits for transfers in progress.
func (b *Backend) Close() {
	b.cancel()
	b.queue.ShutDown()
	b.wg.Wait()
	b.mu.Lock()
	defer b.mu.Unlock()
	for _, c := range b.clusters {
		for _, w := range c.namespaces {
			w.factory.Shutdown()
		}
	}
}

// clusterFor returns the cluster ref names, connecting on first use.
func (b *Backend) clusterFor(ref ClusterRef) (*cluster, error) {
	if ref.isDefault() {
		if b.def == nil {
			return nil, b.defErr
		}
		return b.def, nil
	}
	if ref.Kubeconfig != "" && !filepath.IsAbs(ref.Kubeconfig) {
		return nil, fmt.Errorf("K8sKubeconfig must be an absolute path, got %q", ref.Kubeconfig)
	}
	k := ref.encode()
	b.mu.Lock()
	c := b.clusters[k]
	b.mu.Unlock()
	if c != nil {
		return c, nil
	}
	if b.cfg.Connect == nil {
		return nil, errors.New("this access point does not let jobs choose a cluster (K8sKubeconfig, K8sContext)")
	}
	conn, err := b.cfg.Connect(ref)
	if err != nil {
		return nil, fmt.Errorf("connecting to the job's cluster (%s): %w", k, err)
	}
	ns := conn.Namespace
	if ns == "" {
		ns = "default"
	}
	b.mu.Lock()
	defer b.mu.Unlock()
	if c := b.clusters[k]; c != nil {
		return c, nil
	}
	c = &cluster{ref: ref, key: k, cs: conn.Client, exec: conn.Exec, defaultNS: ns, namespaces: map[string]*nsWatch{}, execOK: map[string]error{}}
	b.clusters[k] = c
	return c, nil
}

// ---- ids and keys ----

// JobID formats a job id on the GAHP's own cluster.
func JobID(ns, name string) string { return IDPrefix + ns + "/" + name }

func jobIDOn(c *cluster, ns, name string) string {
	if c.key == "" {
		return JobID(ns, name)
	}
	return JobID(ns, name) + "?" + c.key
}

// ParseJobID splits a job id. A legacy id (kubernetes/<pod>, from the
// blahp's scripts) has an empty namespace.
func ParseJobID(id string) (ns, name string, err error) {
	ns, name, _, err = parseJobID(id)
	return ns, name, err
}

func parseJobID(id string) (ns, name string, ref ClusterRef, err error) {
	bad := blah.Errorf(2, "Malformed job id %s", id)
	rest, ok := strings.CutPrefix(id, IDPrefix)
	if !ok || rest == "" {
		return "", "", ref, bad
	}
	rest, query, _ := strings.Cut(rest, "?")
	if query != "" {
		v, err := url.ParseQuery(query)
		if err != nil {
			return "", "", ref, bad
		}
		ref = ClusterRef{Kubeconfig: v.Get("kubeconfig"), Context: v.Get("context")}
		if ref.Kubeconfig != "" && !filepath.IsAbs(ref.Kubeconfig) {
			return "", "", ref, bad
		}
	}
	if ns, name, ok = strings.Cut(rest, "/"); !ok {
		if !ref.isDefault() || rest == "" {
			return "", "", ref, bad
		}
		return "", rest, ref, nil
	}
	if ns == "" || name == "" || strings.Contains(name, "/") {
		return "", "", ref, bad
	}
	return ns, name, ref, nil
}

func key(ns, name string) string { return ns + "/" + name }

// qkey is a pod's work-queue key: cluster, then namespace/name.
func qkey(c *cluster, ns, name string) string { return c.key + "|" + key(ns, name) }

// ---- blah.Backend ----

func (b *Backend) userLabel() string { return podspec.LabelValue(b.cfg.Pod.User) }

func (b *Backend) namespaceFor(c *cluster, spec *jobspec.Spec) (string, error) {
	ns := spec.Namespace
	if ns == "" {
		ns = c.defaultNS
	}
	if len(b.cfg.AllowedNamespaces) > 0 && !slices.Contains(b.cfg.AllowedNamespaces, ns) {
		return "", fmt.Errorf("namespace %s is not allowed on this access point (K8S_GAHP_ALLOWED_NAMESPACES: %s)", ns, strings.Join(b.cfg.AllowedNamespaces, ", "))
	}
	return ns, nil
}

// Submit creates the job's pod.
func (b *Backend) Submit(ctx context.Context, ad *classad.ClassAd) (string, error) {
	if b.keyErr != nil {
		return "", b.keyErr
	}
	spec, err := jobspec.Parse(ad)
	if err != nil {
		return "", err
	}
	c, err := b.clusterFor(ClusterRef{Kubeconfig: spec.Kubeconfig, Context: spec.Context})
	if err != nil {
		return "", err
	}
	ns, err := b.namespaceFor(c, spec)
	if err != nil {
		return "", err
	}
	for _, in := range spec.Inputs {
		if _, err := os.Stat(in.Local); err != nil {
			return "", fmt.Errorf("input file %s: %w", in.Local, unwrapPath(err))
		}
	}
	if err := b.canExec(ctx, c, ns); err != nil {
		return "", err
	}
	b.watch(c, ns)

	// The gridmanager repeats a submit whose reply it lost (the GAHP
	// restarted mid-command). A live, signed pod for the same key is that
	// earlier submit; after a hold and release the gridmanager has
	// cancelled the old pod first, so a live one is never stale. The label
	// holds the key's hash; the annotation holds the key, compared in full
	// and covered by the MAC.
	if jobKey, keyHash, ok := blah.SubmitKey(ad); ok {
		sel := labels.SelectorFromSet(labels.Set{
			podspec.LabelManagedBy: podspec.ManagedBy,
			podspec.LabelUser:      b.userLabel(),
			podspec.LabelJobDir:    keyHash,
		})
		pods, err := c.cs.CoreV1().Pods(ns).List(ctx, metav1.ListOptions{LabelSelector: sel.String()})
		if err != nil {
			return "", fmt.Errorf("listing pods in %s: %w", ns, err)
		}
		for i := range pods.Items {
			p := &pods.Items[i]
			if p.DeletionTimestamp != nil || p.Annotations[podspec.AnnotJobDir] != jobKey {
				continue
			}
			switch err := b.verify(p); {
			case err == nil:
				b.log.Info("submit repeated; returning the existing pod", "pod", key(ns, p.Name))
				return jobIDOn(c, ns, p.Name), nil
			case errors.Is(err, errUnsigned):
				// Created, then the GAHP died before signing it: it never
				// got its inputs. Replace it.
				b.deletePod(ctx, c, p)
			default:
				b.log.Warn("ignoring a pod that fails verification", "pod", key(ns, p.Name))
			}
		}
	}
	pod, err := podspec.Build(spec, ns, &b.cfg.Pod)
	if err != nil {
		return "", err
	}
	created, err := c.cs.CoreV1().Pods(ns).Create(ctx, pod, metav1.CreateOptions{})
	if err != nil {
		return "", fmt.Errorf("creating the pod in %s: %w", ns, err)
	}
	// The MAC covers the UID, which exists only once the pod does. Until
	// it is signed the controller leaves the pod alone.
	if err := b.annotate(ctx, c, created, map[string]string{podspec.AnnotMAC: podMAC(b.key, created)}); err != nil {
		b.deletePod(context.WithoutCancel(ctx), c, created)
		return "", err
	}
	b.log.Info("pod created", "pod", key(ns, created.Name), "cluster", c.key, "image", jobContainerImage(created))
	b.queue.Add(qkey(c, ns, created.Name))
	return jobIDOn(c, ns, created.Name), nil
}

// deletePod deletes p, and not a pod since created under its name.
func (b *Backend) deletePod(ctx context.Context, c *cluster, p *corev1.Pod) {
	uid := p.UID
	err := c.cs.CoreV1().Pods(p.Namespace).Delete(ctx, p.Name, metav1.DeleteOptions{Preconditions: &metav1.Preconditions{UID: &uid}})
	if err != nil && !apierrors.IsNotFound(err) && !apierrors.IsConflict(err) {
		b.log.Warn("could not delete a pod", "pod", key(p.Namespace, p.Name), "err", err)
	}
}

func unwrapPath(err error) error {
	var pe *fs.PathError
	if errors.As(err, &pe) {
		return pe.Err
	}
	return err
}

func jobContainerImage(p *corev1.Pod) string {
	for _, c := range p.Spec.Containers {
		if c.Name == proto.JobContainer {
			return c.Image
		}
	}
	return ""
}

// canExec checks, once per cluster and namespace, that this identity may
// create pods and exec into them: without exec the job would start and
// never get its inputs, so refuse at submit with a reason the user can act
// on.
func (b *Backend) canExec(ctx context.Context, c *cluster, ns string) error {
	b.mu.Lock()
	err, ok := c.execOK[ns]
	b.mu.Unlock()
	if ok {
		return err
	}
	var missing []string
	for _, ra := range []authzv1.ResourceAttributes{
		{Namespace: ns, Verb: "create", Resource: "pods"},
		{Namespace: ns, Verb: "get", Resource: "pods"},
		{Namespace: ns, Verb: "list", Resource: "pods"},
		{Namespace: ns, Verb: "watch", Resource: "pods"},
		{Namespace: ns, Verb: "patch", Resource: "pods"},
		{Namespace: ns, Verb: "delete", Resource: "pods"},
		// Exec over WebSockets is a GET; the SPDY fallback is a POST.
		{Namespace: ns, Verb: "get", Resource: "pods", Subresource: "exec"},
		{Namespace: ns, Verb: "create", Resource: "pods", Subresource: "exec"},
	} {
		r, err := c.cs.AuthorizationV1().SelfSubjectAccessReviews().Create(ctx, &authzv1.SelfSubjectAccessReview{
			Spec: authzv1.SelfSubjectAccessReviewSpec{ResourceAttributes: &ra},
		}, metav1.CreateOptions{})
		if err != nil {
			return fmt.Errorf("checking permissions in %s: %w", ns, err) // not cached: may be transient
		}
		if !r.Status.Allowed {
			what := ra.Verb + " " + ra.Resource
			if ra.Subresource != "" {
				what += "/" + ra.Subresource
			}
			missing = append(missing, what)
		}
	}
	if len(missing) > 0 {
		err = fmt.Errorf("the Kubernetes identity this access point uses may not %s in namespace %s", strings.Join(missing, ", "), ns)
	}
	b.mu.Lock()
	c.execOK[ns] = err
	b.mu.Unlock()
	return err
}

// Status reports the job's status.
func (b *Backend) Status(ctx context.Context, id string) (*classad.ClassAd, error) {
	ns, name, ref, err := parseJobID(id)
	if err != nil {
		return nil, err
	}
	c, err := b.clusterFor(ref)
	if err != nil {
		// No client for the cluster: a delivered job still has its record.
		if ad := b.loadState(ref, ns, name); ad != nil {
			return ad, nil
		}
		return nil, err
	}
	legacy := ns == ""
	if legacy {
		ns = c.defaultNS
	}
	if ad := b.loadState(ref, ns, name); ad != nil {
		return ad, nil
	}
	k := qkey(c, ns, name)
	b.mu.Lock()
	cancelled := b.cancelled[k]
	b.mu.Unlock()
	if cancelled {
		return stateAd(id, blah.StatusRemoved), nil
	}
	if !legacy {
		b.watch(c, ns)
	}
	pod, err := b.getPod(ctx, c, ns, name)
	if apierrors.IsNotFound(err) {
		if legacy {
			return heldAd(id, "Pod "+name+" no longer exists, and was not submitted by this GAHP"), nil
		}
		return heldAd(id, "Pod "+key(ns, name)+" no longer exists"), nil
	}
	if err != nil {
		return nil, err
	}
	if pod.Labels[podspec.LabelManagedBy] != podspec.ManagedBy {
		return legacyStatus(id, pod), nil
	}
	if pod.Labels[podspec.LabelUser] != b.userLabel() {
		return nil, blah.Errorf(1, "Job %s belongs to another user", id)
	}
	if err := b.verify(pod); err != nil {
		if b.keyErr != nil {
			return nil, err
		}
		// The cache may not yet have the signature submit added just after
		// creating the pod; the API server has the last word.
		fresh, gerr := c.cs.CoreV1().Pods(ns).Get(ctx, name, metav1.GetOptions{})
		if gerr != nil {
			return nil, gerr
		}
		if err = b.verify(fresh); err != nil {
			return heldAd(id, unverifiedReason(ns, name, err)), nil
		}
		pod = fresh
	}
	b.queue.Add(k) // resume driving it after a GAHP restart
	b.mu.Lock()
	terr := b.failures[k]
	b.mu.Unlock()
	return podStatus(id, pod, terr)
}

// Cancel deletes the job's pod: only a pod this GAHP made for this user,
// in a namespace jobs may use.
func (b *Backend) Cancel(ctx context.Context, id string) error {
	ns, name, ref, err := parseJobID(id)
	if err != nil {
		return err
	}
	c, err := b.clusterFor(ref)
	if err != nil {
		return err
	}
	if ns == "" {
		ns = c.defaultNS
	}
	if len(b.cfg.AllowedNamespaces) > 0 && !slices.Contains(b.cfg.AllowedNamespaces, ns) {
		return blah.Errorf(1, "namespace %s is not allowed on this access point", ns)
	}
	pod, err := c.cs.CoreV1().Pods(ns).Get(ctx, name, metav1.GetOptions{})
	switch {
	case apierrors.IsNotFound(err):
	case err != nil:
		return err
	case pod.Labels[podspec.LabelManagedBy] != podspec.ManagedBy || pod.Labels[podspec.LabelUser] != b.userLabel():
		return blah.Errorf(1, "Pod %s was not made by k8s_gahp for this user; not deleting it", key(ns, name))
	default:
		// A pod from k8s_gahp v0.1.0 has no signature; its labels say it
		// is this user's, and deleting it is how its held job leaves.
		if err := b.verify(pod); err != nil && !errors.Is(err, errUnsigned) {
			return blah.Errorf(1, "Pod %s fails verification; not deleting it", key(ns, name))
		}
		uid := pod.UID
		err = c.cs.CoreV1().Pods(ns).Delete(ctx, name, metav1.DeleteOptions{Preconditions: &metav1.Preconditions{UID: &uid}})
		if err != nil && !apierrors.IsNotFound(err) {
			return err
		}
	}
	b.removeState(ref, ns, name)
	k := qkey(c, ns, name)
	b.mu.Lock()
	delete(b.failures, k)
	b.cancelled[k] = true
	b.mu.Unlock()
	b.log.Info("pod deleted", "pod", key(ns, name), "cluster", c.key)
	return nil
}

// Ping checks that the GAHP's own API server answers. Configuration and
// permission problems pass here and fail the submit instead, so the job is
// held with the reason; a failed ping would leave jobs idle with none.
func (b *Backend) Ping(ctx context.Context, lrms string) error {
	if b.def == nil {
		return nil
	}
	_, err := b.def.cs.Discovery().ServerVersion()
	if err != nil && !apierrors.IsUnauthorized(err) && !apierrors.IsForbidden(err) {
		return fmt.Errorf("the Kubernetes API server is unreachable: %w", err)
	}
	return nil
}

// ---- pods and watches ----

// watch starts (once) an informer on this user's pods in ns on c.
func (b *Backend) watch(c *cluster, ns string) {
	b.mu.Lock()
	defer b.mu.Unlock()
	if _, ok := c.namespaces[ns]; ok || b.ctx.Err() != nil {
		return
	}
	sel := labels.SelectorFromSet(labels.Set{podspec.LabelManagedBy: podspec.ManagedBy, podspec.LabelUser: b.userLabel()}).String()
	f := informers.NewSharedInformerFactoryWithOptions(c.cs, b.cfg.Resync,
		informers.WithNamespace(ns),
		informers.WithTweakListOptions(func(o *metav1.ListOptions) { o.LabelSelector = sel }))
	inf := f.Core().V1().Pods()
	enqueue := func(obj any) {
		if k, err := cache.MetaNamespaceKeyFunc(obj); err == nil {
			b.queue.Add(c.key + "|" + k)
		}
	}
	_, _ = inf.Informer().AddEventHandler(cache.ResourceEventHandlerFuncs{
		AddFunc:    enqueue,
		UpdateFunc: func(_, obj any) { enqueue(obj) },
	})
	c.namespaces[ns] = &nsWatch{factory: f, lister: inf.Lister(), synced: inf.Informer().HasSynced}
	f.Start(b.ctx.Done())
}

// getPod reads from the namespace's cache once synced, else the API.
func (b *Backend) getPod(ctx context.Context, c *cluster, ns, name string) (*corev1.Pod, error) {
	b.mu.Lock()
	w := c.namespaces[ns]
	b.mu.Unlock()
	if w != nil && w.synced() {
		p, err := w.lister.Pods(ns).Get(name)
		if err == nil || !apierrors.IsNotFound(err) {
			return p, err
		}
		// Not in the cache: a pod from another user, or a legacy one
		// outside the label selector. Ask the API.
	}
	return c.cs.CoreV1().Pods(ns).Get(ctx, name, metav1.GetOptions{})
}

// ---- the controller ----

func (b *Backend) processNext() bool {
	k, quit := b.queue.Get()
	if quit {
		return false
	}
	defer b.queue.Done(k)
	err := b.sync(k)
	b.mu.Lock()
	if err != nil {
		b.failures[k] = err
	} else {
		delete(b.failures, k)
	}
	b.mu.Unlock()
	if err != nil {
		if b.ctx.Err() == nil {
			b.log.Warn("transfer failed; will retry", "pod", k, "err", err)
		}
		b.queue.AddRateLimited(k)
		return true
	}
	b.queue.Forget(k)
	return true
}

func (b *Backend) sync(k string) error {
	ck, rest, _ := strings.Cut(k, "|")
	ns, name, _ := strings.Cut(rest, "/")
	b.mu.Lock()
	c := b.clusters[ck]
	b.mu.Unlock()
	if c == nil {
		return nil
	}
	pod, err := b.getPod(b.ctx, c, ns, name)
	if apierrors.IsNotFound(err) {
		return nil
	}
	if err != nil {
		return err
	}
	if pod.Labels[podspec.LabelManagedBy] != podspec.ManagedBy || pod.Labels[podspec.LabelUser] != b.userLabel() || pod.DeletionTimestamp != nil {
		return nil
	}
	if err := b.verify(pod); err != nil {
		// Not this GAHP's (another access point's, or planted), not yet
		// signed, or tampered with: never act on it.
		b.log.Debug("ignoring pod", "pod", key(ns, name), "err", err)
		return nil
	}
	if pod.Annotations[podspec.AnnotResult] != "" {
		return b.finish(c, pod)
	}
	if pod.Status.Phase != corev1.PodRunning {
		return nil
	}
	stager := containerStatus(pod.Status.ContainerStatuses, proto.StagerContainer)
	if stager == nil || stager.State.Running == nil {
		return nil
	}
	job := containerStatus(pod.Status.ContainerStatuses, proto.JobContainer)
	if job != nil && job.State.Terminated != nil {
		return b.collect(c, pod, job.State.Terminated)
	}
	if pod.Annotations[podspec.AnnotStaged] != "true" {
		return b.stageIn(c, pod)
	}
	return nil
}

func (b *Backend) acquire() error {
	select {
	case b.slots <- struct{}{}:
		return nil
	case <-b.ctx.Done():
		return b.ctx.Err()
	}
}

func (b *Backend) release() { <-b.slots }

func (b *Backend) stageIn(c *cluster, pod *corev1.Pod) error {
	tr, err := b.verifiedTransfer(pod)
	if err != nil {
		return err
	}
	if err := b.acquire(); err != nil {
		return err
	}
	defer b.release()
	start := time.Now()
	ctx, progress, stop := watchStall(b.ctx, b.cfg.StallTimeout)
	defer stop()
	pr, pw := io.Pipe()
	go func() { pw.CloseWithError(writeInputs(pw, tr.Inputs)) }()
	var out strings.Builder
	err = c.exec.Exec(ctx, pod.Namespace, pod.Name, proto.StagerContainer, []string{proto.StagerRunner, "untar"}, progressReader{pr, progress}, &out)
	pr.CloseWithError(errors.New("exec ended"))
	if err != nil {
		return fmt.Errorf("staging inputs into %s: %w", key(pod.Namespace, pod.Name), stallCause(ctx, err))
	}
	if err := b.annotate(b.ctx, c, pod, map[string]string{podspec.AnnotStaged: "true"}); err != nil {
		return err
	}
	b.log.Info("inputs staged", "pod", key(pod.Namespace, pod.Name), "files", len(tr.Inputs), "seconds", time.Since(start).Seconds())
	return nil
}

func (b *Backend) collect(c *cluster, pod *corev1.Pod, term *corev1.ContainerStateTerminated) error {
	tr, err := b.verifiedTransfer(pod)
	if err != nil {
		return err
	}
	args := []string{proto.StagerRunner, "tar"}
	if tr.AllOutputs {
		// --all covers new top-level files; stdout and stderr are among them.
		args = append(args, "--all")
	} else {
		args = append(args, "--")
		for _, o := range tr.Outputs {
			args = append(args, o.Remote)
		}
	}
	if err := b.acquire(); err != nil {
		return err
	}
	defer b.release()
	start := time.Now()
	ctx, progress, stop := watchStall(b.ctx, b.cfg.StallTimeout)
	defer stop()
	pr, pw := io.Pipe()
	type rd struct {
		res     *Result
		gotExit bool
		err     error
	}
	done := make(chan rd, 1)
	go func() {
		res, gotExit, err := readOutputs(pr, &tr, b.cfg.FileMode)
		_, _ = io.Copy(io.Discard, pr) // let the exec finish on a read error
		done <- rd{res, gotExit, err}
	}()
	err = c.exec.Exec(ctx, pod.Namespace, pod.Name, proto.StagerContainer, args, nil, progressWriter{pw, progress})
	pw.CloseWithError(err)
	r := <-done
	if err != nil {
		return fmt.Errorf("collecting outputs from %s: %w", key(pod.Namespace, pod.Name), stallCause(ctx, err))
	}
	if r.err != nil {
		return fmt.Errorf("collecting outputs from %s: %w", key(pod.Namespace, pod.Name), r.err)
	}
	if !r.gotExit {
		r.res.Exit = exitFromContainer(term)
	}
	r.res.Node = pod.Spec.NodeName
	b.log.Info("outputs delivered", "pod", key(pod.Namespace, pod.Name), "seconds", time.Since(start).Seconds(), "missing", len(r.res.Missing))
	id := jobIDOn(c, pod.Namespace, pod.Name)
	b.saveState(c.ref, pod.Namespace, pod.Name, resultAd(id, r.res, tr))
	raw, err := jsonString(r.res)
	if err != nil {
		return err
	}
	rmac := resultMAC(b.key, pod, raw)
	if err := b.annotate(b.ctx, c, pod, map[string]string{podspec.AnnotResult: raw, podspec.AnnotResultMAC: rmac}); err != nil {
		return err
	}
	pod = pod.DeepCopy() // pod is the informer's; never write to it
	pod.Annotations[podspec.AnnotResult] = raw
	pod.Annotations[podspec.AnnotResultMAC] = rmac
	return b.finish(c, pod)
}

// finish lets the stager exit and, with cleanup on and the result saved
// locally, deletes the pod.
func (b *Backend) finish(c *cluster, pod *corev1.Pod) error {
	if pod.Status.Phase == corev1.PodRunning {
		ctx, cancel := context.WithTimeout(b.ctx, 2*time.Minute)
		err := c.exec.Exec(ctx, pod.Namespace, pod.Name, proto.StagerContainer, []string{proto.StagerRunner, "finish"}, nil, io.Discard)
		cancel()
		if err != nil && !apierrors.IsNotFound(err) {
			b.log.Warn("could not release the stager; it will time out", "pod", key(pod.Namespace, pod.Name), "err", err)
		}
	}
	if !b.cfg.Cleanup || b.loadState(c.ref, pod.Namespace, pod.Name) == nil {
		return nil
	}
	uid := pod.UID
	err := c.cs.CoreV1().Pods(pod.Namespace).Delete(b.ctx, pod.Name, metav1.DeleteOptions{Preconditions: &metav1.Preconditions{UID: &uid}})
	if err != nil && !apierrors.IsNotFound(err) && !apierrors.IsConflict(err) {
		return err
	}
	return nil
}

// annotate sets annotations on pod, and only on pod: the patch tests its
// UID, so a pod since created under the same name is left alone.
func (b *Backend) annotate(ctx context.Context, c *cluster, pod *corev1.Pod, kv map[string]string) error {
	ops := []map[string]any{{"op": "test", "path": "/metadata/uid", "value": string(pod.UID)}}
	if pod.Annotations == nil {
		ops = append(ops, map[string]any{"op": "add", "path": "/metadata/annotations", "value": map[string]string{}})
	}
	var names []string
	for _, k := range slices.Sorted(maps.Keys(kv)) {
		ops = append(ops, map[string]any{"op": "add", "path": "/metadata/annotations/" + jsonPointerEscape(k), "value": kv[k]})
		names = append(names, strings.TrimPrefix(k, podspec.Prefix))
	}
	patch, err := jsonString(ops)
	if err != nil {
		return err
	}
	_, err = c.cs.CoreV1().Pods(pod.Namespace).Patch(ctx, pod.Name, types.JSONPatchType, []byte(patch), metav1.PatchOptions{})
	if err != nil {
		return fmt.Errorf("recording %s on %s: %w", strings.Join(names, ", "), key(pod.Namespace, pod.Name), err)
	}
	return nil
}

func jsonPointerEscape(s string) string {
	return strings.ReplaceAll(strings.ReplaceAll(s, "~", "~0"), "/", "~1")
}

// ---- local state ----

func (b *Backend) statePath(ref ClusterRef, ns, name string) string {
	if b.cfg.StateDir == "" {
		return ""
	}
	base := ns + "_" + name
	if !ref.isDefault() {
		h := sha256.Sum256([]byte(ref.encode()))
		base = hex.EncodeToString(h[:6]) + "_" + base
	}
	return filepath.Join(b.cfg.StateDir, base+".ad")
}

func (b *Backend) loadState(ref ClusterRef, ns, name string) *classad.ClassAd {
	p := b.statePath(ref, ns, name)
	if p == "" {
		return nil
	}
	data, err := os.ReadFile(p)
	if err != nil {
		return nil
	}
	ad, err := classad.Parse(string(data))
	if err != nil {
		return nil
	}
	return ad
}

func (b *Backend) saveState(ref ClusterRef, ns, name string, ad *classad.ClassAd) {
	p := b.statePath(ref, ns, name)
	if p == "" {
		return
	}
	if err := os.MkdirAll(b.cfg.StateDir, 0o700); err != nil {
		b.log.Warn("state dir", "err", err)
		return
	}
	f, err := os.CreateTemp(b.cfg.StateDir, stateTmpPrefix+"*"+stateTmpSuffix)
	if err != nil {
		b.log.Warn("saving state", "err", err)
		return
	}
	tmp := f.Name()
	_, err = f.WriteString(ad.String())
	if cerr := f.Close(); err == nil {
		err = cerr
	}
	if err == nil {
		err = os.Rename(tmp, p)
	}
	if err != nil {
		os.Remove(tmp)
		b.log.Warn("saving state", "err", err)
	}
}

func (b *Backend) removeState(ref ClusterRef, ns, name string) {
	if p := b.statePath(ref, ns, name); p != "" {
		_ = os.Remove(p)
	}
}

// Names of state records and of their temporary files.
const (
	stateSuffix    = ".ad"
	stateTmpPrefix = ".state-"
	stateTmpSuffix = ".tmp"
)

// isStateFile says whether name is a state record (or a leftover temporary
// file of one): the only files PruneState removes.
func isStateFile(name string) bool {
	return strings.HasSuffix(name, stateSuffix) || strings.HasSuffix(name, stateSuffix+".tmp") ||
		(strings.HasPrefix(name, stateTmpPrefix) && strings.HasSuffix(name, stateTmpSuffix))
}

// PruneState removes state records older than age.
func (b *Backend) PruneState(age time.Duration) {
	if b.cfg.StateDir == "" {
		return
	}
	ents, err := os.ReadDir(b.cfg.StateDir)
	if err != nil {
		return
	}
	cutoff := time.Now().Add(-age)
	for _, e := range ents {
		if !e.Type().IsRegular() || !isStateFile(e.Name()) {
			continue
		}
		if fi, err := e.Info(); err == nil && fi.ModTime().Before(cutoff) {
			_ = os.Remove(filepath.Join(b.cfg.StateDir, e.Name()))
		}
	}
}

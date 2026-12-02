// Package backend runs blahp-protocol jobs as Kubernetes pods.
//
// BLAH_JOB_SUBMIT creates a pod (see podspec) and returns at once. A
// controller watching the pods this GAHP owns drives each one forward
// through the exec API into the pod's stager container: once the stager
// runs it streams the inputs in, and once the job container has ended it
// streams the outputs out into Iwd, records the result on the pod and in
// the state directory, lets the stager exit, and deletes the pod. BLAH_JOB_STATUS only reads: JobStatus 4 means the outputs are in
// place.
//
// Everything needed to finish a job is on its pod, so a restarted GAHP
// finishes jobs an earlier one started.
package backend

import (
	"context"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"log/slog"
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

// Config configures a Backend.
type Config struct {
	Pod podspec.Config
	// DefaultNamespace runs jobs that name none.
	DefaultNamespace string
	// AllowedNamespaces, when not empty, are the only namespaces jobs may
	// choose.
	AllowedNamespaces []string
	// StateDir records delivered jobs, so a status query after the pod is
	// deleted still answers. Without it pods are kept.
	StateDir string
	// Cleanup deletes a pod once its outputs are delivered.
	Cleanup bool
	// MaxTransfers bounds concurrent stage-ins and stage-outs.
	MaxTransfers int
	// FileMode is the mode of delivered files (0666 &^ umask).
	FileMode fs.FileMode
	// Resync re-examines every pod this often, retrying stalled work.
	Resync time.Duration
	Logger *slog.Logger
}

// Backend implements blah.Backend.
type Backend struct {
	cfg  Config
	cs   kubernetes.Interface
	exec Execer
	log  *slog.Logger
	// initErr is a configuration error found at startup (an unreadable
	// kubeconfig): submits fail with it, so jobs are held with the reason
	// rather than sitting idle.
	initErr error

	ctx    context.Context
	cancel context.CancelFunc
	queue  workqueue.TypedRateLimitingInterface[string]
	slots  chan struct{}
	wg     sync.WaitGroup

	mu         sync.Mutex
	namespaces map[string]*nsWatch
	failures   map[string]error
	execOK     map[string]error
	// cancelled are jobs this GAHP deleted; their status is Removed
	// whatever a lagging cache still shows.
	cancelled map[string]bool
}

type nsWatch struct {
	factory informers.SharedInformerFactory
	lister  listersv1.PodLister
	synced  cache.InformerSynced
}

// New starts a backend. initErr, when set, is reported by every submit.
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
	log := cfg.Logger
	if log == nil {
		log = slog.New(slog.NewTextHandler(io.Discard, nil))
	}
	ctx, cancel := context.WithCancel(context.Background())
	b := &Backend{
		cfg:        cfg,
		cs:         cs,
		exec:       ex,
		log:        log,
		initErr:    initErr,
		ctx:        ctx,
		cancel:     cancel,
		queue:      workqueue.NewTypedRateLimitingQueue(workqueue.NewTypedItemExponentialFailureRateLimiter[string](time.Second, 2*time.Minute)),
		slots:      make(chan struct{}, cfg.MaxTransfers),
		namespaces: map[string]*nsWatch{},
		failures:   map[string]error{},
		execOK:     map[string]error{},
		cancelled:  map[string]bool{},
	}
	if initErr == nil {
		for range cfg.MaxTransfers * 2 {
			b.wg.Add(1)
			go func() {
				defer b.wg.Done()
				for b.processNext() {
				}
			}()
		}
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
	for _, w := range b.namespaces {
		w.factory.Shutdown()
	}
}

// ---- ids ----

// JobID formats a job id.
func JobID(ns, name string) string { return IDPrefix + ns + "/" + name }

// ParseJobID splits a job id. A legacy id (kubernetes/<pod>, from the
// blahp's scripts) has an empty namespace.
func ParseJobID(id string) (ns, name string, err error) {
	rest, ok := strings.CutPrefix(id, IDPrefix)
	if !ok || rest == "" {
		return "", "", blah.Errorf(2, "Malformed job id %s", id)
	}
	if ns, name, ok = strings.Cut(rest, "/"); !ok {
		return "", rest, nil
	}
	if ns == "" || name == "" || strings.Contains(name, "/") {
		return "", "", blah.Errorf(2, "Malformed job id %s", id)
	}
	return ns, name, nil
}

func key(ns, name string) string { return ns + "/" + name }

// ---- blah.Backend ----

func (b *Backend) userLabel() string { return podspec.LabelValue(b.cfg.Pod.User) }

func (b *Backend) namespaceFor(spec *jobspec.Spec) (string, error) {
	ns := spec.Namespace
	if ns == "" {
		ns = b.cfg.DefaultNamespace
	}
	if len(b.cfg.AllowedNamespaces) > 0 && !slices.Contains(b.cfg.AllowedNamespaces, ns) {
		return "", fmt.Errorf("namespace %s is not allowed on this access point (K8S_GAHP_ALLOWED_NAMESPACES: %s)", ns, strings.Join(b.cfg.AllowedNamespaces, ", "))
	}
	return ns, nil
}

// Submit creates the job's pod.
func (b *Backend) Submit(ctx context.Context, ad *classad.ClassAd) (string, error) {
	if b.initErr != nil {
		return "", b.initErr
	}
	spec, err := jobspec.Parse(ad)
	if err != nil {
		return "", err
	}
	ns, err := b.namespaceFor(spec)
	if err != nil {
		return "", err
	}
	for _, in := range spec.Inputs {
		if _, err := os.Stat(in.Local); err != nil {
			return "", fmt.Errorf("input file %s: %w", in.Local, unwrapPath(err))
		}
	}
	if err := b.canExec(ctx, ns); err != nil {
		return "", err
	}
	b.watch(ns)

	// The gridmanager repeats a submit whose reply it lost (the GAHP
	// restarted mid-command). A live pod for the same job directory is
	// that earlier submit; after a hold and release the gridmanager has
	// cancelled the old pod first, so a live one is never stale.
	if spec.JobDirectory != "" {
		sel := labels.SelectorFromSet(labels.Set{
			podspec.LabelManagedBy: podspec.ManagedBy,
			podspec.LabelUser:      b.userLabel(),
			podspec.LabelJobDir:    podspec.JobDirHash(spec.JobDirectory),
		})
		pods, err := b.cs.CoreV1().Pods(ns).List(ctx, metav1.ListOptions{LabelSelector: sel.String()})
		if err != nil {
			return "", fmt.Errorf("listing pods in %s: %w", ns, err)
		}
		for _, p := range pods.Items {
			if p.DeletionTimestamp == nil && p.Annotations[podspec.AnnotJobDir] == spec.JobDirectory {
				b.log.Info("submit repeated; returning the existing pod", "pod", key(ns, p.Name))
				return JobID(ns, p.Name), nil
			}
		}
	}
	pod, err := podspec.Build(spec, ns, &b.cfg.Pod)
	if err != nil {
		return "", err
	}
	created, err := b.cs.CoreV1().Pods(ns).Create(ctx, pod, metav1.CreateOptions{})
	if err != nil {
		return "", fmt.Errorf("creating the pod in %s: %w", ns, err)
	}
	b.log.Info("pod created", "pod", key(ns, created.Name), "image", jobContainerImage(created))
	b.queue.Add(key(ns, created.Name))
	return JobID(ns, created.Name), nil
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

// canExec checks, once per namespace, that this identity may create pods
// and exec into them: without exec the job would start and never get its
// inputs, so refuse at submit with a reason the user can act on.
func (b *Backend) canExec(ctx context.Context, ns string) error {
	b.mu.Lock()
	err, ok := b.execOK[ns]
	b.mu.Unlock()
	if ok {
		return err
	}
	var missing []string
	for _, ra := range []authzv1.ResourceAttributes{
		{Namespace: ns, Verb: "create", Resource: "pods"},
		{Namespace: ns, Verb: "delete", Resource: "pods"},
		{Namespace: ns, Verb: "patch", Resource: "pods"},
		{Namespace: ns, Verb: "watch", Resource: "pods"},
		{Namespace: ns, Verb: "create", Resource: "pods", Subresource: "exec"},
	} {
		r, err := b.cs.AuthorizationV1().SelfSubjectAccessReviews().Create(ctx, &authzv1.SelfSubjectAccessReview{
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
	b.execOK[ns] = err
	b.mu.Unlock()
	return err
}

// Status reports the job's status.
func (b *Backend) Status(ctx context.Context, id string) (*classad.ClassAd, error) {
	ns, name, err := ParseJobID(id)
	if err != nil {
		return nil, err
	}
	legacy := ns == ""
	if legacy {
		ns = b.cfg.DefaultNamespace
	}
	if ad := b.loadState(ns, name); ad != nil {
		return ad, nil
	}
	b.mu.Lock()
	cancelled := b.cancelled[key(ns, name)]
	b.mu.Unlock()
	if cancelled {
		return stateAd(id, blah.StatusRemoved), nil
	}
	if b.initErr != nil {
		return nil, b.initErr
	}
	if !legacy {
		b.watch(ns)
	}
	pod, err := b.getPod(ctx, ns, name)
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
	k := key(ns, name)
	b.queue.Add(k) // resume driving it after a GAHP restart
	b.mu.Lock()
	terr := b.failures[k]
	b.mu.Unlock()
	return podStatus(id, pod, terr)
}

// Cancel deletes the job's pod.
func (b *Backend) Cancel(ctx context.Context, id string) error {
	ns, name, err := ParseJobID(id)
	if err != nil {
		return err
	}
	if ns == "" {
		ns = b.cfg.DefaultNamespace
	}
	if b.initErr != nil {
		return b.initErr
	}
	err = b.cs.CoreV1().Pods(ns).Delete(ctx, name, metav1.DeleteOptions{})
	if err != nil && !apierrors.IsNotFound(err) {
		return err
	}
	b.removeState(ns, name)
	b.mu.Lock()
	delete(b.failures, key(ns, name))
	b.cancelled[key(ns, name)] = true
	b.mu.Unlock()
	b.log.Info("pod deleted", "pod", key(ns, name))
	return nil
}

// Ping checks that the API server answers. Configuration and permission
// problems pass here and fail the submit instead, so the job is held with
// the reason; a failed ping would leave jobs idle with none.
func (b *Backend) Ping(ctx context.Context, lrms string) error {
	if b.initErr != nil {
		return nil
	}
	_, err := b.cs.Discovery().ServerVersion()
	if err != nil && !apierrors.IsUnauthorized(err) && !apierrors.IsForbidden(err) {
		return fmt.Errorf("the Kubernetes API server is unreachable: %w", err)
	}
	return nil
}

// ---- pods and watches ----

// watch starts (once) an informer on this user's pods in ns.
func (b *Backend) watch(ns string) {
	b.mu.Lock()
	defer b.mu.Unlock()
	if _, ok := b.namespaces[ns]; ok || b.ctx.Err() != nil {
		return
	}
	sel := labels.SelectorFromSet(labels.Set{podspec.LabelManagedBy: podspec.ManagedBy, podspec.LabelUser: b.userLabel()}).String()
	f := informers.NewSharedInformerFactoryWithOptions(b.cs, b.cfg.Resync,
		informers.WithNamespace(ns),
		informers.WithTweakListOptions(func(o *metav1.ListOptions) { o.LabelSelector = sel }))
	inf := f.Core().V1().Pods()
	enqueue := func(obj any) {
		if k, err := cache.MetaNamespaceKeyFunc(obj); err == nil {
			b.queue.Add(k)
		}
	}
	_, _ = inf.Informer().AddEventHandler(cache.ResourceEventHandlerFuncs{
		AddFunc:    enqueue,
		UpdateFunc: func(_, obj any) { enqueue(obj) },
	})
	w := &nsWatch{factory: f, lister: inf.Lister(), synced: inf.Informer().HasSynced}
	b.namespaces[ns] = w
	f.Start(b.ctx.Done())
}

// getPod reads from the namespace's cache once synced, else the API.
func (b *Backend) getPod(ctx context.Context, ns, name string) (*corev1.Pod, error) {
	b.mu.Lock()
	w := b.namespaces[ns]
	b.mu.Unlock()
	if w != nil && w.synced() {
		p, err := w.lister.Pods(ns).Get(name)
		if err == nil || !apierrors.IsNotFound(err) {
			return p, err
		}
		// Not in the cache: a pod from another user, or a legacy one
		// outside the label selector. Ask the API.
	}
	return b.cs.CoreV1().Pods(ns).Get(ctx, name, metav1.GetOptions{})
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
	ns, name, _ := strings.Cut(k, "/")
	pod, err := b.getPod(b.ctx, ns, name)
	if apierrors.IsNotFound(err) {
		return nil
	}
	if err != nil {
		return err
	}
	if pod.Labels[podspec.LabelManagedBy] != podspec.ManagedBy || pod.Labels[podspec.LabelUser] != b.userLabel() || pod.DeletionTimestamp != nil {
		return nil
	}
	if pod.Annotations[podspec.AnnotResult] != "" {
		return b.finish(pod)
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
		return b.collect(pod, job.State.Terminated)
	}
	if pod.Annotations[podspec.AnnotStaged] != "true" {
		return b.stageIn(pod)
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

func (b *Backend) stageIn(pod *corev1.Pod) error {
	tr := transferOf(pod)
	if err := b.acquire(); err != nil {
		return err
	}
	defer b.release()
	start := time.Now()
	pr, pw := io.Pipe()
	go func() { pw.CloseWithError(writeInputs(pw, tr.Inputs)) }()
	var out strings.Builder
	err := b.exec.Exec(b.ctx, pod.Namespace, pod.Name, proto.StagerContainer, []string{proto.StagerRunner, "untar"}, pr, &out)
	pr.CloseWithError(errors.New("exec ended"))
	if err != nil {
		return fmt.Errorf("staging inputs into %s: %w", key(pod.Namespace, pod.Name), err)
	}
	if err := b.annotate(pod, podspec.AnnotStaged, "true"); err != nil {
		return err
	}
	b.log.Info("inputs staged", "pod", key(pod.Namespace, pod.Name), "files", len(tr.Inputs), "seconds", time.Since(start).Seconds())
	return nil
}

func (b *Backend) collect(pod *corev1.Pod, term *corev1.ContainerStateTerminated) error {
	tr := transferOf(pod)
	args := []string{proto.StagerRunner, "tar"}
	if tr.AllOutputs {
		args = append(args, "--all")
	}
	args = append(args, "--")
	for _, o := range tr.Outputs {
		args = append(args, o.Remote)
	}
	if tr.AllOutputs {
		// --all already covers new top-level files; stdout and stderr are
		// among them, so the explicit list is not needed.
		args = args[:3]
	}
	if err := b.acquire(); err != nil {
		return err
	}
	defer b.release()
	start := time.Now()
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
	err := b.exec.Exec(b.ctx, pod.Namespace, pod.Name, proto.StagerContainer, args, nil, pw)
	pw.CloseWithError(err)
	r := <-done
	if err != nil {
		return fmt.Errorf("collecting outputs from %s: %w", key(pod.Namespace, pod.Name), err)
	}
	if r.err != nil {
		return fmt.Errorf("collecting outputs from %s: %w", key(pod.Namespace, pod.Name), r.err)
	}
	if !r.gotExit {
		r.res.Exit = exitFromContainer(term)
	}
	r.res.Node = pod.Spec.NodeName
	b.log.Info("outputs delivered", "pod", key(pod.Namespace, pod.Name), "seconds", time.Since(start).Seconds(), "missing", len(r.res.Missing))
	id := JobID(pod.Namespace, pod.Name)
	b.saveState(pod.Namespace, pod.Name, resultAd(id, r.res, tr))
	raw, err := jsonString(r.res)
	if err != nil {
		return err
	}
	if err := b.annotate(pod, podspec.AnnotResult, raw); err != nil {
		return err
	}
	pod.Annotations[podspec.AnnotResult] = raw
	return b.finish(pod)
}

// finish lets the stager exit and, with cleanup on and the result saved
// locally, deletes the pod.
func (b *Backend) finish(pod *corev1.Pod) error {
	if pod.Status.Phase == corev1.PodRunning {
		err := b.exec.Exec(b.ctx, pod.Namespace, pod.Name, proto.StagerContainer, []string{proto.StagerRunner, "finish"}, nil, io.Discard)
		if err != nil && !apierrors.IsNotFound(err) {
			b.log.Warn("could not release the stager; it will time out", "pod", key(pod.Namespace, pod.Name), "err", err)
		}
	}
	if !b.cfg.Cleanup || b.loadState(pod.Namespace, pod.Name) == nil {
		return nil
	}
	uid := pod.UID
	err := b.cs.CoreV1().Pods(pod.Namespace).Delete(b.ctx, pod.Name, metav1.DeleteOptions{Preconditions: &metav1.Preconditions{UID: &uid}})
	if err != nil && !apierrors.IsNotFound(err) && !apierrors.IsConflict(err) {
		return err
	}
	return nil
}

func (b *Backend) annotate(pod *corev1.Pod, k, v string) error {
	patch, err := jsonString(map[string]any{"metadata": map[string]any{"annotations": map[string]string{k: v}}})
	if err != nil {
		return err
	}
	_, err = b.cs.CoreV1().Pods(pod.Namespace).Patch(b.ctx, pod.Name, types.StrategicMergePatchType, []byte(patch), metav1.PatchOptions{})
	if err != nil {
		return fmt.Errorf("recording %s on %s: %w", strings.TrimPrefix(k, podspec.Prefix), key(pod.Namespace, pod.Name), err)
	}
	return nil
}

// ---- local state ----

func (b *Backend) statePath(ns, name string) string {
	if b.cfg.StateDir == "" {
		return ""
	}
	return filepath.Join(b.cfg.StateDir, ns+"_"+name+".ad")
}

func (b *Backend) loadState(ns, name string) *classad.ClassAd {
	p := b.statePath(ns, name)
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

func (b *Backend) saveState(ns, name string, ad *classad.ClassAd) {
	p := b.statePath(ns, name)
	if p == "" {
		return
	}
	if err := os.MkdirAll(b.cfg.StateDir, 0o700); err != nil {
		b.log.Warn("state dir", "err", err)
		return
	}
	tmp := p + ".tmp"
	if err := os.WriteFile(tmp, []byte(ad.String()), 0o600); err == nil {
		err = os.Rename(tmp, p)
		if err != nil {
			b.log.Warn("saving state", "err", err)
		}
	} else {
		b.log.Warn("saving state", "err", err)
	}
}

func (b *Backend) removeState(ns, name string) {
	if p := b.statePath(ns, name); p != "" {
		_ = os.Remove(p)
	}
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
		if fi, err := e.Info(); err == nil && fi.ModTime().Before(cutoff) {
			_ = os.Remove(filepath.Join(b.cfg.StateDir, e.Name()))
		}
	}
}

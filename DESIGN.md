# k8s-gahp design

## Shape

```
condor_gridmanager --(blahp GAHP protocol)--> k8s_gahp --(Kubernetes API)--> pod
                                                 |  create / watch / delete pods
                                                 |  pods/exec: inputs in, outputs out
```

- `grid_resource = batch kubernetes` makes the gridmanager start
  `$(KUBERNETES_GAHP)` (INFNBatchJob reads `<batch-type>_GAHP` before
  `BATCH_GAHP`). No HTCondor change.
- One GAHP runs per user per schedd, as that user, with that user's
  Kubernetes identity (their kubeconfig) unless the site configures one.
- The GAHP is local in the blahp sense: it owns file transfer, and
  `JobStatus 4` means the outputs are already in `Iwd`.

## The pod

| Part | Image | Role |
|---|---|---|
| init `k8s-gahp-install` | runner image | copies the static runner into the `k8s-gahp-bin` emptyDir |
| `job` | the job's image | `k8s-gahp-runner run -- EXE ARG...`: waits for the inputs, runs the job, records how it ended, exits with the job's status |
| `k8s-gahp-stager` | runner image | `k8s-gahp-runner stage`: the GAHP execs `untar`, `tar` and `finish` here; keeps the pod alive until the outputs are taken |

Volumes: `k8s-gahp-scratch` (the job's working directory, `/k8s-gahp/scratch`)
and `k8s-gahp-control` (markers and the exit record), shared by `job` and
`k8s-gahp-stager`.

Transfers never run in the job container. On cgroup v2 the kubelet sets
`memory.oom.group`, so an OOM kill takes every process in the container:
on k3s 1.37, a job exceeding its memory took the runner with it, and a
runner there would lose the outputs of any job that ran out of memory. With the stager separate, an OOM-killed job's stdout, stderr and
partial outputs still come back, and the kubelet's `OOMKilled` reason
becomes the hold reason.

Pod defaults: `restartPolicy: Never`, `automountServiceAccountToken: false`,
`enableServiceLinks: false`. Arguments and environment values are escaped
(`$` → `$$`) against the kubelet's `$(VAR)` expansion.

## Lifecycle

1. **Submit** parses the ad (`internal/jobspec`), checks the inputs exist and
   that the identity may `create`, `get`, `list`, `watch`, `patch` and
   `delete` pods and `get` and `create` `pods/exec` in the namespace (SelfSubjectAccessReview, cached per namespace), and
   creates the pod with `generateName`. Labels: managed-by, user, a hash of
   the gridmanager's `JobDirectory`. Annotation `transfer`: Iwd, inputs,
   outputs, remaps. It then signs the pod (annotation `mac`, see
   [Trust](#trust)); a pod it cannot sign is deleted.
   - A repeated submit (the gridmanager lost the reply) finds the live,
     signed pod for the same `JobDirectory` and returns it. An unsigned one
     (the GAHP died between creating and signing it) is deleted and
     replaced.
2. **Controller.** A label-filtered pod informer per namespace feeds a work
   queue. A pod whose signature does not verify is left alone. For each
   other pod:
   - stager running, inputs not staged: stream a tar of the inputs into
     `untar` in the stager; annotate `staged=true`. `untar` refuses a second
     delivery once `inputs-done` exists.
   - job container terminated: `tar` the outputs (named, or `--all`: new and
     modified top-level files), unpack into Iwd with remaps, save a state
     record locally, annotate `result` and `result-mac`, exec `finish`,
     delete the pod (UID precondition).
   - failures retry with backoff; the latest is reported by Status as an
     error, so the gridmanager holds the job after
     `BATCH_GAHP_CHECK_STATUS_ATTEMPTS`. A transfer that moves no data for
     10 minutes is abandoned and retried.
3. **Status** only reads: the state record, else the pod (cache, then API).
   | Pod | JobStatus |
   |---|---|
   | Pending | 1; held for `ImagePullBackOff`, `InvalidImageName`, `CreateContainerConfigError`, `CreateContainerError`, `ErrImageNeverPull` |
   | Running | 2 (including while outputs are collected) |
   | `result` recorded | 4 with ExitCode or ExitSignal, wall/user/sys time, ImageSize, WorkerNode; held for missing outputs, OOM, runtime exceeded, a job that never started |
   | ended without `result` | held: eviction, deadline, stager OOM, timeouts |
   | being deleted, or gone without a record | held |
   | signature missing or wrong | held; nothing on the pod is used |
4. **Cancel** reads the pod and deletes it (UID precondition) only if it
   has this GAHP's labels for this user, is in an allowed namespace, and
   its signature verifies or it has none (k8s_gahp v0.1.0's pods).
5. **Ping** checks only that the API server answers. Configuration and
   permission problems fail the submit, so the job is held with the reason
   rather than left idle by a failed ping.

A restarted GAHP resumes every job from its pod: the gridmanager's status
queries start the namespace's informer.

## Trust

The GAHP reads and writes files on the access point as its user, at paths
taken from the pod's `transfer` annotation. Anyone who can create or patch
pods in a namespace the GAHP watches can set that annotation, so the GAHP
trusts it only under a MAC:

- **Key.** 32 random bytes in `<K8S_GAHP_STATE_DIR>/pod-signing.key`
  (mode 0600), made on first use (written to a temporary file, then
  hard-linked into place, so concurrent GAHPs agree). The directory must
  be the user's and writable by no one else; the key must be a regular
  file, the user's, readable by no one else. Otherwise no job runs and
  submits fail with the reason. Every GAHP of the user sharing the
  directory (one per schedd, and restarts) shares the key; another access
  point's GAHP, with its own key, ignores these pods.
- **`mac`**: HMAC-SHA256 over a length-prefixed encoding of the namespace,
  pod name, pod UID, `job-directory` and `transfer` annotations. The UID is
  the API server's, so the MAC is valid on no other pod, including one
  later created under the same name. Submit adds it with a JSON patch that
  tests the UID.
- **`result-mac`**: the same over the pod's identity and the `result` the
  GAHP recorded after taking the outputs.
- Templates and `K8sPodPatch` cannot set `k8s-gahp.htcondor.org/`
  annotations.

What the MAC does not cover:

- The exit record comes from the runner in the job container, which the
  job can rewrite; a job can report any exit code, as with any batch
  system.
- `staged` is unsigned: changing it can only make the GAHP re-send the
  inputs (the runner discards a second delivery) or skip them (the job
  is held when its inputs never arrive).
- Whoever can modify pods in the namespace can change the job's image or
  its outputs before they are taken. Kubernetes namespaces, not the MAC,
  separate users; do not share job namespaces with untrusted principals.

**Job-named kubeconfigs** (`K8sKubeconfig`, `?kubeconfig=` in a job id) may
come from an ad whose author is not the GAHP's user. The GAHP reads the
file through one descriptor and uses it only if it is a regular file owned
by the GAHP's user or root, writable by neither group nor others, and the
selected user has no `exec` or `auth-provider` credential plugin (those run
commands as the GAHP's user) unless `K8S_GAHP_ALLOW_JOB_KUBECONFIG_PLUGINS`
is set. The administrator's kubeconfig is not restricted.

## Job attributes

Read from the submit ad, then from `CERequirements` (`attr == literal`
terms, as the blahp does).

| Attribute | Use |
|---|---|
| `k8s_image`, else `ContainerImage` | the job container's image (`docker://` stripped) |
| `k8s_namespace` | namespace |
| `RequestCpus` | CPU request (limit with `K8S_GAHP_CPU_LIMIT`) |
| `RequestMemory` | memory request and limit (MiB) |
| `RequestDisk` | ephemeral-storage request (KiB); limit with `K8S_GAHP_DISK_LIMIT` |
| `GPUNumber` / `RequestGPUs` | `K8S_GAHP_GPU_RESOURCE` (default `nvidia.com/gpu`) |
| `BatchRuntime` | the runner stops the job after this many seconds; held |
| `K8sPodPatch` | strategic-merge patch, only with `K8S_GAHP_ALLOW_POD_PATCH` |

The gridmanager copies only some attributes into the submit ad; others need
`+remote_<attr>` (e.g. `+remote_RequestCpus = 2`) or `CERequirements`.

## Testing

| Suite | What |
|---|---|
| `cmd/k8s-gahp-runner` | the runner's run/stage/untar/tar cycle, timeouts, signals, path escapes, FIFOs under output names |
| `internal/jobspec`, `internal/podspec` | ad parsing, CERequirements, the pod, templates, patches |
| `backend` | status mapping, output extraction (escapes, symlinks in Iwd), idempotent submit, permission check, signing: planted, tampered, copied and recreated pods, forged results, cancel limits, the key's checks, stalled transfers (fake clientset) |
| `cmd/k8s_gahp` | job-named kubeconfigs: plugins refused before they run, file ownership and mode |
| `test/k3s` | k3s in Docker: a full job, all-outputs, missing output, bad image, OOM, runtime limit, cancel, 64 MiB round trip, a second GAHP finishing the first's job, pod templates, a tampered pod held |
| `test/condor` | a mini HTCondor pool with the real gridmanager and k3s: a job with remaps and exit code, a held bad image, `condor_rm`, the GAHP killed mid-job |

Both integration suites skip without Docker (and HTCondor); CI fails on a
skip.

## Status

| Feature | State |
|---|---|
| Submit/status/cancel/ping, blahp-compatible ids and attributes | Done |
| Inputs (files, directories, `dir/` contents, http(s) URLs fetched in the pod), outputs (files, directories, remaps, all-new-files), stdin/stdout/stderr | Done |
| OOM, runtime limit, missing outputs, bad images, evictions as holds | Done |
| Restart safety, idempotent submit | Done |
| Pod template, per-job patch (opt-in), GPU, CPU/disk limits | Done |
| Release packaging: RPM/DEB (nfpm) and binaries for linux amd64/arm64; multi-arch runner image at `ghcr.io/bbockelm/k8s-gahp-runner:<tag>`, the release binary's default | Done; released from v0.1.0 |
| Per-job cluster (`K8sKubeconfig`, `K8sContext`) carried in the job id; a GAHP with no cluster of its own | Done, tested on k3s (a second GAHP finishing the job from its id) |
| Repeated submit returns the live pod (golang-gahp `SubmitKey`, `blahtest.SubmitIsIdempotent`) | Done, tested |
| Job images that run as a non-root user (inputs chowned to it) | Done, unit-tested and in the GlideinWMS test |
| HTCondor-CE: CE image, glidein image (the OSPool EP image), route | Done; GlideinWMS factory -> CE -> k3s tested in Docker (`test/glideinwms`) |
| Credentials in the credd (a kubeconfig or token per user) | Not done; the user's kubeconfig, a site one, or one per job |
| Namespace isolation with a shared site identity | Not done: `K8S_GAHP_ALLOWED_NAMESPACES` only limits the choice |
| Hold/resume (`BLAH_JOB_HOLD`), multi-node jobs, `batch_queue` | Not done; `Queue` is ignored |
| Plugin URLs (osdf://, s3://) | Not done; http(s) only |
| Symlinks inside output directories | Skipped |
| Scale: one exec per transfer, one informer per namespace | Untested beyond tens of jobs |

## Known limits

- An OOM-killed job leaves no exit record, so the stager has no clock to
  start: if the GAHP never returns, that pod waits until deleted.
- Large files stream through the API server; their speed is the API
  server's.
- The blahp's own kubernetes jobs in flight when `KUBERNETES_GAHP` is set
  are reported by phase only; one whose pod is gone is held.

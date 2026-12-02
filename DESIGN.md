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
   that the identity may `create pods`, `pods/exec`, `delete`, `patch`, `watch`
   in the namespace (SelfSubjectAccessReview, cached per namespace), and
   creates the pod with `generateName`. Labels: managed-by, user, a hash of
   the gridmanager's `JobDirectory`. Annotation `transfer`: Iwd, inputs,
   outputs, remaps.
   - A repeated submit (the gridmanager lost the reply) finds the live pod
     for the same `JobDirectory` and returns it.
2. **Controller.** A label-filtered pod informer per namespace feeds a work
   queue. For each pod:
   - stager running, inputs not staged: stream a tar of the inputs into
     `untar` in the stager; annotate `staged=true`. `untar` refuses a second
     delivery once `inputs-done` exists.
   - job container terminated: `tar` the outputs (named, or `--all`: new and
     modified top-level files), unpack into Iwd with remaps, save a state
     record locally, annotate `result`, exec `finish`, delete the pod (UID
     precondition).
   - failures retry with backoff; the latest is reported by Status as an
     error, so the gridmanager holds the job after
     `BATCH_GAHP_CHECK_STATUS_ATTEMPTS`.
3. **Status** only reads: the state record, else the pod (cache, then API).
   | Pod | JobStatus |
   |---|---|
   | Pending | 1; held for `ImagePullBackOff`, `InvalidImageName`, `CreateContainerConfigError`, `CreateContainerError`, `ErrImageNeverPull` |
   | Running | 2 (including while outputs are collected) |
   | `result` recorded | 4 with ExitCode or ExitSignal, wall/user/sys time, ImageSize, WorkerNode; held for missing outputs, OOM, runtime exceeded, a job that never started |
   | ended without `result` | held: eviction, deadline, stager OOM, timeouts |
   | being deleted, or gone without a record | held |
4. **Cancel** deletes the pod.
5. **Ping** checks only that the API server answers. Configuration and
   permission problems fail the submit, so the job is held with the reason
   rather than left idle by a failed ping.

A restarted GAHP resumes every job from its pod: the gridmanager's status
queries start the namespace's informer.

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
| `cmd/k8s-gahp-runner` | the runner's run/stage/untar/tar cycle, timeouts, signals, path escapes |
| `internal/jobspec`, `internal/podspec` | ad parsing, CERequirements, the pod, templates, patches |
| `backend` | status mapping, output extraction (escapes, symlinks in Iwd), idempotent submit, permission check (fake clientset) |
| `test/k3s` | k3s in Docker: a full job, all-outputs, missing output, bad image, OOM, runtime limit, cancel, 64 MiB round trip, a second GAHP finishing the first's job, pod templates |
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
| Release packaging: RPM/DEB (nfpm) and binaries for linux amd64/arm64; multi-arch runner image at `ghcr.io/bbockelm/k8s-gahp-runner:<tag>`, the release binary's default | Workflows written and built locally; nothing released yet (no tag) |
| Per-job cluster (`K8sKubeconfig`, `K8sContext`) carried in the job id; a GAHP with no cluster of its own | Done, tested on k3s (a second GAHP finishing the job from its id) |
| Repeated submit returns the live pod (golang-gahp `SubmitKey`, `blahtest.SubmitIsIdempotent`) | Done, tested |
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

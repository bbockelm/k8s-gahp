# Administering k8s_gahp

`k8s_gahp` runs HTCondor grid-universe jobs (`grid_resource = batch
kubernetes`) as pods in a Kubernetes cluster. The access point talks only
to the Kubernetes API server; nothing in the cluster connects back to it.

## Requirements

- HTCondor on the access point. Tested with 25.x and 26.x; no changes to
  HTCondor.
- A Kubernetes cluster. Tested with k3s 1.37.
- A Kubernetes identity per user, or one for the site, allowed in the job
  namespaces to `create`, `get`, `list`, `watch`, `patch` and `delete` pods
  and to `get` and `create` `pods/exec` (exec over WebSockets is a GET).
  Submits are refused, with the missing verbs named, without them.
- The runner image, pullable by the cluster: `ghcr.io/bbockelm/k8s-gahp-runner`
  (public), or a mirror of it.

## Install

The access point needs HTCondor already installed (the package depends on
`condor`). On Enterprise Linux 8 or 9:

```
sudo dnf install https://github.com/bbockelm/k8s-gahp/releases/latest/download/k8s-gahp.x86_64.rpm
```

On Debian or Ubuntu:

```
curl -LO https://github.com/bbockelm/k8s-gahp/releases/latest/download/k8s-gahp_amd64.deb
sudo apt install ./k8s-gahp_amd64.deb
```

For ARM, use `k8s-gahp.aarch64.rpm` or `k8s-gahp_arm64.deb`. The same
command upgrades. A particular version is at
`https://github.com/bbockelm/k8s-gahp/releases/download/v<version>/`,
with SHA-256 checksums next to each file.

The package installs `/usr/libexec/condor/k8s_gahp` and
`/etc/condor/config.d/50-k8s-gahp.conf`, with every setting commented out.
Nothing changes until `KUBERNETES_GAHP` is set.

From source: `make build-release PKG_ARCH=amd64` builds a static binary in
`dist/`, and `make runner-image` the runner image, which you push where the
cluster can pull it.

## Configure HTCondor

```
# /etc/condor/config.d/50-k8s-gahp.conf
KUBERNETES_GAHP = /usr/libexec/condor/k8s_gahp
```

Setting `KUBERNETES_GAHP` sends every `grid_resource = batch kubernetes` job
to k8s_gahp instead of the blahp's `kubernetes_*.sh` scripts.

**Images.** Each job runs in the image it names: `+remote_k8s_image`, or
`container_image` with `+remote_ContainerImage`. Two other images are
involved, neither of them the job's:

- the **runner image** (`K8S_GAHP_RUNNER_IMAGE`) supplies a static helper
  that an init container copies into the job's pod, and the pod's stager
  container. A release build defaults to
  `ghcr.io/bbockelm/k8s-gahp-runner:<its version>`; set it to use a
  mirror, and always for a build from source.
- `K8S_GAHP_DEFAULT_IMAGE`, optional, runs jobs that name no image. Without
  it such jobs are held with a message saying how to name one.

`condor_reconfig` is enough; running GAHPs pick up changes when the
gridmanager restarts them.

### Whose Kubernetes identity

- **Each user's own** (the default): the GAHP runs as the job owner and
  loads `$KUBECONFIG`, then `~/.kube/config`. Pods are created with the
  user's own permissions, so the cluster's RBAC and admission policy apply
  to each user.
- **One for the site**: `K8S_GAHP_KUBECONFIG = /etc/condor/k8s/kubeconfig`
  (readable by every submitter), or `K8S_GAHP_IN_CLUSTER = true` when the
  access point runs in the cluster. Every user then has the site's
  permissions. Restrict where jobs go with `K8S_GAHP_ALLOWED_NAMESPACES`;
  that limits the choice, it is not isolation between users.

A missing or unreadable kubeconfig does not stop the GAHP: each job is held
with the error.

### Settings

Each setting is read from the HTCondor configuration (subsystem
`K8S_GAHP`), or from an environment variable or `k8s_gahp` flag of the same
name.

| Setting | Default | Meaning |
|---|---|---|
| `K8S_GAHP_KUBECONFIG` | `$KUBECONFIG`, `~/.kube/config` | kubeconfig file |
| `K8S_GAHP_CONTEXT` | current context | kubeconfig context |
| `K8S_GAHP_IN_CLUSTER` | false | use the pod's service account |
| `K8S_GAHP_NAMESPACE` | the context's, else `default` | namespace for jobs that name none |
| `K8S_GAHP_ALLOWED_NAMESPACES` | any | namespaces jobs may choose |
| `K8S_GAHP_ALLOW_JOB_KUBECONFIG_PLUGINS` | false | let a kubeconfig a job names use `exec` or `auth-provider` credential plugins |
| `K8S_GAHP_RUNNER_IMAGE` | release builds: `ghcr.io/bbockelm/k8s-gahp-runner:<version tag>` | runner image (not the job's image) |
| `K8S_GAHP_DEFAULT_IMAGE` | | image for jobs that name none |
| `K8S_GAHP_POD_TEMPLATE` | | YAML pod every job's pod starts from |
| `K8S_GAHP_ALLOW_POD_PATCH` | false | allow `+remote_K8sPodPatch` |
| `K8S_GAHP_GPU_RESOURCE` | `nvidia.com/gpu` | resource GPU requests map to |
| `K8S_GAHP_CPU_LIMIT` | false | also limit CPU to the request |
| `K8S_GAHP_DISK_LIMIT` | false | also limit ephemeral storage to `RequestDisk` |
| `K8S_GAHP_STAGE_TIMEOUT` | 21600 | seconds a started pod waits for its inputs |
| `K8S_GAHP_COLLECT_TIMEOUT` | 86400 | seconds a finished pod waits for its outputs to be taken |
| `K8S_GAHP_STATE_DIR` | `~/.k8s_gahp` | per-user record of finished jobs and the key that signs the user's pods; must be the user's own, writable by no one else |
| `K8S_GAHP_CLEANUP` | true | delete pods once their outputs are delivered |
| `K8S_GAHP_MAX_TRANSFERS` | 8 | concurrent stage-ins and stage-outs per GAHP |
| `K8S_GAHP_QPS`, `K8S_GAHP_BURST` | 20, 40 | requests per second (and burst) to each API server |
| `K8S_GAHP_LOG` | | log file; without one, warnings go to the gridmanager log |
| `K8S_GAHP_DEBUG` | false | debug logging |

### Pod template

`K8S_GAHP_POD_TEMPLATE` names a Pod in YAML. Its labels, annotations, node
selector, tolerations, affinity, priority class, security context, image
pull secrets, volumes and a container named `job` (env, volume mounts,
security context, resources) are kept; the GAHP adds its own containers,
volumes and fields. For example, to run glidein pods that need a site
configuration:

```yaml
apiVersion: v1
kind: Pod
metadata:
  labels: {workload: htcondor}
spec:
  nodeSelector: {pool: batch}
  priorityClassName: batch-low
  volumes:
  - name: glidein-wn
    configMap: {name: glidein-wn}
  containers:
  - name: job
    env:
    - {name: CONDOR_HOST, value: cm.example.org}
    volumeMounts:
    - {name: glidein-wn, mountPath: /root/config/10-security.cfg, subPath: 10-security.cfg}
```

Reserved names: volumes `k8s-gahp-bin`, `k8s-gahp-scratch`,
`k8s-gahp-control`; containers `k8s-gahp-install`, `k8s-gahp-stager`.

## Submit files

```
universe = grid
grid_resource = batch kubernetes
executable = analyze.sh
arguments = "--in data.csv"
transfer_input_files = data.csv, https://example.org/ref.tgz
transfer_output_files = results
output = job.out
error = job.err
log = job.log
request_memory = 4096
batch_runtime = 7200                 # seconds; the job is stopped and held after
+remote_k8s_image = "python:3.13"
+remote_RequestCpus = 2              # the gridmanager does not pass request_cpus itself
+remote_RequestDisk = 10485760       # KiB
+remote_k8s_namespace = "team-a"
queue
```

- `executable` is sent with the job; with `transfer_executable = false` it
  is a path in the image.
- HTTP and HTTPS inputs are fetched inside the pod.
- Without `transfer_output_files`, every new or modified top-level file
  comes back.
- `+remote_K8sPodPatch` takes a strategic-merge patch for the job's pod
  when `K8S_GAHP_ALLOW_POD_PATCH` is set; it cannot replace the runner or
  the restart policy.

HTCondor-CE routes that pass `k8s_image`, `RequestCpus` and `RequestDisk`
through `CERequirements` for the blahp's kubernetes scripts work unchanged.

## Several clusters (GlideinWMS factories)

One GAHP serves every job of a user on a schedd. A job may name its own
cluster, overriding the GAHP's:

| Job attribute | Overrides |
|---|---|
| `+remote_K8sKubeconfig = "/abs/path"` | `K8S_GAHP_KUBECONFIG` |
| `+remote_K8sContext = "<context>"` | `K8S_GAHP_CONTEXT` |
| `+remote_k8s_namespace` | the cluster's default namespace |

A kubeconfig a job names must be owned by the GAHP's user or root and
writable by neither group nor others, and its user may not use an `exec`
or `auth-provider` credential plugin (they run commands as the GAHP's user)
unless `K8S_GAHP_ALLOW_JOB_KUBECONFIG_PLUGINS` is set.

A factory needs no cluster of its own: leave `K8S_GAHP_KUBECONFIG` unset
(and no `~/.kube/config`), and set the attributes per entry. The job id
records the cluster (`kubernetes/<ns>/<pod>?context=...&kubeconfig=...`), so
status and removal reach it after a restart. A job naming no cluster on
such a GAHP is held with the reason.

Pods are labelled with a hash of the gridmanager's `JobDirectory` and carry
it in full; a submit the gridmanager repeats after a lost reply returns the
live pod. The name is unique across access points as long as
`COLLECTOR_HOST` names the pool and `GLOBAL_JOB_ID_WITH_TIME` is not turned
off; the GAHP warns at startup otherwise.

## An HTCondor-CE on Kubernetes

A CE whose batch system is the cluster it runs in: a GlideinWMS factory
submits glideins to it as to any HTCondor-CE, and each becomes a pod.

- **CE image** `ghcr.io/bbockelm/k8s-gahp-ce:<OSG series>` (`deploy/ce`):
  OSG's hosted CE image with `k8s_gahp`, without its SSH setup.
  `deploy/ce/config.d/60-kubernetes.conf` sends every routed job to
  `batch kubernetes` with the site's glidein image; a factory cannot choose
  the image, namespace or cluster. Set `K8S_GAHP_NAMESPACE`,
  `K8S_CE_GLIDEIN_IMAGE`, and `K8S_GAHP_IN_CLUSTER = true` (or
  `K8S_GAHP_KUBECONFIG`). Each mapped user's state directory is under
  `/var/lib/condor-ce/k8s-gahp/<user>`: keep `/var/lib/condor-ce` on a
  persistent volume, or a restarted CE holds the glideins it started.
- **Glidein image** `ghcr.io/bbockelm/k8s-gahp-glidein:<OSG series>`
  (`deploy/glidein`): the OSPool EP image, running the factory's
  `glidein_startup.sh` as uid 1000 instead of its own pilot.
- **Factory entry**: an ordinary HTCondor-CE entry. Set `GLIDEIN_CPUS` and
  `GLIDEIN_MaxMemMBs` to the entry's `xcount` and `maxMemory`: in a pod,
  `nproc` and `/proc/meminfo` report the node, not the pod's share. The pod requests
  `xcount` CPUs (the CE passes them as `SMPGranularity`) and `maxMemory`.
  Glideins are behind the cluster's NAT, so the VO pool needs CCB
  (`USE_CCB = True`).
- **Service account**: in the glidein namespace, `create`, `get`, `list`,
  `watch`, `patch` and `delete` on pods and `get` and `create` on
  `pods/exec`.

Inputs are given to the job container's user: the stager, which runs as
root, chowns what it unpacks to the uid the job container runs as. A pod
template that runs every container as one non-root user needs no chown.

`test/glideinwms` runs the whole chain in Docker: a GlideinWMS factory and
frontend, an HTCondor-CE with this configuration, and k3s running the
glidein image (`make e2e-glideinwms`).

## Operations

- **Logs.** `GridmanagerLog.<user>` has each GAHP command and reply. Set
  `K8S_GAHP_LOG = /var/log/condor/K8sGahpLog.$ENV(USER)` and
  `K8S_GAHP_DEBUG = true` for the GAHP's own log.
- **Finding a job's pod.** `condor_q -af GridJobId` shows
  `batch kubernetes kubernetes/<namespace>/<pod>`. Pods carry the label
  `app.kubernetes.io/managed-by=k8s-gahp` and
  `k8s-gahp.htcondor.org/user=<user>`.
- **Signed pods.** The GAHP signs what it records on each pod with a key
  in the state directory (`pod-signing.key`), and ignores pods whose
  signature does not verify: anyone who can create or patch pods in the
  namespace cannot make it read or write the user's files. It does not
  stop them tampering with the job itself; do not share job namespaces
  with untrusted principals.
- **Restarts.** Everything needed to finish a job is on its pod, so a
  restarted GAHP finishes jobs an earlier one started, provided it has the
  same state directory (the key). Deleting `pod-signing.key` holds every
  job in flight.
- **Removal.** `condor_rm` deletes the pod, if it is this GAHP's for this
  user and in an allowed namespace.
- **Holds.**

  | Reason | Cause |
  |---|---|
  | `Container job cannot start: ImagePullBackOff: ...` | the image cannot be pulled |
  | `The job used more memory than it requested (N MB) and was killed` | raise `request_memory` |
  | `The job exceeded its runtime of N seconds` | `batch_runtime` |
  | `Output files missing in the pod: ...` | a `transfer_output_files` entry was not produced |
  | `The job did not run: ...` | the executable could not start, or an input URL failed |
  | `The pod ended before its outputs were collected: Evicted: ...` | the node evicted the pod |
  | `the Kubernetes identity ... may not create pods/exec in namespace ...` | RBAC |
  | `namespace X is not allowed on this access point` | `K8S_GAHP_ALLOWED_NAMESPACES` |
  | `Pod ... no longer exists` | the pod was deleted outside HTCondor |
  | `Pod ... carries no signature from this access point's k8s_gahp` | made by k8s_gahp v0.1.0, or not by this GAHP |
  | `Pod ...'s annotations fail verification` | made by another access point or someone else, or changed since |
  | `state directory ...` or `signing key ...` | `K8S_GAHP_STATE_DIR` is not the user's, is writable by others, or its key is unsafe |
  | `K8sKubeconfig ...: ... credential plugin` | `K8S_GAHP_ALLOW_JOB_KUBECONFIG_PLUGINS` |

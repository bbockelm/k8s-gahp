# k8s-gahp

`k8s_gahp` runs HTCondor grid-universe jobs as Kubernetes pods. It speaks
the blahp's GAHP protocol, so HTCondor needs configuration only.

Install it on the access point (Enterprise Linux; Debian and ARM packages
are in [docs/admin.md](docs/admin.md#install)):

```
sudo dnf install https://github.com/bbockelm/k8s-gahp/releases/latest/download/k8s-gahp.x86_64.rpm
```

then turn it on in `/etc/condor/config.d/50-k8s-gahp.conf` (installed with everything
commented out):

```
KUBERNETES_GAHP = /usr/libexec/condor/k8s_gahp
```

A release build runs its pods' helper containers from
`ghcr.io/bbockelm/k8s-gahp-runner:<its version>`; set
`K8S_GAHP_RUNNER_IMAGE` to use a mirror.

```
# submit file
universe = grid
grid_resource = batch kubernetes
executable = analyze.sh
transfer_input_files = data.csv
transfer_output_files = results
output = job.out
error = job.err
log = job.log
request_cpus = 2
request_memory = 4096
+remote_k8s_image = "python:3.13"
+remote_RequestCpus = 2
queue
```

Each job becomes one pod, running **the job's own image**
(`+remote_k8s_image`, or `container_image` with `+remote_ContainerImage`).
The access point needs only the Kubernetes API: inputs and outputs move
through the exec API, and a small static runner, copied into the pod by an
init container, runs the job in whatever Linux image it names. The runner
image is not the job's image; `K8S_GAHP_DEFAULT_IMAGE` is only a fallback
for jobs that name none.

`KUBERNETES_GAHP` replaces the blahp's `kubernetes_*.sh` scripts for
`grid_resource = batch kubernetes`. Their job attributes (`k8s_image`,
`k8s_namespace`, and `RequestCpus`/`RequestDisk` through `CERequirements`)
still work.

- [docs/admin.md](docs/admin.md): installing and configuring it.
- [DESIGN.md](DESIGN.md): how it works, and what is and is not done.

Built on [golang-gahp](https://github.com/bbockelm/golang-gahp).

## Building

```
make build                          # bin/k8s_gahp, bin/k8s-gahp-runner
make runner-image                   # the runner image, locally
make build-release PKG_ARCH=amd64   # a static linux binary in dist/
make rpm deb PKG_ARCH=amd64         # packages (nfpm, pinned in .github/tools)
```

A `v*` tag publishes linux amd64/arm64 binaries, RPMs and DEBs to the
GitHub Release (`.github/workflows/release.yml`) and the multi-arch runner
image `ghcr.io/bbockelm/k8s-gahp-runner:<tag>` (`release-container.yml`).
The binary's default runner image is that same tag.

## Tests

```
make test          # unit tests
make integration   # k3s in Docker, then a mini HTCondor pool (condor_* in PATH)
```

## License

Apache License 2.0. See [LICENSE](LICENSE).

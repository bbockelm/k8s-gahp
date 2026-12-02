# k8s-gahp

`k8s_gahp` runs HTCondor grid-universe jobs as Kubernetes pods. It speaks
the blahp's GAHP protocol, so HTCondor needs configuration only:

```
# condor_config
KUBERNETES_GAHP = /usr/libexec/condor/k8s_gahp
K8S_GAHP_RUNNER_IMAGE = ghcr.io/bbockelm/k8s-gahp-runner:<version>
```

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

Each job becomes one pod. The access point needs only the Kubernetes API:
inputs and outputs move through the exec API, and a small runner, copied
into the pod by an init container, runs the job in any Linux image.

`KUBERNETES_GAHP` replaces the blahp's `kubernetes_*.sh` scripts for
`grid_resource = batch kubernetes`. Their job attributes (`k8s_image`,
`k8s_namespace`, and `RequestCpus`/`RequestDisk` through `CERequirements`)
still work.

- [docs/admin.md](docs/admin.md): installing and configuring it.
- [DESIGN.md](DESIGN.md): how it works, and what is and is not done.

Built on [golang-gahp](https://github.com/bbockelm/golang-gahp).

## Tests

```
make test          # unit tests
make integration   # k3s in Docker, then a mini HTCondor pool (condor_* in PATH)
```

## License

Apache License 2.0. See [LICENSE](LICENSE).

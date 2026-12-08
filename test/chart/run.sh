#!/bin/bash
# osg-hosted-ce in Kubernetes mode, rendered with helm and applied to k3s
# with this repository's CE, glidein and runner images. Then:
#   - a job submitted to the CE as a mapped user, as a factory's glidein
#     arrives, runs in a glidein pod as uid 1000, with its inputs and the
#     CE's token, and its output comes back;
#   - the CE pod is deleted while that job's pod runs: the new CE pod, on
#     the same persistent volume, finishes it;
#   - condor_ce_rm of a running job deletes its pod.
#
# The hosted CE image is amd64 only: run on an amd64 host (k3s under
# Rosetta emulation crashes). Images: k8s-gahp-{ce,glidein,runner}:chart, for amd64
# (`make e2e-chart` builds them). CHART_REPO and CHART_REF choose the
# chart. `run.sh logs` prints logs; KEEP=1 leaves k3s up.
set -eu
cd "$(dirname "$0")"
CHART_REPO=${CHART_REPO:-https://github.com/bbockelm/helm-charts}
CHART_REF=${CHART_REF:-d6513e5aa106c8eac869e5b18ade4214b3d22dfc}
K3S=k8s-gahp-chart-k3s
NS=osg-ce
TEST_DIR=/var/lib/condor-ce/test # on the CE's persistent volume
kc() { docker exec $K3S kubectl -n $NS "$@"; }
# Only what feeds stdin to the pod uses -i: a lookup with -i would eat it.
kci() { docker exec -i $K3S kubectl -n $NS "$@"; }
cepod() { kc get pods -l instance=test-ce1 --field-selector=status.phase=Running -o jsonpath='{.items[0].metadata.name}' 2>/dev/null; }
on_ce() { local p; p=$(cepod); kci exec -i "$p" -c osg-hosted-ce -- "$@"; }
as_osg01() { on_ce runuser -u osg01 -- bash -c "cd $TEST_DIR && $1"; }
job_running() { kc get pods -l app.kubernetes.io/managed-by=k8s-gahp -o jsonpath='{.items[*].status.containerStatuses[?(@.name=="job")].state.running.startedAt}' | grep -q .; }
glidein_pods() { kc get pods -l app.kubernetes.io/managed-by=k8s-gahp -o jsonpath='{range .items[*]}{.metadata.name} {.status.phase}{"\n"}{end}' 2>/dev/null; }

logs() {
	kc get pods -o wide || true
	p=$(kc get pods -l instance=test-ce1 -o jsonpath='{.items[0].metadata.name}' 2>/dev/null || true)
	[ -n "$p" ] && kc logs "$p" -c osg-hosted-ce --tail=80 || true
	for g in $(glidein_pods | cut -d' ' -f1); do echo "--- $g"; kc logs "$g" --all-containers --tail=30 || true; done
	on_ce bash -c 'tail -n 60 /var/log/condor-ce/JobRouterLog /var/log/condor-ce/SchedLog /var/log/condor-ce/GridmanagerLog.* \
		/var/log/condor-ce/user/K8sGahpLog 2>/dev/null' || true
}
if [ "${1:-}" = logs ]; then logs; exit 0; fi

FAILED=0
pass() { echo "PASS: $*"; }
fail() { echo "FAIL: $*"; FAILED=1; }
finish() {
	if [ "$FAILED" != 0 ]; then logs; echo FAILED; exit 1; fi
	echo "ALL PASSED"
}
wait_until() { # seconds, description, command...
	local t=$1 what=$2; shift 2
	for _ in $(seq 1 "$t"); do "$@" >/dev/null 2>&1 && return 0; sleep 1; done
	fail "timed out after ${t}s: $what"; finish
}

work=$(mktemp -d)
trap '[ "${KEEP:-}" ] || docker rm -f $K3S >/dev/null 2>&1; rm -rf "$work"' EXIT
docker rm -f $K3S >/dev/null 2>&1 || true

echo "== k3s"
docker run -d --name $K3S --privileged --platform linux/amd64 rancher/k3s:v1.37.2-k3s1 server \
	--disable=traefik --disable=metrics-server \
	--kubelet-arg=image-gc-high-threshold=100 --kubelet-arg=image-gc-low-threshold=99 \
	--kubelet-arg='eviction-hard=imagefs.available<1%,nodefs.available<1%' >/dev/null
wait_until 180 "k3s node Ready" sh -c "docker exec $K3S kubectl get nodes --no-headers | grep -qw Ready"
# No registry: the cluster gets the images directly.
docker save k8s-gahp-ce:chart k8s-gahp-glidein:chart k8s-gahp-runner:chart |
	docker exec -i $K3S ctr -n k8s.io images import -
docker exec $K3S kubectl create namespace $NS >/dev/null

echo "== the chart ($CHART_REPO $CHART_REF)"
git -C "$work" init -q chart
git -C "$work/chart" fetch -q --depth 1 "$CHART_REPO" "$CHART_REF"
git -C "$work/chart" checkout -q FETCH_HEAD
# A self-signed host certificate (test only).
host=osg-hosted-ce-test-ce1.$NS.svc.cluster.local
openssl req -x509 -newkey rsa:2048 -nodes -days 2 -subj "/CN=$host" -addext "subjectAltName=DNS:$host" \
	-keyout "$work/tls.key" -out "$work/tls.crt" 2>/dev/null
docker cp "$work/tls.crt" $K3S:/tmp/tls.crt >/dev/null && docker cp "$work/tls.key" $K3S:/tmp/tls.key >/dev/null
kc create secret tls ce-hostcert --cert=/tmp/tls.crt --key=/tmp/tls.key >/dev/null
kci apply -f - >/dev/null <<PVC
apiVersion: v1
kind: PersistentVolumeClaim
metadata: {name: ce-lib}
spec:
  accessModes: [ReadWriteOnce]
  resources: {requests: {storage: 1Gi}}
PVC
# The chart pulls the CE image Always; these exist only in the cluster.
helm template ce "$work/chart/supported/osg-htc/osg-hosted-ce" --namespace $NS -f values.yaml |
	sed 's/imagePullPolicy: Always/imagePullPolicy: IfNotPresent/' | kci apply -f -

echo "== the CE starts"
wait_until 900 "the CE answers condor_ce_q" sh -c "p=\$(docker exec $K3S kubectl -n $NS get pods -l instance=test-ce1 --field-selector=status.phase=Running -o jsonpath='{.items[0].metadata.name}') && docker exec $K3S kubectl -n $NS exec \$p -c osg-hosted-ce -- condor_ce_q"
on_ce bash -c "install -d -o osg01 -m 0755 $TEST_DIR && echo hello > $TEST_DIR/input.txt && chown osg01 $TEST_DIR/input.txt"
for f in probe.sh probe.sub; do
	on_ce bash -c "cat > $TEST_DIR/$f && chown osg01 $TEST_DIR/$f && chmod +x $TEST_DIR/$f" < $f
done
s=$(on_ce bash -c 'ls -ld ~osg01/.k8s_gahp | awk "{print \$NF}"; stat -c "%U %a" /var/lib/condor-ce/k8s-gahp/osg01' 2>&1 | tr '\n' ' ')
case "$s" in "/var/lib/condor-ce/k8s-gahp/osg01 osg01 700 ") pass "k8s_gahp state on the volume ($s)" ;; *) fail "state dir: [$s]" ;; esac

echo "== a job, and the CE restarted under it"
a=$(as_osg01 "condor_ce_submit -terse -a sleep=240 probe.sub" | head -1 | cut -d. -f1)
echo "submitted $a"
# The job's stdout goes to a file in the pod, not the container log: wait
# for its container to run.
wait_until 600 "job $a's pod running" job_running
pod_a=$(glidein_pods | cut -d' ' -f1 | head -1)
pass "job $a runs in pod $pod_a"
old=$(cepod)
kc delete pod "$old" --wait=true >/dev/null
wait_until 900 "a new CE pod answers condor_ce_q" sh -c "p=\$(docker exec $K3S kubectl -n $NS get pods -l instance=test-ce1 --field-selector=status.phase=Running -o jsonpath='{.items[0].metadata.name}') && [ \"\$p\" != $old ] && docker exec $K3S kubectl -n $NS exec \$p -c osg-hosted-ce -- condor_ce_q"
pass "CE pod $old replaced by $(cepod)"
wait_until 900 "job $a completes" sh -c "docker exec $K3S kubectl -n $NS exec \$(docker exec $K3S kubectl -n $NS get pods -l instance=test-ce1 --field-selector=status.phase=Running -o jsonpath='{.items[0].metadata.name}') -c osg-hosted-ce -- condor_ce_history $a -af JobStatus | grep -qx 4"
out=$(on_ce cat $TEST_DIR/probe.$a.out 2>&1 || true)
want="uid=1000
input=hello
token=readable
done"
[ "$out" = "$want" ] && pass "job $a's output (uid 1000, input, the CE's token)" || fail "job $a output: [$out]"
# The restarted CE finished the pod it had: had it lost k8s_gahp's state,
# the routed job would be held and the job routed again, to a new pod.
n=$(on_ce condor_ce_history -constraint "RoutedFromJobId =?= \"$a.0\"" -af ClusterId 2>/dev/null | wc -l | tr -d ' ')
[ "$n" = 1 ] && pass "job $a was routed once" || fail "job $a was routed $n times"
wait_until 180 "pod $pod_a deleted" sh -c "! docker exec $K3S kubectl -n $NS get pod $pod_a"
pass "pod $pod_a deleted after its outputs came back"

echo "== condor_ce_rm"
b=$(as_osg01 "condor_ce_submit -terse -a sleep=900 probe.sub" | head -1 | cut -d. -f1)
echo "submitted $b"
wait_until 600 "job $b's pod running" job_running
pod_b=$(glidein_pods | cut -d' ' -f1 | head -1)
as_osg01 "condor_ce_rm $b" >/dev/null
wait_until 300 "pod $pod_b deleted after condor_ce_rm" sh -c "! docker exec $K3S kubectl -n $NS get pod $pod_b"
pass "condor_ce_rm $b deleted pod $pod_b"

finish

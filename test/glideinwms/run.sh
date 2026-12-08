#!/bin/bash
# GlideinWMS end to end: a user job on the VO's schedd -> the frontend asks
# for a glidein -> the factory submits a glidein to the HTCondor-CE -> the
# CE's route sends it, as a batch kubernetes job, through k8s_gahp to k3s
# -> the glidein starts in a pod running the production EP image
# (deploy/glidein) and joins the VO pool -> the user job runs on it and its
# output comes back.
#
# Run from the repository root (`make e2e-glideinwms` builds what it needs
# first). `run.sh logs` prints the daemons' logs. KEEP=1 leaves the
# containers up.
set -eu
cd "$(dirname "$0")"
export COMPOSE_PROJECT_NAME=k8s-gahp-gwms
compose() { docker compose -f docker-compose.yml "$@"; }
on() { local c=$1; shift; compose exec -T "$c" "$@"; }
kc() { on k3s kubectl "$@"; }
TIMEOUT=${TIMEOUT:-900} # seconds for the user job, from submission
NS=glideins

logs() {
	kc -n $NS get pods -o wide 2>/dev/null || true
	for p in $(kc -n $NS get pods -o name 2>/dev/null); do
		echo "--- $p"; kc -n $NS logs "$p" --all-containers --tail=60 2>/dev/null || true
	done
	on factory bash -c 'tail -n 60 /var/log/gwms-factory/server/factory/*.err.log /var/log/gwms-factory/server/entry_*/*.err.log \
		/var/log/condor/SchedLog /var/log/condor/GridmanagerLog.* 2>/dev/null; \
		find /var/log/gwms-factory/client -name "*.err" -size +0 | head -3 | xargs -r tail -n 80' || true
	on ce bash -c 'tail -n 80 /var/log/condor-ce/JobRouterLog /var/log/condor-ce/SchedLog /var/log/condor-ce/GridmanagerLog.* \
		/var/log/condor-ce/user/K8sGahpLog* 2>/dev/null' || true
	on vo bash -c 'tail -n 60 /var/log/gwms-frontend/frontend/*.err.log /var/log/gwms-frontend/group_main/*.err.log \
		/var/log/condor/CollectorLog /var/log/condor/SchedLog 2>/dev/null' || true
}
if [ "${1:-}" = logs ]; then logs; exit 0; fi

FAILED=0
pass() { echo "PASS: $*"; }
fail() { echo "FAIL: $*"; FAILED=1; }

trap '[ "${KEEP:-}" ] || compose down -v --remove-orphans >/dev/null 2>&1' EXIT
compose down -v --remove-orphans >/dev/null 2>&1 || true
compose build
compose up -d --wait

echo "== the site's cluster"
# The CE's identity: a service account allowed only what k8s_gahp needs in
# the glidein namespace, as a CE outside the cluster would have.
kc create namespace $NS
kc -n $NS create serviceaccount ce
kc -n $NS create role glideins --verb=create,get,list,watch,patch,delete --resource=pods
kc -n $NS patch role glideins --type=json \
	-p '[{"op":"add","path":"/rules/-","value":{"apiGroups":[""],"resources":["pods/exec"],"verbs":["get","create"]}}]'
kc -n $NS create rolebinding ce --role=glideins --serviceaccount=$NS:ce
on k3s sh -c "cp /var/lib/rancher/k3s/server/tls/server-ca.crt /shared/k3s-ca.crt && \
	kubectl -n $NS create token ce --duration=24h > /shared/ce.token.tmp && mv /shared/ce.token.tmp /shared/ce.token"
# No registry: the cluster gets the runner and glidein images directly.
for img in k8s-gahp-runner:test k8s-gahp-glidein:test; do
	docker save "$img" | on k3s ctr -n k8s.io images import - >/dev/null
done
# Pods resolve names through CoreDNS, which cannot reach Docker's DNS: give
# it this network's names for the hosts a glidein contacts.
zone=""
for s in vo factory; do
	ip=$(docker inspect -f '{{range .NetworkSettings.Networks}}{{.IPAddress}}{{end}}' "$(compose ps -q $s)")
	zone="$zone
$s:53 {
    hosts {
        $ip $s
    }
}"
done
kc -n kube-system create configmap coredns-custom --from-literal=gwms.server="$zone"
kc -n kube-system rollout restart deployment/coredns >/dev/null
kc -n kube-system rollout status deployment/coredns --timeout=120s >/dev/null

echo "== a user job in the VO pool"
for _ in $(seq 1 120); do on vo condor_q >/dev/null 2>&1 && break; sleep 2; done
on vo bash -c 'mkdir -p /home/alice/job && cp /etc/gwms-test/job/* /home/alice/job/ && chown -R alice: /home/alice/job'
cluster=$(on vo runuser -u alice -- bash -c 'cd /home/alice/job && condor_submit -terse job.sub' | head -1 | cut -d. -f1)
echo "submitted cluster $cluster"

start=$(date +%s)
status=""
pod=""
while :; do
	# The glidein's pod, as k8s_gahp made it (cleanup deletes it later).
	[ -n "$pod" ] || pod=$(kc -n $NS get pods -o json 2>/dev/null | python3 -c '
import json, sys
for p in json.load(sys.stdin)["items"]:
    c = [c for c in p["spec"]["containers"] if c["name"] == "job"][0]
    r = c.get("resources", {}).get("requests", {})
    print("image=%s cpu=%s memory=%s" % (c["image"], r.get("cpu"), r.get("memory")))
    break' 2>/dev/null || true)
	status=$(on vo condor_q "$cluster" -af JobStatus 2>/dev/null | head -1 || true)
	[ -z "$status" ] && status=$(on vo condor_history "$cluster" -limit 1 -af JobStatus 2>/dev/null | head -1 || true)
	[ "$status" = 4 ] && break
	if [ $(( $(date +%s) - start )) -ge "$TIMEOUT" ]; then break; fi
	sleep 10
done
echo "user job: JobStatus=${status:-none} after $(( $(date +%s) - start ))s"

echo "== what happened"
# The frontend asked the factory for glideins.
if on factory condor_status -any -constraint 'MyType == "glideclient"' -af ClientName 2>/dev/null | grep -q vo_frontend; then
	pass "frontend advertised a glidein request to the factory"
else
	fail "no glideclient ad from the frontend at the factory"
fi
# The factory submitted a glidein to the CE.
g=$(on factory bash -c 'condor_q -allusers -af GridResource; condor_history -af GridResource' 2>/dev/null | sort -u | tr '\n' ' ')
case "$g" in *"condor ce.gwms.test ce.gwms.test:9619"*) pass "factory submitted a glidein to the CE ($g)" ;; *) fail "factory glideins: [$g]" ;; esac
# The CE routed it to k8s_gahp, which made a pod in the site's namespace.
r=$(on ce bash -c 'condor_ce_q -allusers -af GridJobId; condor_ce_history -af GridJobId' 2>/dev/null | sort -u | tr '\n' ' ')
case "$r" in *"batch kubernetes "*" kubernetes/$NS/"*) pass "CE routed the glidein to a pod ($r)" ;; *) fail "CE routed jobs: [$r]" ;; esac
# The pod asked for what the entry did (xcount 2, maxMemory 1024 MB), in the
# image the CE names, not the one the factory asked for.
case "$pod" in "image=k8s-gahp-glidein:test cpu=2 memory=1Gi") pass "glidein pod: $pod" ;; *) fail "glidein pod: [$pod]" ;; esac
# The glidein's startd joined the VO pool, from the Kubernetes site.
g=$(on vo condor_status -af Name GLIDEIN_Site 2>/dev/null | tr '\n' ' ')
case "$g" in *"K8sSite"*) pass "glidein joined the VO pool ($g)" ;; *) fail "VO pool slots: [$g]" ;; esac
st=$(on vo condor_history "$cluster" -limit 1 -af LastRemoteHost 2>/dev/null || true)
[ -z "$st" ] && st=$(on vo condor_q "$cluster" -af LastRemoteHost 2>/dev/null || true)
case "$st" in *glidein*) pass "user job ran on a glidein slot ($st)" ;; *) fail "user job remote host: [$st]" ;; esac
# The user job ran inside it and its output came back.
if [ "$status" = 4 ]; then
	pass "user job completed"
	out=$(on vo cat /home/alice/job/job.out 2>/dev/null || true)
	want="site=K8sSite
input=from alice"
	[ "$out" = "$want" ] && pass "job.out" || fail "job.out: [$out]"
	res=$(on vo cat /home/alice/job/result.txt 2>/dev/null || true)
	[ "$res" = "result from K8sSite" ] && pass "result.txt" || fail "result.txt: [$res]"
else
	fail "user job did not complete in ${TIMEOUT}s"
fi

if [ "$FAILED" != 0 ]; then
	logs
	echo "FAILED"
	exit 1
fi
echo "ALL PASSED"

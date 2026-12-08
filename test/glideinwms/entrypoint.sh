#!/bin/bash
# Starts one role of the GlideinWMS test: issuer, ce, factory or vo.
# Hand-offs between containers go through /shared (a volume): the
# frontend's SciToken, and the IDTOKEN the factory issues the frontend.
set -eu
role="${1:?role}"
T=/etc/gwms-test
log() { echo "[$role] $*"; }

wait_for() { # file, seconds
	for _ in $(seq 1 "$2"); do [ -s "$1" ] && return 0; sleep 1; done
	log "timed out waiting for $1"; return 1
}

# A fresh HTCondor configuration: only this role's file.
condor_role_config() {
	rm -f /etc/condor/config.d/*
	cp "$T/$role/condor.conf" /etc/condor/config.d/50-gwms-test.conf
	mkdir -p /etc/condor/passwords.d
	chmod 0700 /etc/condor/passwords.d
	if [ ! -s /etc/condor/passwords.d/POOL ]; then
		head -c 64 /dev/urandom | base64 -w0 > /etc/condor/passwords.d/POOL
		chmod 0600 /etc/condor/passwords.d/POOL
	fi
}

wait_collector() {
	for _ in $(seq 1 60); do condor_status -collector >/dev/null 2>&1 && return 0; sleep 1; done
	log "collector did not start"; return 1
}

case "$role" in
issuer)
	exec python3 "$T/issuer/issuer.py"
	;;

ce)
	cp "$T/ce/90-test.conf" /etc/condor-ce/config.d/90-test.conf
	cp "$T/ce/50-frontend-token.map" /etc/condor-ce/mapfiles.d/50-frontend-token.conf
	mkdir -p /var/log/condor-ce
	# The service account run.sh makes: its token and the cluster's CA.
	wait_for /shared/ce.token 600
	install -d -m 0755 /etc/condor-ce/k8s
	install -o root -g pilot -m 0640 /shared/ce.token /etc/condor-ce/k8s/token
	install -o root -g pilot -m 0640 /shared/k3s-ca.crt /etc/condor-ce/k8s/ca.crt
	cat > /etc/condor-ce/k8s/kubeconfig <<-EOF
	apiVersion: v1
	kind: Config
	clusters:
	- name: site
	  cluster:
	    server: https://k3s:6443
	    certificate-authority: /etc/condor-ce/k8s/ca.crt
	users:
	- name: ce
	  user:
	    tokenFile: /etc/condor-ce/k8s/token
	contexts:
	- name: site
	  context: {cluster: site, user: ce, namespace: glideins}
	current-context: site
	EOF
	chown root:pilot /etc/condor-ce/k8s/kubeconfig
	chmod 0640 /etc/condor-ce/k8s/kubeconfig
	export CONDOR_CONFIG=/etc/condor-ce/condor_config
	exec condor_master -f
	;;

factory)
	condor_role_config
	condor_master
	wait_collector
	# The frontend authenticates to this collector with a token it issues.
	condor_token_create -identity vofrontend@factory -key POOL > /shared/frontend-at-factory.idtoken.tmp
	chmod 0644 /shared/frontend-at-factory.idtoken.tmp
	mv /shared/frontend-at-factory.idtoken.tmp /shared/frontend-at-factory.idtoken
	cp "$T/factory/glideinWMS.xml" /etc/gwms-factory/glideinWMS.xml
	chown gfactory: /etc/gwms-factory/glideinWMS.xml
	cd /var/lib/gwms-factory
	runuser -u gfactory -- reconfig_glidein -force_name gfactory_instance -writeback yes \
		-update_scripts yes -xml /etc/gwms-factory/glideinWMS.xml
	httpd
	log "factory starting"
	cd /var/lib/gwms-factory/work-dir
	exec runuser -u gfactory -- glideFactory.py /var/lib/gwms-factory/work-dir
	;;

vo)
	condor_role_config
	# The frontend signs glidein tokens with its own key name (FRONTEND);
	# the pool verifies them with the same key.
	cp /etc/condor/passwords.d/POOL /etc/condor/passwords.d/FRONTEND
	install -d -o frontend -m 0700 /var/lib/gwms-frontend/passwords.d /var/lib/gwms-frontend/.condor /var/lib/gwms-frontend/.condor/tokens.d
	install -o frontend -m 0600 /etc/condor/passwords.d/POOL /var/lib/gwms-frontend/passwords.d/FRONTEND
	id alice >/dev/null 2>&1 || useradd -m alice
	condor_master
	wait_collector
	wait_for /shared/frontend.scitoken 120
	wait_for /shared/frontend-at-factory.idtoken 300
	install -o frontend -m 0600 /shared/frontend-at-factory.idtoken /var/lib/gwms-frontend/.condor/tokens.d/factory.idtoken
	# Its own pool takes only IDTOKENS or SSL from the frontend (its client
	# configuration drops FS), so it needs a token here too.
	condor_token_create -identity frontend@vo -key POOL > /var/lib/gwms-frontend/.condor/tokens.d/vo.idtoken
	chown frontend: /var/lib/gwms-frontend/.condor/tokens.d/vo.idtoken
	chmod 0600 /var/lib/gwms-frontend/.condor/tokens.d/vo.idtoken
	cp "$T/vo/frontend.xml" /etc/gwms-frontend/frontend.xml
	chown frontend: /etc/gwms-frontend/frontend.xml
	cd /var/lib/gwms-frontend
	runuser -u frontend -- reconfig_frontend -force_name vo_frontend -writeback yes \
		-update_scripts yes -xml /etc/gwms-frontend/frontend.xml
	httpd
	log "frontend starting"
	cd /var/lib/gwms-frontend/vofrontend
	exec runuser -u frontend -- glideinFrontend /var/lib/gwms-frontend/vofrontend
	;;

*)
	exec "$@"
	;;
esac

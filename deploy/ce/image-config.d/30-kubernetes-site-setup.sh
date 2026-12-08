#!/bin/bash
# Startup for a CE whose batch system is Kubernetes, in place of the hosted
# CE's remote-site setup.

source /etc/osg/image-init.d/ce-common-startup

set -x
[[ ${HOSTED_CE_CONTINUE_ON_ERROR:=false} == 'true' ]] || set -e

# As the hosted CE does: htcondor-ce-view's package enables it; keep it off
# unless asked for.
if [[ ${ENABLE_CE_VIEW:=false} != 'true' ]]; then
    rpm -ql htcondor-ce-view \
        | grep -E '(/etc|/usr/share)/condor-ce/config\.d/.*\.conf$' \
        | xargs -r rm
fi

# k8s_gahp keeps, per user, the key it signs that user's pods with and its
# record of finished jobs (~/.k8s_gahp). A CE that restarts without them
# cannot finish the pods it started, so they live on the CE's persistent
# volume (/var/lib/condor-ce), and home directories, made afresh at each
# start, link to them.
state=/var/lib/condor-ce/k8s-gahp
mkdir -p "$state"
chown root: "$state"
chmod 0755 "$state"
for user in $(get_mapped_users); do
    mkdir -p "$state/$user"
    # The user's uid can change between starts: users are made at startup.
    chown -R "$user": "$state/$user"
    chmod 0700 "$state/$user"
    home=$(getent passwd "$user" | cut -d: -f6)
    : # mutation: no link; ~/.k8s_gahp is made afresh in the ephemeral home
done

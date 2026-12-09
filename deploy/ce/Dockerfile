# syntax=docker/dockerfile:1
#
# An HTCondor-CE whose batch system is Kubernetes: OSG's hosted CE image,
# with k8s_gahp in place of SSH to a remote login host. Glideins become
# pods in the cluster the CE runs in.
#
# Built from the repository root after `make build-release PKG_ARCH=amd64`
# (OSG publishes the hosted CE for amd64 only):
#   docker build -f deploy/ce/Dockerfile -t k8s-gahp-ce .
ARG OSG_SERIES=25
FROM hub.opensciencegrid.org/osg-htc/hosted-ce:${OSG_SERIES}-release

ARG TARGETARCH=amd64
COPY dist/k8s_gahp-linux-${TARGETARCH} /usr/libexec/condor/k8s_gahp
COPY deploy/ce/config.d/ /etc/condor-ce/config.d/

# osg-configure does not yet know the Kubernetes batch system: it rejects
# batch_systems = kubernetes, and the CE ad lacks OSG_Resource,
# OSG_ResourceGroup, OSG_BatchSystems and OSG_ResourceCatalog. Until an
# osg-configure release has it, carry the change (branch
# kubernetes-batch-system of github.com/bbockelm/osg-configure). Skipped,
# with a note to drop it, once osg-configure has it.
COPY deploy/ce/osg-configure-kubernetes.patch /tmp/
RUN if python3 -c 'from osg_configure.modules.ce_attributes import BATCH_SYSTEMS_CASE_MAP as m; exit("kubernetes" not in m)'; then \
        echo 'osg-configure knows Kubernetes: drop deploy/ce/osg-configure-kubernetes.patch'; \
    else \
        patch -p1 -d "$(python3 -c 'import os, osg_configure; print(os.path.dirname(os.path.dirname(osg_configure.__file__)))')" \
            < /tmp/osg-configure-kubernetes.patch; \
    fi && \
    rm /tmp/osg-configure-kubernetes.patch

# The hosted CE's startup sets up SSH to the remote cluster and fails
# without one; this CE has none.
RUN rm /etc/osg/image-config.d/30-remote-site-setup.sh
COPY --chmod=0755 deploy/ce/image-config.d/ /etc/osg/image-config.d/

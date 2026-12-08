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

# The hosted CE's startup sets up SSH to the remote cluster and fails
# without one; this CE has none.
RUN rm /etc/osg/image-config.d/30-remote-site-setup.sh
COPY --chmod=0755 deploy/ce/image-config.d/ /etc/osg/image-config.d/

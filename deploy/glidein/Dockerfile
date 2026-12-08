# The image a Kubernetes HTCondor-CE runs glideins in: the OSPool's
# production EP image, running the factory's glidein instead of its own
# pilot.
#
# k8s_gahp starts the job's executable, here the factory's
# glidein_startup.sh, in this image. The glidein brings its own HTCondor
# from the factory; the image supplies what it runs on: EL9, the OSG
# worker-node client and CAs, apptainer, and the OSPool's GlideinWMS helper
# scripts.
ARG OSG_SERIES=25
FROM hub.opensciencegrid.org/osg-htc/ospool-ep:${OSG_SERIES}-release

# The EP's entrypoint starts its own HTCondor under supervisord. The pod's
# command replaces it anyway; clearing it means the image never starts that
# pilot.
ENTRYPOINT []
CMD []

# Glideins run unprivileged, as on a batch node. Numeric, so that a pod
# with runAsNonRoot can check it.
USER 1000:1000

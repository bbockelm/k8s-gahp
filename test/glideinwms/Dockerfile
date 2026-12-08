# One image for every GlideinWMS role in this test (the role is the
# container's command): the VO pool and frontend, the factory, the
# HTCondor-CE that runs k8s_gahp, and the SciToken issuer. Packages come
# from HTCondor and OSG 24, as on a production host.
#
# Built from the repository root after `make build-release`.
FROM almalinux:9

ARG TARGETARCH
RUN dnf -y install epel-release dnf-plugins-core && dnf config-manager --set-enabled crb && \
    dnf -y install https://repo.opensciencegrid.org/osg/24-main/osg-24-main-el9-release-latest.rpm && \
    dnf -y install condor glideinwms-factory glideinwms-vofrontend-standalone htcondor-ce \
        httpd python3-cryptography openssl procps-ng which hostname sudo && \
    dnf clean all
# Plain HTTP serves the factory's and frontend's staging areas.
RUN rm -f /etc/httpd/conf.d/ssl.conf

# The HTCondor the glideins run: the release tarball, as a factory ships it.
RUN case "$TARGETARCH" in arm64) a=aarch64 ;; *) a=x86_64 ;; esac && \
    mkdir -p /opt/condor-tarballs && \
    curl -fsSL -o /opt/condor-tarballs/condor.tar.gz \
        "https://htcss-downloads.chtc.wisc.edu/tarball/24.0/current/condor-${a}_AlmaLinux9-stripped.tar.gz"

# k8s_gahp, where the k8s-gahp package installs it, and the CE
# configuration a Kubernetes CE uses.
COPY dist/k8s_gahp-linux-${TARGETARCH} /usr/libexec/condor/k8s_gahp
COPY deploy/ce/config.d/ /etc/condor-ce/config.d/

# A test CA, and certificates for the issuer and the CE (test only: a real
# CE has a host certificate from a CA the factory already trusts).
RUN mkdir -p /etc/test-ca /etc/grid-security && cd /etc/test-ca && \
    openssl req -x509 -newkey rsa:2048 -nodes -days 3650 -subj "/CN=GWMS Test CA" \
        -keyout ca.key -out ca.pem && \
    for h in issuer ce.gwms.test; do \
        openssl req -newkey rsa:2048 -nodes -subj "/CN=$h" -keyout $h.key -out $h.csr && \
        printf "subjectAltName=DNS:%s\n" $h > $h.ext && \
        openssl x509 -req -in $h.csr -CA ca.pem -CAkey ca.key -CAcreateserial -days 3650 \
            -extfile $h.ext -out $h.pem ; \
    done && \
    cp ca.pem /etc/pki/ca-trust/source/anchors/gwms-test-ca.pem && update-ca-trust && \
    cp ce.gwms.test.pem /etc/grid-security/hostcert.pem && cp ce.gwms.test.key /etc/grid-security/hostkey.pem && \
    chmod 0644 /etc/grid-security/hostcert.pem && chmod 0600 /etc/grid-security/hostkey.pem

# The CE maps the frontend's SciToken to this user; k8s_gahp runs as it.
RUN useradd -m pilot

COPY test/glideinwms/roles /etc/gwms-test
COPY test/glideinwms/job /etc/gwms-test/job
COPY test/glideinwms/entrypoint.sh /usr/local/bin/gwms-test-entrypoint
RUN chmod +x /usr/local/bin/gwms-test-entrypoint
ENTRYPOINT ["/usr/local/bin/gwms-test-entrypoint"]

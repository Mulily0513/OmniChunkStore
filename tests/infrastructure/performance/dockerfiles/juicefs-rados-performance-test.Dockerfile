FROM golang:1.25.10-bookworm AS go-toolchain

# Match the MON/OSD runtime, including the modern CephX client. Debian 12's
# librados 16 cannot authenticate with newly generated Tentacle 20.2.4 keys.
FROM quay.io/ceph/ceph@sha256:6e6bc7b28fa1b334108a3646af5533dfb50db508efdf5b358eb7dd0dd37a48aa

ENV CGO_ENABLED=1 \
    GOTOOLCHAIN=local \
    GOPATH=/go \
    PATH=/usr/local/go/bin:/go/bin:$PATH \
    GOPROXY=https://goproxy.cn|https://goproxy.io|direct

COPY --from=go-toolchain /usr/local/go /usr/local/go

# Pin the development headers to the installed librados, verify the official
# RPM signature, and leave source compilation in the benchmark entry point.
RUN curl --fail --silent --show-error --location https://download.ceph.com/keys/release.asc -o /tmp/ceph-release.asc \
    && rpm --import /tmp/ceph-release.asc \
    && dnf install -y --setopt=install_weak_deps=False --setopt=localpkg_gpgcheck=True \
        fuse3 fuse3-devel gcc gcc-c++ git libacl-devel sqlite-devel \
        pkgconf-pkg-config procps-ng redis sudo \
        https://download.ceph.com/rpm-20.2.4/el9/aarch64/librados-devel-20.2.4-0.el9.aarch64.rpm \
    && rpm -q librados2 librados-devel \
    && dnf clean all \
    && rm -f /tmp/ceph-release.asc

RUN printf '%s\n' 'export PATH="/usr/local/go/bin:/go/bin:$PATH"' > /etc/profile.d/go.sh

ENTRYPOINT []
CMD ["bash"]
WORKDIR /workspace/juicefs

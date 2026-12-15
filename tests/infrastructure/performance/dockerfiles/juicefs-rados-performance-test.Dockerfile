FROM golang:1.25.10-bookworm AS go-toolchain

# Match the MON/OSD runtime, including the modern CephX client. Debian 12's
# librados 16 cannot authenticate with newly generated Umbrella 21.2.0 keys.
FROM quay.io/ceph/ceph@sha256:403c079a3f1efa7b58895750e9dd18c6da4701e60b746b084385c8cc545877b6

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
        pkgconf-pkg-config procps-ng sudo \
        https://download.ceph.com/rpm-21.2.0/el10/x86_64/librados-devel-21.2.0-0.el10.x86_64.rpm \
    && rpm -q librados2 librados-devel \
    && dnf clean all \
    && rm -f /tmp/ceph-release.asc

RUN printf '%s\n' 'export PATH="/usr/local/go/bin:/go/bin:$PATH"' > /etc/profile.d/go.sh

ENTRYPOINT []
CMD ["bash"]
WORKDIR /workspace/juicefs

FROM golang:1.25.10-bookworm

ARG DEBIAN_FRONTEND=noninteractive

ENV DEBIAN_FRONTEND=noninteractive \
    CGO_ENABLED=1 \
    GOTOOLCHAIN=local \
    # proxy.golang.org is not reliably reachable from the Docker Desktop
    # environment; use failover proxies so a transient EOF does not abort the
    # entire regression run.
    GOPROXY=https://goproxy.cn|https://goproxy.io|direct

RUN apt-get update \
    && apt-get install -y --no-install-recommends \
        attr \
        awscli \
        bash \
        build-essential \
        ca-certificates \
        curl \
        fuse3 \
        git \
        iproute2 \
        jq \
        libneon27-dev \
        libacl1-dev \
        libfuse3-dev \
        liburing-dev \
        libsqlite3-dev \
        pkg-config \
        python-is-python3 \
        python3-pip \
        procps \
        redis-tools \
        sudo \
    && rm -rf /var/lib/apt/lists/*

# Debian's login shell resets PATH and otherwise hides the Go toolchain
# installed by the official Go base image from `bash -lc` test commands.
RUN printf '%s\n' 'export PATH="/usr/local/go/bin:/go/bin:$PATH"' > /etc/profile.d/go.sh

# JuiceFS's WebDAV integration test invokes the WebDAV Litmus binaries from
# the path used by the upstream CI environment. Keep that dependency inside
# the test image so Docker regression runs do not depend on an external host
# preparation step.
RUN mkdir -p /home/travis/.m2 \
    && curl -fsSL http://www.webdav.org/neon/litmus/litmus-0.13.tar.gz \
        -o /tmp/litmus-0.13.tar.gz \
    && tar -xzf /tmp/litmus-0.13.tar.gz -C /home/travis/.m2 \
    && cd /home/travis/.m2/litmus-0.13 \
    && ./configure \
    && make -j"$(nproc)" \
    && rm -f /tmp/litmus-0.13.tar.gz

WORKDIR /workspace/juicefs

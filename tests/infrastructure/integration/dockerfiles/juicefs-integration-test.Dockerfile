FROM golang:1.25.10-bookworm AS e2e

ARG DEBIAN_FRONTEND=noninteractive

ENV DEBIAN_FRONTEND=noninteractive \
    CGO_ENABLED=1 \
    GOTOOLCHAIN=local

RUN apt-get update \
    && apt-get install -y --no-install-recommends \
        awscli \
        build-essential \
        ca-certificates \
        curl \
        fuse3 \
        git \
        libsqlite3-dev \
        util-linux \
    && rm -rf /var/lib/apt/lists/*

WORKDIR /workspace/juicefs

FROM e2e AS extended

RUN apt-get update \
    && apt-get install -y --no-install-recommends attr iproute2 jq libneon27-dev \
        libacl1-dev libfuse3-dev liburing-dev pkg-config python-is-python3 \
        python3-pip procps redis-tools sudo \
    && rm -rf /var/lib/apt/lists/* \
    && printf '%s\n' 'export PATH="/usr/local/go/bin:/go/bin:$PATH"' > /etc/profile.d/go.sh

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

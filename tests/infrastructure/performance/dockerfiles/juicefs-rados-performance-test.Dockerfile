FROM golang:1.25.10-bookworm

ARG DEBIAN_FRONTEND=noninteractive

ENV DEBIAN_FRONTEND=noninteractive \
    CGO_ENABLED=1 \
    GOTOOLCHAIN=local \
    GOPROXY=https://goproxy.cn|https://goproxy.io|direct

RUN apt-get update \
    && apt-get install -y --no-install-recommends \
        bash \
        build-essential \
        ca-certificates \
        fuse3 \
        git \
        libacl1-dev \
        libfuse3-dev \
        librados-dev \
        libsqlite3-dev \
        pkg-config \
        procps \
        redis-tools \
        sudo \
    && rm -rf /var/lib/apt/lists/*

RUN printf '%s\n' 'export PATH="/usr/local/go/bin:/go/bin:$PATH"' > /etc/profile.d/go.sh

WORKDIR /workspace/juicefs

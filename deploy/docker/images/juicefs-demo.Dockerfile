FROM golang:1.25.10-bookworm

ARG DEBIAN_FRONTEND=noninteractive

ENV DEBIAN_FRONTEND=noninteractive \
    CGO_ENABLED=1 \
    GOTOOLCHAIN=local \
    GOPROXY=https://goproxy.cn|https://goproxy.io|direct

RUN apt-get update \
    && apt-get install -y --no-install-recommends \
        bash \
        ca-certificates \
        fuse3 \
        libacl1-dev \
        libfuse3-dev \
        liburing-dev \
        libsqlite3-dev \
        pkg-config \
        util-linux \
    && rm -rf /var/lib/apt/lists/*

RUN printf '%s\n' 'export PATH="/usr/local/go/bin:/go/bin:$PATH"' > /etc/profile.d/go.sh

WORKDIR /workspace/juicefs
COPY juicefs/ /workspace/juicefs/
COPY OmniChunkStore/sdk/go/ /workspace/OmniChunkStore/sdk/go/

RUN go build -o /usr/local/bin/juicefs .

WORKDIR /workspace/juicefs

FROM golang:1.25.10-bookworm AS go-toolchain
FROM ubuntu:22.04

ARG DEBIAN_FRONTEND=noninteractive

ENV DEBIAN_FRONTEND=noninteractive \
    TZ=Etc/UTC \
    CC=/usr/bin/gcc \
    CXX=/usr/bin/g++

RUN apt-get update \
    && apt-get -o Acquire::Retries=5 install -y --no-install-recommends \
        autoconf \
        automake \
        bash \
        build-essential \
        ca-certificates \
        cmake \
        curl \
        git \
        iproute2 \
        jq \
        libabsl-dev \
        libaio-dev \
        liburing-dev \
        libisal-dev \
        libboost1.74-dev \
        libgrpc++-dev \
        libibverbs-dev \
        libnl-3-dev \
        libnl-route-3-dev \
        libnuma-dev \
        librdmacm-dev \
        libssl-dev \
        libtool \
        make \
        meson \
        nasm \
        netcat-openbsd \
        ninja-build \
        patchelf \
        pkg-config \
        protobuf-compiler=3.12.4-1ubuntu7.22.04.6 \
        protobuf-compiler-grpc=1.30.2-3build6 \
        libprotobuf-dev=3.12.4-1ubuntu7.22.04.6 \
        python3 \
        python3-pip \
        python3-pyelftools \
        rdma-core \
        uuid-dev \
        uuid-runtime \
    && rm -rf /var/lib/apt/lists/*

COPY --from=go-toolchain /usr/local/go /usr/local/go
ENV PATH="/usr/local/go/bin:${PATH}"

WORKDIR /workspace

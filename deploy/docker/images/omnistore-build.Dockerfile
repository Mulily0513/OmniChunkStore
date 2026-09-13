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
        golang \
        iproute2 \
        jq \
        libabsl-dev \
        libaio-dev \
        liburing-dev \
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
        netcat-openbsd \
        ninja-build \
        patchelf \
        pkg-config \
        protobuf-compiler \
        protobuf-compiler-grpc \
        libprotobuf-dev \
        python3 \
        python3-pip \
        python3-pyelftools \
        rdma-core \
        uuid-dev \
        uuid-runtime \
    && rm -rf /var/lib/apt/lists/*

WORKDIR /workspace

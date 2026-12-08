SHELL := /bin/bash

TESTS_DIR := $(CURDIR)/tests

.PHONY: build juicefs unit integration integration-omnistore integration-node-launcher integration-juicefs robustness robustness-mutable robustness-immutable performance performance-rados

build:
	@$(MAKE) -C $(TESTS_DIR) build

juicefs:
	@$(CURDIR)/deploy/docker/juicefs/start.sh

unit:
	@$(MAKE) -C $(TESTS_DIR) unit

integration:
	@$(MAKE) -C $(TESTS_DIR) integration

integration-omnistore:
	@$(MAKE) -C $(TESTS_DIR) integration-omnistore

integration-node-launcher:
	@$(MAKE) -C $(TESTS_DIR) integration-node-launcher

integration-juicefs:
	@$(MAKE) -C $(TESTS_DIR) integration-juicefs

robustness:
	@$(MAKE) -C $(TESTS_DIR) robustness

robustness-mutable:
	@$(MAKE) -C $(TESTS_DIR) robustness-mutable

robustness-immutable:
	@$(MAKE) -C $(TESTS_DIR) robustness-immutable

performance:
	@$(MAKE) -C $(TESTS_DIR) performance

performance-rados:
	@$(MAKE) -C $(TESTS_DIR) performance-rados

BUILD_DIR ?= build
DEPS_BUILD_DIR ?= $(BUILD_DIR)/dependencies
OMNISTORE_DEPS_INSTALL_DIR ?= $(abspath $(BUILD_DIR)/deps_install)
CMAKE_BUILD_TYPE ?= Release
GO ?= go

.PHONY: deps chunkserver monitor omnistorectl sdk proto-go proto-check

deps:
	cmake -S . -B "$(DEPS_BUILD_DIR)" -DCMAKE_BUILD_TYPE="$(CMAKE_BUILD_TYPE)" -DOMNISTORE_DEPS_ONLY=ON -DOMNISTORE_DEPS_SKIP_BUILD=OFF -DDEPS_INSTALL_DIR="$(OMNISTORE_DEPS_INSTALL_DIR)"

chunkserver:
	cmake -S . -B "$(BUILD_DIR)" -DCMAKE_BUILD_TYPE="$(CMAKE_BUILD_TYPE)" -DOMNISTORE_DEPS_ONLY=OFF -DOMNISTORE_DEPS_SKIP_BUILD=ON -DOMNISTORE_BUILD_GO=OFF -DDEPS_INSTALL_DIR="$(OMNISTORE_DEPS_INSTALL_DIR)"
	cmake --build "$(BUILD_DIR)" --target omnistore-chunkserver

monitor omnistorectl:
	mkdir -p "$(BUILD_DIR)/bin"
	$(GO) build -o "$(BUILD_DIR)/bin/$@" "./cmd/$@"

sdk:
	cd sdk/go && $(GO) build ./...

proto-go:
	./proto/generate.sh go

proto-check:
	./proto/generate.sh check-go

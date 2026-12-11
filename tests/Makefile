SHELL := /bin/bash

PROJECT_NAME ?= omnistorage
COMPOSE_FILE ?= $(CURDIR)/../deploy/docker/compose/runtime.yml
COMPOSE := docker compose -p $(PROJECT_NAME) -f $(COMPOSE_FILE)
BUILD_IMAGE ?= omnistorage-build:local

.PHONY: build unit integration integration-omnistore integration-node-launcher integration-juicefs robustness robustness-mutable robustness-immutable performance performance-rados

build:
	@if docker image inspect "$(BUILD_IMAGE)" >/dev/null 2>&1; then \
		echo "[build] reusing $(BUILD_IMAGE)"; \
	else \
		$(COMPOSE) build omnistore-build build; \
	fi
	@$(COMPOSE) run --rm --no-deps omnistore-build

unit:
	@$(MAKE) build
	@$(COMPOSE) run --rm --no-deps build bash -lc '\
		set -euo pipefail; \
		test_dir=/workspace/OmniChunkStore/build/src/chunkserver/tests; \
		for test_binary in test_raft_core test_raft_log_trim test_itos test_md5 test_overload test_units test_varint test_pg_boundary test_immutable test_monitor_reconnect test_controlplane_view test_flush_batcher test_object_xattr test_object_destroy test_metric_handles test_blob_read test_buffer_pool test_dma_buffer_pool test_rdma_memory_pool test_tcp_server test_tcp_client test_protobuf_frame; do \
			echo "[unit] $${test_binary}"; \
			"$${test_dir}/$${test_binary}"; \
		done; \
		cd /workspace/OmniChunkStore; \
		go test ./cmd/omnistorectl; \
		cd /workspace/OmniChunkStore/src/monitor; \
		go test -vet=off ./config ./observability ./osdmanager ./placement ./coordination ./server; \
		cd /workspace/OmniChunkStore/sdk/go; \
		go test ./...; \
		cd /workspace/OmniChunkStore/tests/robustness; \
		go test ./...'
	@echo "[unit] passed"

integration:
	@$(MAKE) integration-omnistore
	@$(MAKE) integration-juicefs

integration-omnistore:
	@./integration/omnistore/run.sh

integration-node-launcher: build
	@$(COMPOSE) run --rm --no-deps build bash -lc '/workspace/OmniChunkStore/tests/integration/omnistore/cluster/run-node-launcher.sh'

integration-juicefs:
	@./integration/juicefs/run.sh

robustness:
	@./robustness/run.sh

robustness-mutable:
	@./robustness/run.sh mutable

robustness-immutable:
	@./robustness/run.sh immutable

performance:
	@./performance/juicefs/run.sh

performance-rados:
	@./performance/rados/run.sh

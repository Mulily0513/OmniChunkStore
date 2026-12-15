SHELL := /bin/bash

PROJECT_NAME ?= omnistorage
COMPOSE_FILE ?= $(CURDIR)/../deploy/docker/compose/runtime.yml
COMPOSE := docker compose -p $(PROJECT_NAME) -f $(COMPOSE_FILE)
BUILD_IMAGE ?= omnistorage-build:local

.PHONY: build unit integration integration-omnistore integration-node-launcher integration-juicefs integration-juicefs-extended robustness robustness-mutable robustness-immutable performance performance-rados performance-jfs-omni performance-jfs-rados

build:
	@if docker image inspect "$(BUILD_IMAGE)" >/dev/null 2>&1; then \
		echo "[build] reusing $(BUILD_IMAGE)"; \
	else \
		$(COMPOSE) build omnistore-build build; \
	fi
	@$(COMPOSE) run --rm --no-deps omnistore-build

unit: build
	@$(COMPOSE) run --rm --no-deps build bash /workspace/OmniChunkStore/tests/unit.sh

integration:
	@$(MAKE) integration-omnistore
	@$(MAKE) integration-juicefs

integration-omnistore:
	@./integration/omnistore/run.sh

integration-node-launcher: build
	@bash ./lib/with-uring.sh $(COMPOSE) -f infrastructure/common/compose/uring-build.yml run --rm --no-deps build \
		bash -lc '/workspace/OmniChunkStore/tests/integration/omnistore/cluster/run-node-launcher.sh'

JUICEFS_BACKEND ?= both
integration-juicefs:
	@case "$(JUICEFS_BACKEND)" in \
	    tcp-uring) bash ./integration/juicefs/run.sh ;; \
	    rdma-nvme) bash ./integration/juicefs/run-nvme.sh ;; \
	    both) status=0; \
	        bash ./integration/juicefs/run.sh || status=1; \
	        bash ./integration/juicefs/run-nvme.sh || status=1; \
	        exit $$status ;; \
	    *) echo "Unknown JUICEFS_BACKEND: $(JUICEFS_BACKEND)" >&2; exit 2 ;; \
	esac

integration-juicefs-extended:
	@./integration/juicefs/run.sh --extended

robustness:
	@./robustness/run.sh

robustness-mutable:
	@./robustness/run.sh mutable

robustness-immutable:
	@./robustness/run.sh immutable

performance: performance-jfs-omni

performance-rados: performance-jfs-rados

performance-jfs-omni:
	@./performance/juicefs/run.sh

performance-jfs-rados:
	@./performance/rados/run.sh

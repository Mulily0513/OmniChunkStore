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

unit: build
	@$(COMPOSE) run --rm --no-deps build bash /workspace/OmniChunkStore/tests/unit.sh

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

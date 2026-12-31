SHELL := /bin/bash

PROJECT_NAME ?= omnistorage
COMPOSE_FILE ?= $(CURDIR)/../deploy/docker/compose/runtime.yml
COMPOSE := docker compose -p $(PROJECT_NAME) -f $(COMPOSE_FILE)
BUILD_IMAGE ?= omnistorage-build:local

export SUITE ?= all
export BACKEND ?= all
export PROFILE ?= full
export FAULT ?=

.PHONY: build unit integration robustness performance

define build_project
	if docker image inspect "$(BUILD_IMAGE)" >/dev/null 2>&1; then \
		echo "[build] reusing $(BUILD_IMAGE)"; \
	else \
		$(COMPOSE) build omnistore-build build || return $$?; \
	fi; \
	$(COMPOSE) run --rm --no-deps omnistore-build
endef

build:
	@build_project() { $(build_project); }; build_project

define run_suites
run_suites() { \
	local selected="$$1"; shift; \
	local suite failed=(); \
	for suite in "$$@"; do \
		if [[ "$$selected" == all || "$$selected" == "$$suite" ]]; then \
			echo "[$@] $$suite"; \
			run_suite "$$suite" || failed+=("$$suite"); \
		fi; \
	done; \
	if (( $${#failed[@]} )); then \
		echo "[$@] failed: $${failed[*]}" >&2; return 1; \
	fi; \
}
endef

unit:
	@build_project() { $(build_project); }; \
	case "$$SUITE" in \
	    all|runtime|transport|localstore|pg|service) build_project || exit $$? ;; \
	    protocol|go) $(COMPOSE) build build || exit $$? ;; \
	    *) echo "Unknown unit SUITE: $$SUITE" >&2; exit 2 ;; \
	esac; \
	$(COMPOSE) run --rm --no-deps build bash /workspace/OmniChunkStore/tests/unit.sh "$$SUITE"

integration:
	@build_project() { $(build_project); }; \
	case "$$SUITE" in \
	    all|mutable|immutable|node-launcher|localstore-spdk) ;; \
	    *) echo "Unknown integration SUITE: $$SUITE" >&2; exit 2 ;; \
	esac; \
	case "$$BACKEND" in \
	    all|tcp-uring|rdma-nvme) ;; \
	    *) echo "Unknown integration BACKEND: $$BACKEND" >&2; exit 2 ;; \
	esac; \
	if [[ "$$BACKEND" == rdma-nvme && ( "$$SUITE" == node-launcher || "$$SUITE" == localstore-spdk ) ]]; then \
	    echo "$$SUITE is a TCP/uring-specific fixture" >&2; exit 2; \
	fi; \
	run_suite() { \
	    case "$$1" in \
	        mutable|immutable) \
	            local status=0; \
	            if [[ "$$BACKEND" != rdma-nvme ]]; then bash ./lib/run-case.sh integration tcp-uring "$$1" sdk ./integration/run.sh "$$1" || status=1; fi; \
	            if [[ "$$BACKEND" != tcp-uring ]]; then bash ./lib/run-case.sh integration rdma-nvme "$$1" sdk bash ./infrastructure/rdma-nvme/run-native.sh "$$1" || status=1; fi; \
	            return "$$status" ;; \
	        node-launcher|localstore-spdk) \
	            if [[ "$$BACKEND" == rdma-nvme ]]; then return 0; fi; \
	            if [[ -z "$${build_status+x}" ]]; then \
	                build_status=0; \
	                if [[ "$${OMNISTORE_TEST_BUILD:-auto}" != 0 ]]; then build_project || build_status=$$?; fi; \
	            fi; \
	            if (( build_status )); then return "$$build_status"; fi; \
	            case "$$1" in \
	                node-launcher) script=integration/cluster/run-node-launcher.sh ;; \
	                localstore-spdk) script=integration/localstore/smoke.sh ;; \
	            esac; \
	            bash ./lib/with-uring.sh $(COMPOSE) -f infrastructure/common/compose/uring-build.yml run --rm --no-deps \
	                -e OMNISTORE_NODE_TEST_SHARDS build \
	                bash "/workspace/OmniChunkStore/tests/$$script" ;; \
	    esac; \
	}; \
	$(run_suites); \
	run_suites "$$SUITE" mutable immutable node-launcher localstore-spdk

robustness:
	+@bash ./robustness/run-matrix.sh

.PHONY: robustness-control-cases
robustness-control-cases:
	@build_project() { $(build_project); }; \
	status=0; build_status=0; \
	if [[ "$${OMNISTORE_TEST_BUILD:-auto}" != 0 ]]; then \
	    results="$${OMNISTORE_TEST_RESULTS_DIR:-$(CURDIR)/results}"; \
	    mkdir -p "$$results" || exit $$?; \
	    build_log=$$(mktemp "$$results/robustness-control-build.XXXXXX.log") || exit $$?; \
	    build_project >"$$build_log" 2>&1 || build_status=$$?; \
	    cat "$$build_log"; \
	fi; \
	for scenario in $$OMNISTORE_CONTROL_CASES; do \
	    if (( build_status != 0 )); then \
	        bash ./lib/run-case.sh robustness tcp-uring mutable "$$scenario" \
	            bash -c 'printf "ROBUSTNESS_CONTROL_BUILD_FAILED: exit %s; see %s\n" "$$1" "$$2"; exit 1' \
	            _ "$$build_status" "$$build_log" || status=1; \
	        continue; \
	    fi; \
	    case "$$scenario" in \
	        node-launcher) \
	            bash ./lib/run-case.sh robustness tcp-uring mutable "$$scenario" \
	                bash ./lib/with-uring.sh $(COMPOSE) -f infrastructure/common/compose/uring-build.yml run --rm --no-deps \
	                -e "OMNISTORE_NODE_TEST_SHARDS=$${OMNISTORE_NODE_TEST_SHARDS:-2}" build \
	                bash /workspace/OmniChunkStore/tests/integration/cluster/run-node-launcher.sh fault || status=1 ;; \
	        monitor-failover) \
	            bash ./lib/run-case.sh robustness tcp-uring mutable "$$scenario" \
	                bash ./robustness/fault/config-monitor-failover.sh || status=1 ;; \
	        *) echo "unknown robustness control case: $$scenario" >&2; exit 2 ;; \
	    esac; \
	done; \
	exit "$$status"

performance:
	@case "$$SUITE" in \
	    all|immutable) ;; \
	    *) echo "Unknown performance SUITE: $$SUITE" >&2; exit 2 ;; \
	esac; \
	run_suite() { \
	    case "$$1" in \
	        immutable) bash ./performance/immutable/run.sh ;; \
	    esac; \
	}; \
	$(run_suites); \
	run_suites "$$SUITE" immutable

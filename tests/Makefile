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
	                -e "OMNISTORE_NODE_TEST_SHARDS=$${OMNISTORE_NODE_TEST_SHARDS:-1}" build \
	                bash "/workspace/OmniChunkStore/tests/$$script" ;; \
	    esac; \
	}; \
	$(run_suites); \
	run_suites "$$SUITE" mutable immutable node-launcher localstore-spdk

robustness:
	@build_project() { $(build_project); }; \
	run_monitor_failover() { \
	    bash ./lib/run-case.sh robustness tcp-uring mutable monitor-failover bash ./robustness/fault/config-monitor-failover.sh; \
	}; \
	if [[ "$${FAULT:-$${OMNISTORE_ROBUSTNESS_FAULT:-}}" == monitor-failover ]]; then \
	    if [[ "$$BACKEND" != tcp-uring || ( "$$SUITE" != all && "$$SUITE" != mutable ) || ( "$$PROFILE" != full && "$$PROFILE" != smoke ) ]]; then \
	        echo 'monitor-failover requires BACKEND=tcp-uring, SUITE=all or mutable, and PROFILE=smoke or full' >&2; exit 2; \
	    fi; \
	    if [[ "$${OMNISTORE_TEST_BUILD:-auto}" != 0 ]]; then build_project || exit $$?; fi; \
	    run_monitor_failover; exit $$?; \
	fi; \
	status=0; bash ./robustness/run-matrix.sh || status=$$?; \
	if [[ "$$status" != 2 && "$$PROFILE" == full && "$$BACKEND" != rdma-nvme && "$$SUITE" != immutable && \
	      -z "$${FAULT:-$${OMNISTORE_ROBUSTNESS_FAULT:-}}" ]]; then \
	    if [[ "$${OMNISTORE_TEST_BUILD:-auto}" == 0 ]] || build_project; then \
	        bash ./lib/with-uring.sh $(COMPOSE) -f infrastructure/common/compose/uring-build.yml run --rm --no-deps \
	            -e "OMNISTORE_NODE_TEST_SHARDS=$${OMNISTORE_NODE_TEST_SHARDS:-2}" build \
	            bash /workspace/OmniChunkStore/tests/integration/cluster/run-node-launcher.sh fault || status=1; \
	        run_monitor_failover || status=1; \
	    else status=1; fi; \
	fi; \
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

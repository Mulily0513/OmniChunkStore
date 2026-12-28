SHELL := /bin/bash

PROJECT_NAME ?= omnistorage
COMPOSE_FILE ?= $(CURDIR)/../deploy/docker/compose/runtime.yml
COMPOSE := docker compose -p $(PROJECT_NAME) -f $(COMPOSE_FILE)
BUILD_IMAGE ?= omnistorage-build:local

export SUITE ?= all
export BACKEND ?= all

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
	            if [[ "$$BACKEND" != rdma-nvme ]]; then ./integration/run.sh "$$1" || status=1; fi; \
	            if [[ "$$BACKEND" != tcp-uring ]]; then bash ./integration/run-nvme.sh "$$1" || status=1; fi; \
	            return "$$status" ;; \
	        node-launcher|localstore-spdk) \
	            if [[ "$$BACKEND" == rdma-nvme ]]; then return 0; fi; \
	            if [[ -z "$${build_status+x}" ]]; then \
	                build_status=0; build_project || build_status=$$?; \
	            fi; \
	            if (( build_status )); then return "$$build_status"; fi; \
	            case "$$1" in \
	                node-launcher) script=integration/cluster/run-node-launcher.sh ;; \
	                localstore-spdk) script=integration/localstore/smoke.sh ;; \
	            esac; \
	            bash ./lib/with-uring.sh $(COMPOSE) -f infrastructure/common/compose/uring-build.yml run --rm --no-deps build \
	                bash "/workspace/OmniChunkStore/tests/$$script" ;; \
	    esac; \
	}; \
	$(run_suites); \
	run_suites "$$SUITE" mutable immutable node-launcher localstore-spdk

robustness:
	@build_project() { $(build_project); }; \
	case "$$SUITE" in \
	    all|mutable|immutable) ;; \
	    *) echo "Unknown robustness SUITE: $$SUITE" >&2; exit 2 ;; \
	esac; \
	run_suite() { \
	    local status=0; \
	    ./robustness/run.sh "$$1" || status=1; \
	    if [[ "$$1" == mutable && -z "$${OMNISTORE_ROBUSTNESS_FAULT:-}" ]]; then \
	        if build_project; then \
	            bash ./lib/with-uring.sh $(COMPOSE) -f infrastructure/common/compose/uring-build.yml run --rm --no-deps build \
	                bash /workspace/OmniChunkStore/tests/integration/cluster/run-node-launcher.sh fault || status=1; \
	        else status=1; fi; \
	    fi; \
	    if [[ "$$1" == immutable && -z "$${OMNISTORE_ROBUSTNESS_FAULT:-}" ]]; then \
	        ./robustness/immutable/required-replica.sh || status=1; \
	        ./robustness/immutable/capacity.sh || status=1; \
	        bash ./robustness/fault/localstore-recovery.sh || status=1; \
	    fi; \
	    return "$$status"; \
	}; \
	$(run_suites); \
	run_suites "$$SUITE" mutable immutable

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

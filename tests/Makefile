SHELL := /bin/bash

PROJECT_NAME ?= omnistorage
COMPOSE_FILE ?= $(CURDIR)/../deploy/docker/compose/runtime.yml
COMPOSE := docker compose -p $(PROJECT_NAME) -f $(COMPOSE_FILE)
BUILD_IMAGE ?= omnistorage-build:local

export SUITE ?= all
export JUICEFS_BACKEND ?= both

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
	    all|omnistore|node-launcher|localstore-spdk|rdma-nvme|juicefs|juicefs-extended) ;; \
	    *) echo "Unknown integration SUITE: $$SUITE" >&2; exit 2 ;; \
	esac; \
	if [[ "$$SUITE" == all || "$$SUITE" == juicefs ]]; then \
	    case "$$JUICEFS_BACKEND" in \
	        both|tcp-uring|rdma-nvme) ;; \
	        *) echo "Unknown JUICEFS_BACKEND: $$JUICEFS_BACKEND" >&2; exit 2 ;; \
	    esac; \
	fi; \
	run_suite() { \
	    case "$$1" in \
	        omnistore) ./integration/run.sh ;; \
            rdma-nvme) bash ./integration/run-nvme.sh ;; \
	        node-launcher|localstore-spdk) \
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
	        juicefs-tcp-uring) bash ./integration/juicefs/run.sh ;; \
	        juicefs-rdma-nvme) bash ./integration/juicefs/run-nvme.sh ;; \
	        juicefs-extended) bash ./integration/juicefs/run.sh --extended ;; \
	    esac; \
	}; \
	juicefs_suites=(); \
	if [[ "$$JUICEFS_BACKEND" != rdma-nvme ]]; then juicefs_suites+=(juicefs-tcp-uring); fi; \
	if [[ "$$JUICEFS_BACKEND" != tcp-uring ]]; then juicefs_suites+=(juicefs-rdma-nvme); fi; \
	$(run_suites); \
	if [[ "$$SUITE" == juicefs ]]; then \
	    run_suites all "$${juicefs_suites[@]}"; \
	else \
	    run_suites "$$SUITE" omnistore node-launcher localstore-spdk rdma-nvme "$${juicefs_suites[@]}" juicefs-extended; \
	fi

robustness:
	@case "$$SUITE" in \
	    all|mutable|immutable) ;; \
	    *) echo "Unknown robustness SUITE: $$SUITE" >&2; exit 2 ;; \
	esac; \
	run_suite() { ./robustness/run.sh "$$1"; }; \
	$(run_suites); \
	run_suites "$$SUITE" mutable immutable

performance:
	@case "$$SUITE" in \
	    all|immutable|jfs-omni|jfs-rados) ;; \
	    *) echo "Unknown performance SUITE: $$SUITE" >&2; exit 2 ;; \
	esac; \
	run_suite() { \
	    case "$$1" in \
	        immutable) bash ./performance/immutable/run.sh ;; \
	        jfs-omni) ./performance/juicefs/run.sh ;; \
	        jfs-rados) ./performance/rados/run.sh ;; \
	    esac; \
	}; \
	$(run_suites); \
	if [[ "$$SUITE" == all ]]; then run_suites all immutable; else run_suites "$$SUITE" immutable jfs-omni jfs-rados; fi

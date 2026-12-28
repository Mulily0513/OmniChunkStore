#!/usr/bin/env bash
set -Eeuo pipefail

# Safe first storage fault: restart the process while retaining the exact
# Compose-managed data volume. Destructive disk-full and corruption tests will
# be added only with isolated, quota-controlled fixtures.
fault_storage_restart() {
    local service="${1:-omnistore-osd-1}"
    echo "[robustness] graceful restart of ${service}; retaining its data volume"
    fault_process_restart "$service" SIGTERM
}

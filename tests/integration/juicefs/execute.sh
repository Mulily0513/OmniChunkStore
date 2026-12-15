#!/usr/bin/env bash
set -euo pipefail

compose=(docker compose -p "$OMNISTORE_COMPOSE_PROJECT" -f "$OMNISTORE_COMPOSE_FILE")
read -r -a extra_files <<< "$OMNISTORE_COMPOSE_EXTRA_FILES"
for file in "${extra_files[@]}"; do compose+=(-f "$file"); done

"${compose[@]}" run --rm -T --no-deps omnistore-client \
    --monitor "${OMNISTORE_TEST_MONITOR_HOST}:3333" pg list --output json \
    | jq -e '(.pgs["1"].pi // []) as $pgs | ($pgs | length) > 0 and
        all($pgs[]; .mode == 1 and .state == 2 and (.osdid | sort) == [1,2,3])'

"${compose[@]}" run --rm -T --no-deps juicefs-e2e \
    bash /workspace/OmniChunkStore/tests/integration/juicefs/smoke.sh

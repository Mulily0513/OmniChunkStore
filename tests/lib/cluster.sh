#!/usr/bin/env bash
# Copyright (c) 2026 OmniStore contributors.
# omnistore is licensed under Mulan PSL v2.

start_test_cluster() {
    local start_services=(
        omnistore-monitor-1
        omnistore-monitor-2
        omnistore-monitor-3
    )
    if [[ -n "$start_extra_services" ]]; then
        read -r -a extra_start_services <<< "$start_extra_services"
        start_services+=("${extra_start_services[@]}")
    fi

    run_logged start-cluster "${compose_with_profile[@]}" up -d "${start_services[@]}"
    wait_for_services
    run_logged configure-noout configure_noout

    # Start OSDs one by one so each fresh OSD can format its local store,
    # register its UUID with Monitor, receive its logical OSD ID, and become
    # up/in before the next OSD is introduced.
    run_logged start-osd-1 "${compose_with_profile[@]}" up -d --no-deps omnistore-osd-1
    run_logged wait-for-osd-1 wait_for_osd_ready 1

    run_logged start-osd-2 "${compose_with_profile[@]}" up -d --no-deps omnistore-osd-2
    run_logged wait-for-osd-2 wait_for_osd_ready 1 2

    run_logged start-osd-3 "${compose_with_profile[@]}" up -d --no-deps omnistore-osd-3
    run_logged wait-for-osd-ready wait_for_osd_ready 1 2 3

    verify_osd_disk_size
    run_logged create-pool create_test_pool
    run_logged wait-for-active-pg wait_for_active_pg
}

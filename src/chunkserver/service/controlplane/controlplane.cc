// SPDX-License-Identifier: MulanPSL-2.0
#include "service/controlplane/controlplane.h"

void controlplane::post(std::function<void()> work) {
    if (spdk_get_thread() == _owner) return work();
    deliver(std::move(work));
}

void controlplane::deliver(std::function<void()> work) {
    if (_owner) {
        auto delivery = std::make_unique<std::function<void()>>(std::move(work));
        const int rc = spdk_thread_send_msg(_owner, [](void* arg) {
            std::unique_ptr<std::function<void()>> callback(static_cast<std::function<void()>*>(arg));
            (*callback)();
        }, delivery.get());
        if (!rc) {
            delivery.release();
            return;
        }
        work = std::move(*delivery);
    }
    std::lock_guard lock(_delivery_mutex);
    _deliveries.push_back(std::move(work));
}

void controlplane::stop(std::function<void()> done) {
    quiesce();
    for (auto& [_, pg] : _observed_pgs) {
        if (pg.membership && pg.membership->acknowledge) pg.membership->acknowledge(false);
        pg.membership.reset();
    }
    _on_stop = std::move(done);
}

int controlplane::poll() {
    std::deque<std::function<void()>> deliveries;
    {
        std::lock_guard lock(_delivery_mutex);
        deliveries.swap(_deliveries);
    }
    for (auto& work : deliveries) work();
    shutdown_management_if_drained();
    if (_on_stop && !_pg_operations && !_management_opening && !_management_fence_pending &&
        !_management_closing && !_management_server) {
        _owner_poller.unregister_poller();
        std::exchange(_on_stop, {})();
        return SPDK_POLLER_BUSY;
    }
    if (_quiescing || _id < 0 || !_start_assigned_osd) return SPDK_POLLER_IDLE;
    std::exchange(_start_assigned_osd, {})(_id);
    return SPDK_POLLER_BUSY;
}

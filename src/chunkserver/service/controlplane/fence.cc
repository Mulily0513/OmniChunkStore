#include "service/controlplane/controlplane.h"

#include <fcntl.h>
#include <unistd.h>

namespace {
int sync_management_fence(const std::string& path, const std::string& record) {
    const auto directory = path.substr(0, path.rfind('/'));
    const int dir = ::open(directory.c_str(), O_RDONLY | O_DIRECTORY | O_CLOEXEC);
    if (dir < 0) return -errno;

    auto temporary = path + ".XXXXXX";
    const int file = ::mkostemp(temporary.data(), O_CLOEXEC);
    if (file < 0) {
        const int rc = -errno;
        ::close(dir);
        return rc;
    }

    int rc = 0;
    size_t offset = 0;
    while (offset < record.size()) {
        const auto written = ::write(file, record.data() + offset, record.size() - offset);
        if (written < 0 && errno == EINTR) continue;
        if (written <= 0) {
            rc = written < 0 ? -errno : -EIO;
            break;
        }
        offset += written;
    }
    if (!rc && ::fsync(file) < 0) rc = -errno;
    if (::close(file) < 0 && !rc) rc = -errno;
    if (!rc && ::rename(temporary.c_str(), path.c_str()) < 0) rc = -errno;
    if (!rc && ::fsync(dir) < 0) rc = -errno;
    if (rc) ::unlink(temporary.c_str());
    ::close(dir);
    return rc;
}

grpc::Status persist_management_fence(const std::string& path, const msg::InitializeOSDRequest& record,
                                      uint64_t& revision, int& id, bool& uncertain) {
    const auto& fence = record.fence();
    if (!revision) {
        const int file = ::open(path.c_str(), O_RDONLY | O_CLOEXEC | O_NOFOLLOW);
        if (file >= 0) {
            msg::InitializeOSDRequest persisted;
            char data[256];
            ssize_t n;
            do { n = ::read(file, data, sizeof(data)); } while (n < 0 && errno == EINTR);
            const auto closed = ::close(file);
            if (n < 0 || closed < 0)
                return {grpc::StatusCode::UNAVAILABLE, "cannot read durable management fence"};
            if (!n || n == sizeof(data) || !persisted.ParseFromArray(data, n) ||
                persisted.fence().osd_uuid() != fence.osd_uuid() ||
                !persisted.fence().leader_revision() || persisted.osd_id() < 0)
                return {grpc::StatusCode::DATA_LOSS, "invalid durable management fence"};
            revision = persisted.fence().leader_revision();
            id = persisted.osd_id();
        } else if (errno != ENOENT) {
            return {grpc::StatusCode::UNAVAILABLE, "cannot read durable management fence"};
        }
    }

    if (fence.leader_revision() < revision || (id >= 0 && record.osd_id() != id))
        return {grpc::StatusCode::FAILED_PRECONDITION, "stale leader or conflicting OSD ID"};
    if (fence.leader_revision() == revision && !uncertain)
        return grpc::Status::OK;

    if (const auto rc = sync_management_fence(path, record.SerializeAsString())) {
        SPDK_ERRLOG("cannot persist management fence: %d\n", rc);
        // Rename may have succeeded before directory fsync failed. Force a new
        // read and durable write before accepting any further mutation.
        revision = 0;
        id = -1;
        uncertain = true;
        return {grpc::StatusCode::UNAVAILABLE, "cannot persist management fence"};
    }
    revision = fence.leader_revision();
    id = record.osd_id();
    uncertain = false;
    return grpc::Status::OK;
}
}

void controlplane::accept_management_fence(const msg::OSDControlFence& fence, int id, management_done done) {
    if (fence.osd_uuid() != _inventory.uuid() || fence.startup_id() != _inventory.startup_id())
        return done({grpc::StatusCode::FAILED_PRECONDITION, "OSD identity or startup ID mismatch"});
    if (id < 0 || !fence.leader_revision())
        return done({grpc::StatusCode::INVALID_ARGUMENT, "invalid OSD ID or leader revision"});
    if (_management_fence_path.empty())
        return done({grpc::StatusCode::FAILED_PRECONDITION, "durable management fence is unavailable"});
    if (fence.leader_revision() < _management_leader_revision ||
        (_management_osd_id >= 0 && id != _management_osd_id))
        return done({grpc::StatusCode::FAILED_PRECONDITION, "stale leader or conflicting OSD ID"});
    if (_management_fence_pending)
        return done({grpc::StatusCode::RESOURCE_EXHAUSTED, "management fence persistence in progress"});
    if (fence.leader_revision() == _management_leader_revision && !_management_fence_uncertain)
        return done(grpc::Status::OK);

    msg::InitializeOSDRequest record;
    record.mutable_fence()->set_osd_uuid(fence.osd_uuid());
    record.mutable_fence()->set_leader_revision(fence.leader_revision());
    record.set_osd_id(id);
    _management_fence_pending = true;
    if (!launch_management_work([self = shared_from_this(), path = _management_fence_path,
          record = std::move(record), revision = _management_leader_revision,
          osd_id = _management_osd_id, uncertain = _management_fence_uncertain, done]() mutable {
        auto status = persist_management_fence(path, record, revision, osd_id, uncertain);
        self->deliver([self, done = std::move(done), status = std::move(status), revision, osd_id, uncertain]() mutable {
            self->_management_leader_revision = revision;
            self->_management_osd_id = osd_id;
            self->_management_fence_uncertain = uncertain;
            self->_management_fence_pending = false;
            done(std::move(status));
        });
    })) {
        _management_fence_pending = false;
        done({grpc::StatusCode::UNAVAILABLE, "cannot schedule durable management fence"});
    }
}

/* Copyright (c) 2023-2024 ChinaUnicom
 * omnistore is licensed under Mulan PSL v2.
 * You can use this software according to the terms and conditions of the Mulan PSL v2.
 * You may obtain a copy of Mulan PSL v2 at:
 *          http://license.coscl.org.cn/MulanPSL2
 * THIS SOFTWARE IS PROVIDED ON AN "AS IS" BASIS, WITHOUT WARRANTIES OF ANY KIND,
 * EITHER EXPRESS OR IMPLIED, INCLUDING BUT NOT LIMITED TO NON-INFRINGEMENT,
 * MERCHANTABILITY OR FIT FOR A PARTICULAR PURPOSE.
 * See the Mulan PSL v2 for more details.
 */

#include "osd_client.h"

#include <spdk/accel.h>
#include <spdk/bdev.h>
#include <spdk/event.h>
#include <spdk/thread.h>

enum {
    SNAP_WRITE = 1,
    SNAP_READ,
    SNAP_ECHO
};

static const char* g_json_conf{nullptr};
static std::string g_object_name{"snapshot_pg_obj"};
static std::string g_payload{};
static uint32_t g_op_type = SNAP_WRITE;
static uint32_t g_write_count = 64;
static uint32_t g_read_count = 1;
static uint32_t g_object_count = 1;
static uint32_t g_done_count = 0;
static std::unique_ptr<osd_client> g_client;
static bool g_stopping = false;

static void stop_app(int rc)
{
    if (g_stopping) return;
    g_stopping = true;
    g_client->stop([rc] {
        core_sharded::stop_all();
        spdk_app_stop(rc);
    });
}

static void usage()
{
    printf(" -C <osd json config file> path to json config file\n");
    printf(" -I <id>                   initial osd id\n");
    printf(" -o <osd_addr>             initial osd address\n");
    printf(" -t <osd_port>             initial osd port\n");
    printf(" -P <pool_id>              pool id\n");
    printf(" -G <pg_id>                pg id\n");
    printf(" Environment variables:\n");
    printf("   OMNISTORE_PG_OBJECT            target object name, default snapshot_pg_obj\n");
    printf("   OMNISTORE_PG_WRITES            number of writes in write mode, default 64\n");
    printf("   OMNISTORE_PG_READS             concurrent reads in read mode, default 1\n");
    printf("   OMNISTORE_PG_OBJECT_COUNT      distinct suffixed objects in write mode, default 1\n");
    printf("   OMNISTORE_PG_IO_SIZE           payload size in bytes, default 4096\n");
    printf("   OMNISTORE_PG_EXTERNAL_BYTES   use a separate request payload buffer when set\n");
    printf("   OMNISTORE_PG_MODE              write, read or echo, default write\n");
}

static int parse_arg(int ch, char* arg)
{
    switch (ch) {
    case 'C':
        g_json_conf = arg;
        break;
    case 'I':
        global_osd_id = spdk_strtol(arg, 10);
        break;
    case 'o':
        g_osd_addr = arg;
        break;
    case 't':
        g_osd_port = spdk_strtol(arg, 10);
        break;
    case 'P':
        g_pool_id = spdk_strtoll(arg, 10);
        break;
    case 'G':
        g_pg_id = spdk_strtoll(arg, 10);
        break;
    default:
        return -EINVAL;
    }
    return 0;
}

static void issue_next_write(osd_client* cli, server_t* server);

static void on_read_finished(int state, const std::string& data)
{
    if (state != err::E_SUCCESS) {
        SPDK_ERRLOG("read object failed: %s(%d)\n", err::string_status(state), state);
        stop_app(EIO);
        return;
    }

    if (data != g_payload) {
        SPDK_ERRLOG("read verify failed, size %lu expect %lu\n", data.size(), g_payload.size());
        stop_app(EIO);
        return;
    }

    if (++g_done_count != g_read_count) return;
    SPDK_NOTICELOG("snapshot_pg_stress read verify success, object=%s size=%lu reads=%u\n",
      g_object_name.c_str(), data.size(), g_done_count);
    stop_app(0);
}

static void on_write_finished(osd_client* cli, server_t* server, int state)
{
    static unsigned rejected_writes = 0;
    const bool verify_recovery = std::getenv("OMNISTORE_PG_VERIFY_RECOVERY") != nullptr;
    const bool retry_rejected = verify_recovery || std::getenv("OMNISTORE_PG_RETRY_REJECTED") != nullptr;
    if (state != err::E_SUCCESS) {
        if (retry_rejected && state == err::PEER_NOT_CONNECTED && rejected_writes++ < 16) {
            SPDK_NOTICELOG("snapshot_pg_stress retry after transport error, completed=%u\n", g_done_count);
            issue_next_write(cli, server);
            return;
        }
        SPDK_ERRLOG("write object failed: %s(%d)\n", err::string_status(state), state);
        stop_app(EIO);
        return;
    }

    g_done_count++;
    if (verify_recovery && g_done_count == g_write_count) {
        if (rejected_writes == 0) {
            SPDK_ERRLOG("snapshot_pg_stress recovery test did not encounter a transport error\n");
            stop_app(EIO);
            return;
        }
        SPDK_NOTICELOG("snapshot_pg_stress write recovered after %u transport errors\n", rejected_writes);
    }
    if (g_done_count % 10 == 0 || g_done_count == g_write_count) {
        SPDK_NOTICELOG("snapshot_pg_stress write progress %u/%u object=%s pg=%lu.%lu\n",
          g_done_count, g_write_count, g_object_name.c_str(), server->pool_id, server->pg_id);
    }

    if (g_done_count >= g_write_count) {
        SPDK_NOTICELOG("snapshot_pg_stress write finished object=%s pg=%lu.%lu\n",
          g_object_name.c_str(), server->pool_id, server->pg_id);
        stop_app(0);
        return;
    }

    issue_next_write(cli, server);
}

static void issue_next_write(osd_client* cli, server_t* server)
{
    auto object_name = g_object_name;
    if (g_object_count > 1)
        object_name += "-" + std::to_string(g_done_count % g_object_count + 1);
    auto rc = cli->write_object(
      server->pool_id,
      server->pg_id,
      object_name,
      0,
      g_payload,
      [cli, server](int state) {
          on_write_finished(cli, server, state);
      }, std::getenv("OMNISTORE_PG_EXTERNAL_BYTES") != nullptr);
    if (rc != err::E_SUCCESS) {
        SPDK_ERRLOG("write_object submit failed: %s(%d)\n", err::string_status(rc), rc);
        stop_app(EIO);
    }
}

static void snapshot_pg_stress(void* arg1)
{
    server_t* server = (server_t*)arg1;

    SPDK_NOTICELOG("snapshot_pg_stress start, cpu count : %u\n", spdk_env_get_core_count());
    core_sharded::construct(core_sharded::system::begin(), spdk_env_get_core_count(), "snapshot_pg_stress");
    g_client = std::make_unique<osd_client>(server);
    auto* cli = g_client.get();
    auto connect_done = [cli, server](void*, int res) {
        if (res != err::E_SUCCESS) {
            SPDK_ERRLOG("connect failed: %s(%d)\n", err::string_status(res), res);
            stop_app(res);
            return;
        }

        if (g_op_type == SNAP_ECHO) {
            const int rc = cli->echo_payload(server->node_id, g_payload, [](int result) {
                if (!result && !std::getenv("OMNISTORE_PG_VERIFY_UNSENT"))
                    std::puts("RDMA echo payload verified");
                stop_app(result);
            });
            if (rc) stop_app(rc);
            return;
        }

        auto op = [cli, server]() {
            if (g_op_type == SNAP_WRITE) {
                issue_next_write(cli, server);
            } else for (uint32_t read = 0; read < g_read_count && !g_stopping; ++read) {
                auto rc = cli->read_object(
                  server->pool_id,
                  server->pg_id,
                  g_object_name,
                  0,
                  g_payload.size(),
                  [](int state, const std::string& data) {
                      on_read_finished(state, data);
                  });
                if (rc != err::E_SUCCESS) {
                    SPDK_ERRLOG("read_object submit failed: %s(%d)\n", err::string_status(rc), rc);
                    stop_app(EIO);
                }
            }
        };
        cli->get_leader(server->node_id, server->pool_id, server->pg_id, op);
    };

    cli->create_connect(server->osd_addr, server->osd_port, server->node_id, std::move(connect_done));
}

int main(int argc, char* argv[])
{
    spdk_app_opts opts = {};
    server_t server = {};
    int rc;

    spdk_app_opts_init(&opts, sizeof(opts));
    opts.name = "snapshot_pg_stress";
    opts.num_entries = 0;

    if ((rc = spdk_app_parse_args(argc, argv, &opts, "C:I:o:t:P:G:", NULL,
                                  parse_arg, usage)) != SPDK_APP_PARSE_ARGS_SUCCESS) {
        return rc;
    }

    spdk_iobuf_opts iobuf_opts{};
    spdk_iobuf_get_opts(&iobuf_opts, sizeof(iobuf_opts));
    iobuf_opts.small_pool_count = 64;
    iobuf_opts.large_pool_count = 8;
    spdk_iobuf_set_opts(&iobuf_opts);

    spdk_bdev_opts bdev_opts{};
    spdk_bdev_get_opts(&bdev_opts, sizeof(bdev_opts));
    bdev_opts.iobuf_small_cache_size = 0;
    bdev_opts.iobuf_large_cache_size = 0;
    spdk_bdev_set_opts(&bdev_opts);

    spdk_accel_opts accel_opts{};
    spdk_accel_get_opts(&accel_opts, sizeof(accel_opts));
    accel_opts.small_cache_size = 0;
    accel_opts.large_cache_size = 0;
    spdk_accel_set_opts(&accel_opts);

    if (const char* obj = std::getenv("OMNISTORE_PG_OBJECT")) {
        g_object_name = obj;
    }
    if (const char* writes = std::getenv("OMNISTORE_PG_WRITES")) {
        g_write_count = spdk_strtol(writes, 10);
    }
    if (const char* reads = std::getenv("OMNISTORE_PG_READS")) {
        const auto parsed = spdk_strtol(reads, 10);
        if (parsed < 1 || parsed > 64) return -EINVAL;
        g_read_count = static_cast<uint32_t>(parsed);
    }
    if (const char* count = std::getenv("OMNISTORE_PG_OBJECT_COUNT")) {
        const auto parsed = spdk_strtol(count, 10);
        if (parsed <= 0 || static_cast<unsigned long>(parsed) > g_write_count)
            return -EINVAL;
        g_object_count = static_cast<uint32_t>(parsed);
    }
    if (const char* size = std::getenv("OMNISTORE_PG_IO_SIZE")) {
        g_payload.assign(spdk_strtol(size, 10), 0x5a);
    }
    if (const char* mode = std::getenv("OMNISTORE_PG_MODE")) {
        if (!strcmp(mode, "write")) {
            g_op_type = SNAP_WRITE;
        } else if (!strcmp(mode, "read")) {
            g_op_type = SNAP_READ;
        } else if (!strcmp(mode, "echo")) {
            g_op_type = SNAP_ECHO;
        } else {
            return -EINVAL;
        }
    }

    server.node_id = global_osd_id;
    server.osd_addr = g_osd_addr;
    server.osd_port = g_osd_port;
    server.pool_id = g_pool_id;
    server.pg_id = g_pg_id;

    if (g_payload.empty()) {
        g_payload.assign(4096, 0x5a);
    }

    boost::property_tree::read_json(std::string(g_json_conf), server.pt);
    rc = spdk_app_start(&opts, snapshot_pg_stress, &server);
    g_client.reset();
    spdk_app_fini();
    return rc;
}

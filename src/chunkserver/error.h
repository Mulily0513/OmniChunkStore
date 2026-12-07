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
#pragma once

#include <cerrno>
#include <cstring>
namespace err {

/*
 1 - 133是errno.h中的错误码
 自己定义的从135开始
*/
enum {
    E_SUCCESS = 0,

    PG_NOT_LEADER = -135,
    PG_LEADER_UNAVAILABLE = -143,
    PG_NOT_FOUND  = -144,
    PG_SHUTDOWN = -146,
    PEER_NOT_CONNECTED = -147,
    PG_DELETED = -148,
    OSD_DOWN = -149,
    OSD_STARTING = -150,
    PG_NODE_NOT_FOUND = -151,
    PG_INITIALIZING = -152,
    PG_MEMBERSHIP_CHANGING = -153,
    OSD_NOT_REGISTERED = -156,
    OSD_ID_CONFLICT = -157,
    OSD_ADDRESS_INVALID = -158,
    OSD_UPDATE_STATE_FAILED = -159,
    OSD_INVALID_CORE_COUNT = -160,
    OSD_BLOBSTORE_UNINITIALIZED = -161,
    POOL_NOT_FOUND  = -162,

    PG_OPERATION_FAILED = -199,
};

[[nodiscard]] inline const char *string_status(int code) noexcept{
    switch (code) {
    case E_SUCCESS:
        return "success";
    case PG_NOT_LEADER:
        return "the osd is not the leader of the pg";
    case PG_LEADER_UNAVAILABLE:
        return "No leader found";
    case PG_NOT_FOUND:
        return "no pg found";
    case PG_SHUTDOWN:
        return "pg is shutdown";
    case PEER_NOT_CONNECTED:
        return "No network connection was created";
    case PG_DELETED:
        return "pg is deleted";
    case OSD_DOWN:
        return "osd is down";
    case OSD_STARTING:
        return "osd is initializing";
    case PG_NODE_NOT_FOUND:
        return "node not found";
    case PG_INITIALIZING:
        return "pg is initializing";
    case PG_MEMBERSHIP_CHANGING:
        return "the membership of pg is changing";
    case OSD_NOT_REGISTERED:
        return "The osd does not exist in the osdmap of the monitor";
    case OSD_ID_CONFLICT:
        return "The osd has been started.";
    case OSD_ADDRESS_INVALID:
        return "The address of osd is invalid.";
    case OSD_UPDATE_STATE_FAILED:
        return "update osd state failed.";
    case OSD_INVALID_CORE_COUNT:
        return "wrong core number.";
    case OSD_BLOBSTORE_UNINITIALIZED:
        return "blobstore has not been initialized";
    case PG_OPERATION_FAILED:
        return "pg operation failed";
    case POOL_NOT_FOUND:
        return "pool does not exist.";
    default:
        return code < 0 && code >= -133 ? std::strerror(-code) : "unknown errno";
    }
}

}
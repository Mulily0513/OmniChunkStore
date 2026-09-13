/* Copyright (c) 2023-2024 ChinaUnicom
 * omnistore is licensed under Mulan PSL v2.
 * You can use this software according to the terms and conditions of the Mulan PSL v2.
 * You may obtain a copy of the Mulan PSL v2 at:
 *          http://license.coscl.org.cn/MulanPSL2
 * THIS SOFTWARE IS PROVIDED ON AN "AS IS" BASIS, WITHOUT WARRANTIES OF ANY KIND,
 * EITHER EXPRESS OR IMPLIED, INCLUDING BUT NOT LIMITED TO NON-INFRINGEMENT,
 * MERCHANTABILITY OR FIT FOR A PARTICULAR PURPOSE.
 * See the Mulan PSL v2 for more details.
 */
package osdmanager

type ERRNUM int32

const (
	SUCCESS                     ERRNUM = 0
	OSD_ERR_NOT_APPLY                  = -156
	OSD_ERR_ID_CONFLICT                = -157
	OSD_ERR_ADDRESS_INVALID            = -158
	OSD_ERR_UPDATE_STATE_FAILED        = -159
	OSD_ERR_CORE_NUM                   = -160
)

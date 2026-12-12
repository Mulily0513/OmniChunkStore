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
package placement

type PGSTATE uint64

/*
 * PgCreating：PG 正在创建。
 * PgActive：全部副本符合对应模式的健康条件。
 * PgUndersize：Mutable 仍有在线多数；Immutable 有 1–2 个 up 且 in 的副本可尝试读取，但无法完成三副本写入。
 * PgDown：Mutable 没有在线多数；Immutable 没有 up 且 in 的副本。
 * PgRemapped：Mutable PG 正在变更成员。
 */
const (
	PgCreating  = 1 << 0
	PgActive    = 1 << 1
	PgUndersize = 1 << 2
	PgDown      = 1 << 3
	PgRemapped  = 1 << 4
)

func PgStateStr(state PGSTATE) string {
	switch state {
	case PgCreating:
		return "creating"
	case PgActive:
		return "active"
	case PgUndersize:
		return "undersize"
	case PgDown:
		return "down"
	case PgRemapped:
		return "remapped"
	case PgCreating | PgUndersize:
		return "creating+undersize"
	case PgCreating | PgDown:
		return "creating+down"
	case PgUndersize | PgRemapped:
		return "undersize+remapped"
	case PgDown | PgRemapped:
		return "down+remapped"
	default:
		return "unknown"
	}
}

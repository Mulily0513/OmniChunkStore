/* Copyright (c) 2023-2024 ChinaUnicom
 * omnistore is licensed under Mulan PSL v2.
 */
package main

import (
	"context"
	"fmt"
	"math"
	msg "monitor/transport/protocol/generated"
	"sort"
	"strconv"
)

type ResponseChanData struct {
	uuid  string
	osdid int32
}

func arrayToStr(array []int32) string {
	str := "["
	for i, value := range array {
		if i != 0 {
			str += ","
		}
		str += strconv.FormatInt(int64(value), 10)
	}
	return str + "]"
}

func byOsdid(osds []*msg.OsdDynamicInfo) func(int, int) bool {
	return func(i, j int) bool {
		return osds[i].GetOsdid() < osds[j].GetOsdid()
	}
}

func byPgid(pgs []*msg.PGInfo) func(int, int) bool {
	return func(i, j int) bool {
		return pgs[i].GetPgid() < pgs[j].GetPgid()
	}
}

func printPgOsdInfo(pools *map[int32]*msg.PgOsdInfos) {
	osdCoreNum := make(map[int32]map[uint32]int)
	for _, pgOsdInfos := range *pools {
		for _, pgInfo := range pgOsdInfos.Pgs {
			for _, osdID := range pgInfo.GetOsdid() {
				coreID := pgInfo.GetCoreindex()
				if _, ok := osdCoreNum[osdID]; !ok {
					osdCoreNum[osdID] = make(map[uint32]int)
				}
				osdCoreNum[osdID][coreID]++
			}
		}
	}

	osdIDs := make([]int32, 0, len(osdCoreNum))
	for osdID := range osdCoreNum {
		osdIDs = append(osdIDs, osdID)
	}
	sort.Slice(osdIDs, func(i, j int) bool { return osdIDs[i] < osdIDs[j] })

	fmt.Printf("%-10v   %-10v   %-10v    \r\n", "OSDID", "CORE", "PGNUM")
	for _, osdID := range osdIDs {
		for coreID, count := range osdCoreNum[osdID] {
			fmt.Printf("%-10v   %-10v   %-10v    \r\n", osdID, coreID, count)
		}
	}
}

func clientHandleResponses(ctx context.Context, responses <-chan *msg.Response, errors <-chan error, stopChan chan<- struct{}, responseChan chan<- ResponseChanData) {
	appliedOsdCounter := 0
	bootedOsdCounter := 0

	for {
		select {
		case <-ctx.Done():
			return
		case err := <-errors:
			if err != nil {
				fmt.Printf("Monitor gRPC request failed: %v\n", err)
			}
			stopChan <- struct{}{}
			return
		case resp := <-responses:
			if resp == nil {
				fmt.Println("Monitor returned an empty response")
				stopChan <- struct{}{}
				return
			}

			switch payload := resp.Union.(type) {
			case *msg.Response_ApplyIdResponse:
				osdID := payload.ApplyIdResponse.GetId()
				uuid := payload.ApplyIdResponse.GetUuid()
				errorCode := payload.ApplyIdResponse.GetErrorcode()
				if errorCode != msg.ApplyIDErrorCode_ApplyIdOk {
					errMsg := "unknown error"
					switch errorCode {
					case msg.ApplyIDErrorCode_InternalError:
						errMsg = "internal error"
					case msg.ApplyIDErrorCode_InvalidUUid:
						errMsg = "uuid is not valid"
					case msg.ApplyIDErrorCode_UuidAlreadyExists:
						errMsg = "uuid already exists"
					}
					fmt.Printf("uuid %s apply osd id failed, error is %s\r\n", uuid, errMsg)
				} else {
					fmt.Printf("%d\n", osdID)
				}

				if *fakeOsdCount == 0 {
					stopChan <- struct{}{}
					return
				}
				appliedOsdCounter++
				responseChan <- ResponseChanData{uuid: uuid, osdid: osdID}

			case *msg.Response_BootResponse:
				fmt.Printf("Received BootResponse, result is %d\r\n", payload.BootResponse.GetResult())
				if *fakeOsdCount == 0 {
					stopChan <- struct{}{}
					return
				}
				bootedOsdCounter++
				if bootedOsdCounter == *fakeOsdCount {
					stopChan <- struct{}{}
					return
				}

			case *msg.Response_OsdStopResponse:
				fmt.Printf("Received OsdStopResponse, ok is %v\r\n", payload.OsdStopResponse.GetOk())
				stopChan <- struct{}{}
				return

			case *msg.Response_CreatePoolResponse:
				poolID := payload.CreatePoolResponse.GetPoolid()
				errorCode := payload.CreatePoolResponse.GetErrorcode()
				if errorCode == msg.CreatePoolErrorCode_createPoolOk {
					fmt.Printf("pool %s created, pool is %d\r\n", *poolname, poolID)
				} else {
					errMsg := "unknown error"
					switch errorCode {
					case msg.CreatePoolErrorCode_poolNameExists:
						errMsg = "pool already exists"
					case msg.CreatePoolErrorCode_failureDomainNeedNotSatisfied:
						errMsg = "failure domain need not satisfied"
					case msg.CreatePoolErrorCode_internalError:
						errMsg = "internal error"
					case msg.CreatePoolErrorCode_noEnoughOsd:
						errMsg = "no enough osd to create pool(form quorum)"
					}
					fmt.Printf("pool %s creation failed, error is %s\r\n", *poolname, errMsg)
				}
				stopChan <- struct{}{}
				return

			case *msg.Response_DeletePoolResponse:
				if payload.DeletePoolResponse.GetOk() {
					fmt.Printf("pool %s deleted\r\n", *poolname)
				}
				stopChan <- struct{}{}
				return

			case *msg.Response_ListPoolsResponse:
				pools := payload.ListPoolsResponse.GetPi()
				if len(pools) == 0 {
					fmt.Printf("pools: no pools\r\n")
				}
				fmt.Printf("pools: \r\n")
				for _, pool := range pools {
					fmt.Printf("poolid: %d, name: %s, pgcount: %d, pgsize: %d, root: %s\r\n", pool.Poolid, pool.Name, pool.Pgcount, pool.Pgsize, pool.Root)
				}
				stopChan <- struct{}{}
				return

			case *msg.Response_HeartbeatResponse:
				fmt.Printf("Received HeartbeatResponse, it is ok ? %t \r\n", payload.HeartbeatResponse.GetOk())

			case *msg.Response_GetPgmapResponse:
				handlePgMapResponse(payload.GetPgmapResponse)
				if *op == "watchpgmap" {
					continue
				}
				printPGMapDetails()
				stopChan <- struct{}{}
				return

			case *msg.Response_GetOsdmapResponse:
				handleOsdMapResponse(payload.GetOsdmapResponse)
				if *op == "watchosdmap" {
					continue
				}
				printOSDMapDetails()
				stopChan <- struct{}{}
				return

			case *msg.Response_GetClusterMapResponse:
				handleClusterMapResponse(payload.GetClusterMapResponse)
				if *op == "watchclustermap" {
					continue
				}
				printClusterMapDetails()
				stopChan <- struct{}{}
				return

			case *msg.Response_OsdOutResponse:
				fmt.Printf("Received OsdOutResponse, ok is %v\r\n", payload.OsdOutResponse.GetOk())
				stopChan <- struct{}{}
				return

			case *msg.Response_OsdInResponse:
				fmt.Printf("Received OsdInResponse, ok is %v\r\n", payload.OsdInResponse.GetOk())
				stopChan <- struct{}{}
				return

			case *msg.Response_NoReblanceResponse:
				fmt.Printf("Received NoReblanceResponse, ok is %v\r\n", payload.NoReblanceResponse.GetOk())
				stopChan <- struct{}{}
				return

			case *msg.Response_NoOutResponse:
				fmt.Printf("Received NoOutResponse, ok is %v\r\n", payload.NoOutResponse.GetOk())
				stopChan <- struct{}{}
				return

			case *msg.Response_GetClusterStatusResponse:
				printClusterStatus(payload.GetClusterStatusResponse)
				stopChan <- struct{}{}
				return

			case *msg.Response_OsdConfigResponse:
				fmt.Println(payload.OsdConfigResponse.GetConfig())
				stopChan <- struct{}{}
				return

			case *msg.Response_PgOsdInfoResponse:
				poolMap := *payload.PgOsdInfoResponse
				if len(poolMap.Pools) != 0 {
					printPgOsdInfo(&poolMap.Pools)
				}
				stopChan <- struct{}{}
				return

			default:
				fmt.Printf("Unknown message type %v\r\n", payload)
			}
		}
	}
}

func handlePgMapResponse(pgMap *msg.GetPgMapResponse) {
	if len(pgMap.PoolidPgmapversion) == 0 {
		fmt.Printf("no pools created yet\r\n")
		return
	}
	for poolID, errorCode := range pgMap.GetErrorcode() {
		switch errorCode {
		case msg.GetPgMapErrorCode_pgMapGetOk:
			mypgmap[poolID] = pgMap.GetPgs()[poolID]
			poolpgmapversion[poolID] = pgMap.PoolidPgmapversion[poolID]
		case msg.GetPgMapErrorCode_PgMapSameVersion:
		default:
			fmt.Printf("pgmap for pool %d is errorcode is %d\r\n", poolID, errorCode)
		}
	}
}

func printPGMapDetails() {
	poolIDs := make([]int32, 0, len(mypgmap))
	for poolID := range mypgmap {
		poolIDs = append(poolIDs, poolID)
	}
	sort.Slice(poolIDs, func(i, j int) bool { return poolIDs[i] < poolIDs[j] })
	fmt.Printf("%-10v   %-25v   %-10v   %-25v    %-10v   %-25v   \r\n", "PGID", "STATE", "CORE", "OSDLIST", "NEWCORE", "NEWOSDLIST")
	for _, poolID := range poolIDs {
		pgs := mypgmap[poolID]
		sort.Slice(pgs.Pi, byPgid(pgs.Pi))
		for _, pg := range pgs.Pi {
			pgID := strconv.FormatInt(int64(poolID), 10) + "." + strconv.FormatInt(int64(pg.GetPgid()), 10)
			newCoreIndex := ""
			if pg.GetNewcoreindex() < math.MaxUint32 {
				newCoreIndex = strconv.FormatInt(int64(pg.GetNewcoreindex()), 10)
			}
			fmt.Printf("%-10v   %-25v   %-10v   %-25v    %-10v   %-25v   \r\n", pgID,
				pgStateName(pg.GetState()), pg.GetCoreindex(), arrayToStr(pg.GetOsdid()), newCoreIndex, arrayToStr(pg.GetNewosdid()))
		}
	}
}

func handleOsdMapResponse(osdMap *msg.GetOsdMapResponse) {
	if osdMap.GetErrorcode() != msg.OsdMapErrorCode_ok {
		fmt.Printf("osdmap errorcode is %d\r\n", osdMap.GetErrorcode())
		return
	}
	if osdmapversion < osdMap.GetOsdmapversion() {
		osdmapversion = osdMap.GetOsdmapversion()
		myosdmap = osdMap.GetOsds()
	}
}

func printOSDMapDetails() {
	sort.Slice(myosdmap, byOsdid(myosdmap))
	if *detail {
		fmt.Printf("%-10v   %-20v   %-10v    %-10v   %-10v   %-10v   %-10v \r\n", "OSDID", "ADDRESS", "CORE", "SHARD_ID", "Port", "STATUS-UP", "STATUS-IN")
		for _, osd := range myosdmap {
			up, in := "up", "in"
			if !osd.GetIsup() {
				up = "down"
			}
			if !osd.GetIsin() {
				in = "out"
			}
			keys := make([]int, 0, len(osd.GetShardedPorts()))
			for shardID := range osd.GetShardedPorts() {
				keys = append(keys, int(shardID))
			}
			sort.Ints(keys)
			for _, key := range keys {
				port := osd.GetShardedPorts()[uint32(key)]
				fmt.Printf("%-10v   %-20v   %-10v    %-10v   %-10v   %-10v   %-10v \r\n", osd.GetOsdid(), osd.GetAddress(), port.Coreid, key, port.Port, up, in)
			}
		}
		return
	}

	fmt.Printf("%-10v   %-20v   %-10v    %-10v \r\n", "OSDID", "ADDRESS", "STATUS-UP", "STATUS-IN")
	for _, osd := range myosdmap {
		up, in := "up", "in"
		if !osd.GetIsup() {
			up = "down"
		}
		if !osd.GetIsin() {
			in = "out"
		}
		fmt.Printf("%-10v   %-20v   %-10v    %-10v \r\n", osd.GetOsdid(), osd.GetAddress(), up, in)
	}
}

func handleClusterMapResponse(clusterMap *msg.GetClusterMapResponse) {
	om := *clusterMap.GetGomResponse()
	pgMapVersion := clusterMap.GpmResponse.GetPoolidPgmapversion()
	pgMapErrors := clusterMap.GpmResponse.GetErrorcode()
	pgs := clusterMap.GetGpmResponse().GetPgs()

	handleOsdMapResponse(&om)
	if len(pgMapVersion) == 0 {
		fmt.Printf("no pools created yet\r\n")
	} else {
		for poolID, errorCode := range pgMapErrors {
			if errorCode == msg.GetPgMapErrorCode_pgMapGetOk {
				for _, poolPGs := range pgs {
					mypgmap[poolID] = poolPGs
					poolpgmapversion[poolID] = pgMapVersion[poolID]
				}
			} else if errorCode != msg.GetPgMapErrorCode_PgMapSameVersion {
				fmt.Printf("pgmap for pool %d is errorcode is %d\r\n", poolID, errorCode)
			}
		}
	}
}

func printClusterMapDetails() {
	for _, osd := range myosdmap {
		fmt.Printf("osd info %v\r\n", osd)
	}
	for poolID, pgs := range mypgmap {
		for _, pg := range pgs.Pi {
			fmt.Printf("pool is %d, pg is %d, osds are %v \r\n", poolID, pg.GetPgid(), pg.GetOsdid())
		}
	}
}

func printClusterStatus(status *msg.GetClusterStatusResponse) {
	clusterState := status.GetClusterState()
	monNames := status.GetMonName()
	fmt.Printf("  cluster:\r\n")
	var flags string
	if clusterState.NoReblance {
		flags = "noReblance"
	}
	if clusterState.NoOut {
		if flags != "" {
			flags += ","
		}
		flags += "noOut "
	}
	if flags != "" {
		fmt.Printf("    %v flags set \r\n", flags)
	}

	fmt.Printf("\n  services:\r\n")
	fmt.Printf("    mon: %d mons, %s\r\n", len(monNames), joinStrings(monNames))
	fmt.Printf("    osd: %d osds: %d up, %d in \r\n", status.GetOsdNum(), status.GetUpOsdNum(), status.GetInOsdNum())
	fmt.Printf("\n  data:\r\n")
	fmt.Printf("    pools  : %d pools, %d pgs\n", status.GetPoolNum(), status.GetPgNum())
	fmt.Printf("    objects: %d objects \n", status.GetObjectNum())

	pgState := status.GetPgState()
	if status.GetPgNum() > 0 {
		fmt.Printf("    pgs    : \n")
		printPGState("creating", pgState.CreatingNum)
		printPGState("active", pgState.ActiveNum)
		printPGState("undersize", pgState.UndersizeNum)
		printPGState("down", pgState.DownNum)
		printPGState("remap", pgState.RemapNum)
		printPGState("creating + undersize", pgState.CreatingUndersizeNum)
		printPGState("creating + down", pgState.CreatingDownNum)
		printPGState("undersize + remap", pgState.UndersizeRemapNum)
		printPGState("down + remap", pgState.DownRemapNum)
	}
	fmt.Printf("\n")
	printLegacyStatistics(status)
}

func joinStrings(values []string) string {
	result := ""
	for i, value := range values {
		if i != 0 {
			result += ","
		}
		result += value
	}
	return result
}

func printPGState(name string, count int32) {
	if count > 0 {
		fmt.Printf("      %d  %s\n", count, name)
	}
}

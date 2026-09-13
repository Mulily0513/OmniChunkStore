/* Copyright (c) 2023-2024 ChinaUnicom
 * omnistore is licensed under Mulan PSL v2.
 */
package main

import (
	"fmt"
	msg "monitor/transport/protocol/generated"
	"time"
)

func clientSendGetClusterMapRequest(conn monitorRequestSender, isWatch bool) {
	watchTicker := time.NewTicker(time.Second)
	defer watchTicker.Stop()

	for range watchTicker.C {
		request := &msg.Request{
			Union: &msg.Request_GetClusterMapRequest{
				GetClusterMapRequest: &msg.GetClusterMapRequest{
					GpmRequest: &msg.GetPgMapRequest{PoolVersions: make(map[int32]int64)},
					GomRequest: &msg.GetOsdMapRequest{
						Osdid:          int32(*osdid),
						Currentversion: *version,
					},
				},
			},
		}

		if err := sendClientReqeust(request, conn); err != nil || !isWatch {
			return
		}
	}
}

func clientWatchOsdMapRequest(conn monitorRequestSender) {
	watchTicker := time.NewTicker(5 * time.Second)
	defer watchTicker.Stop()

	for range watchTicker.C {
		request := &msg.Request{
			Union: &msg.Request_GetOsdmapRequest{
				GetOsdmapRequest: &msg.GetOsdMapRequest{
					Osdid:          int32(*osdid),
					Currentversion: osdmapversion,
				},
			},
		}
		sendClientReqeust(request, conn)
	}
}

func clientWatchPgMapRequest(conn monitorRequestSender) {
	watchTicker := time.NewTicker(5 * time.Second)
	defer watchTicker.Stop()

	for range watchTicker.C {
		request := &msg.Request{
			Union: &msg.Request_GetPgmapRequest{
				GetPgmapRequest: &msg.GetPgMapRequest{PoolVersions: nil},
			},
		}
		sendClientReqeust(request, conn)
	}
}

func printOsdMap() {
	ticker := time.NewTicker(5 * time.Second)
	defer ticker.Stop()

	for range ticker.C {
		fmt.Printf("osdmap version is %d\r\n", osdmapversion)
		for _, osd := range myosdmap {
			fmt.Printf("osd info %v\r\n", osd)
		}
	}
}

func printPgMap() {
	ticker := time.NewTicker(2 * time.Second)
	defer ticker.Stop()

	for range ticker.C {
		for poolID, pgs := range mypgmap {
			fmt.Printf("pool %d: \r\n", poolID)
			for _, pg := range pgs.Pi {
				fmt.Printf("pg %d, osds are %v \r\n", pg.GetPgid(), pg.GetOsdid())
			}
			fmt.Println("----------------------------------------------------------------------------")
		}
	}
}

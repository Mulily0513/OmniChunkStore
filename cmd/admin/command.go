/* Copyright (c) 2023-2024 ChinaUnicom
 * omnistore is licensed under Mulan PSL v2.
 */
package main

import (
	"context"
	"flag"
	"log"
	"monitor/config"
	msg "monitor/transport/protocol/generated"
	"net"
	"strconv"
	"time"

	"github.com/google/uuid"
)

var (
	poolname      *string
	op            *string
	port          *int
	size          *int
	pgsize        *int
	pgcount       *int
	address       *string
	failureDomain *string
	hostname      *string
	uid           *string
	osdid         *int
	fakeOsdCount  *int
	fakeHostCount *int
	version       *int64
	unset         *string
	set           *string
	detail        *bool

	osdmapversion    int64
	myosdmap         []*msg.OsdDynamicInfo
	mypgmap          map[int32]*msg.PGInfos
	poolpgmapversion map[int32]int64
)

func Run(args []string) {
	ops := [...]string{"watchclustermap", "getclustermap", "fakeapplyid", "fakebootosd", "fakestartcluster",
		"createpool", "deletepool", "listpools", "getosdmap", "getpgmap", "watchosdmap", "watchpgmap", "fakestoposd",
		"outosd", "inosd", "status", "showconfig", "getpgosds"}
	supportedOp := "supported: "
	for i := 0; i < len(ops); i++ {
		if i == 0 {
			supportedOp += ops[i]
		} else {
			supportedOp += ", " + ops[i]
		}
	}

    fs := flag.NewFlagSet("admin", flag.ContinueOnError)
	op = fs.String("op", "", supportedOp)
	set = fs.String("set", "", "supported: noReblance, noout")
	unset = fs.String("unset", "", "supported: noReblance, noout")

	poolname = fs.String("poolname", "", "pool name you want to get")
	poolid := fs.Int("poolid", 0, "pool id you want to get")
	osdid = fs.Int("osdid", 0, "osd id to boot")
	port = fs.Int("port", 0, "port of this osd")
	pgcount = fs.Int("pgcount", 0, "pgcount of this pool")
	hostname = fs.String("hostname", "localhost", "hostname of this osd")
	address = fs.String("address", "127.0.0.1", "address of this osd")
	failureDomain = fs.String("failure_domain", "osd", "failure domain of this pool")
	size = fs.Int("size", 0, "size of this osd")
	pgsize = fs.Int("pgsize", 3, "pg size of this pool")
	uid = fs.String("uuid", "", "uuid of this osd")
	fakeOsdCount = fs.Int("osdcount", 0, "count of osds in the cluster")
	fakeHostCount = fs.Int("hostcount", 0, "count of hosts in the cluster")
	version = fs.Int64("version", -1, "our current version ")
	detail = fs.Bool("detail", false, "print detail information")
	configPath := fs.String("conf", "/etc/omnistore/omnistore.json", "path of the config file")
	if err := fs.Parse(args); err != nil {
		return
	}
	config.SetupConfig(*configPath, "fbclient")

	findOp := false
	for i := 0; i < len(ops); i++ {
		if *op == ops[i] {
			findOp = true
			break
		}
	}
	if !findOp && *set != "noReblance" && *set != "noout" && *unset != "noReblance" && *unset != "noout" {
		log.Fatal("unsupported operation")
	}

	// Try the configured Monitor endpoints until the active leader is found.
	monitorHosts := make([]string, 0, len(config.CONFIG.MonHost)+1)
	if config.CONFIG.Address != "" {
		monitorHosts = append(monitorHosts, config.CONFIG.Address)
	}
	monitorHosts = append(monitorHosts, config.CONFIG.MonHost...)

	var conn *grpcMonitorClient
	var err error
	seenHosts := make(map[string]struct{}, len(monitorHosts))
	for _, host := range monitorHosts {
		if host == "" {
			continue
		}
		if _, exists := seenHosts[host]; exists {
			continue
		}
		seenHosts[host] = struct{}{}

		monitorEndpoint := net.JoinHostPort(host, strconv.Itoa(config.CONFIG.Port))
		conn, err = newGRPCMonitorClient(context.Background(), monitorEndpoint, 2*time.Second)
		if err == nil {
			break
		}
	}

	if err != nil || conn == nil {
		log.Fatal("Error connecting to monitor cluster:", err)
	}
	defer conn.Close()

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	stopChan := make(chan struct{})
	responseChan := make(chan ResponseChanData)

	switch *op {
	case "fakestartcluster":
		if *fakeOsdCount == 0 || *fakeHostCount == 0 {
			log.Fatal("must provide osd count and host count")
		}
		go clientSendApplyIDRequest(conn, *uid, *fakeOsdCount)
		go clientSendBootRequest(conn, *fakeHostCount, responseChan)
	case "fakeapplyid":
		if *uid == "" {
			log.Fatal("uuid must not be empty for applyid")
		}
		if _, err := uuid.Parse(*uid); err != nil {
			log.Fatal("Invalid uuid")
		}
		if *fakeOsdCount != 0 {
			log.Fatal("can't specify osd count when fakebootosd")
		}
		go clientSendApplyIDRequest(conn, *uid, 1)
	case "fakebootosd":
		if *hostname == "" || *port == 0 || *size == 0 || *uid == "" || *address == "" {
			log.Fatal("lack of arguments for fakebootosd")
		}
		if *fakeOsdCount != 0 {
			log.Fatal("can't specify osd count when fakebootosd")
		}
		go clientSendBootRequest(conn, 1, responseChan)
	case "fakestoposd":
		if *osdid == 0 {
			log.Fatal("lack of osdid for fakestoposd")
		}
		go clientSendStopRequest(conn)
	case "createpool":
		if *poolname == "" {
			log.Fatal("poolname is empty")
		}
		if *pgcount == 0 {
			log.Fatal("pgcount is empty")
		}
		go sendCreatePoolRequest(conn)
	case "deletepool":
		if *poolname == "" {
			log.Fatal("poolname is empty")
		}
		go sendDeletePoolRequest(conn)
	case "getosdmap":
		go clientSendGetOsdMapRequest(conn, *version)
	case "getclustermap":
		poolpgmapversion = make(map[int32]int64)
		mypgmap = make(map[int32]*msg.PGInfos)
		go clientSendGetClusterMapRequest(conn, false)
	case "watchclustermap":
		poolpgmapversion = make(map[int32]int64)
		mypgmap = make(map[int32]*msg.PGInfos)
		go clientSendGetClusterMapRequest(conn, true)
		go printOsdMap()
		go printPgMap()
	case "watchosdmap":
		osdmapversion = -1
		go clientWatchOsdMapRequest(conn)
		go printOsdMap()
	case "watchpgmap":
		poolpgmapversion = make(map[int32]int64)
		mypgmap = make(map[int32]*msg.PGInfos)
		go clientWatchPgMapRequest(conn)
		go printPgMap()
	case "getpgmap":
		poolpgmapversion = make(map[int32]int64)
		mypgmap = make(map[int32]*msg.PGInfos)
		go clientSendGetPgMapRequest(conn)
	case "listpools":
		go sendListPoolsRequest(conn)
	case "outosd":
		if *osdid == 0 {
			log.Fatal("lack of osdid for outosd")
		}
		go clientSendOutOsd(conn, *osdid)
	case "inosd":
		if *osdid == 0 {
			log.Fatal("lack of osdid for inosd")
		}
		go clientSendInOsd(conn, *osdid)
	case "status":
		go clientSendStatus(conn)
	case "showconfig":
		go clientSendOsdConfig(conn)
	case "getpgosds":
		go clientSendGetPgOsds(conn, *poolid)
	}

	if *op == "" {
		switch *set {
		case "noReblance":
			log.Println("set noReblance")
			go clientSendNoReblance(conn, true)
		case "noout":
			log.Println("set noout")
			go clientSendNoOut(conn, true)
		}

		if *set == "" {
			switch *unset {
			case "noReblance":
				log.Println("unset noReblance")
				go clientSendNoReblance(conn, false)
			case "noout":
				log.Println("set noout")
				go clientSendNoOut(conn, false)
			}
		}
	}

	go clientHandleResponses(ctx, conn.responses, conn.errors, stopChan, responseChan)
	<-stopChan
}

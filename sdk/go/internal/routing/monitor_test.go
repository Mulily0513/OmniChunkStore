package routing

import (
	"testing"

	monitorpb "omnistorage/sdk/go/internal/protocol/monitorpb"
	"omnistorage/sdk/go/internal/status"
)

func TestMonitorClusterMapRequestAndResponse(t *testing.T) {
	request, err := NewGetClusterMapRequest(7)
	if err != nil {
		t.Fatal(err)
	}
	clusterRequest := request.GetGetClusterMapRequest()
	if clusterRequest == nil ||
		clusterRequest.GetGpmRequest().GetPoolVersions()[7] != -1 {
		t.Fatalf("unexpected monitor request: %+v", clusterRequest)
	}

	response := &monitorpb.Response{
		Union: &monitorpb.Response_GetClusterMapResponse{
			GetClusterMapResponse: &monitorpb.GetClusterMapResponse{
				GomResponse: &monitorpb.GetOsdMapResponse{
					Errorcode:     monitorpb.OsdMapErrorCode_ok,
					Osdmapversion: 11,
					Osds: []*monitorpb.OsdDynamicInfo{{
						Osdid:   3,
						Address: "10.0.0.3",
						Isin:    true,
						Isup:    true,
						ShardedPorts: map[uint32]*monitorpb.ShardCore{
							2: {Coreid: 4, Port: 12000},
						},
					}},
				},
				GpmResponse: &monitorpb.GetPgMapResponse{
					Errorcode:          map[int32]monitorpb.GetPgMapErrorCode{7: monitorpb.GetPgMapErrorCode_pgMapGetOk},
					PoolidPgmapversion: map[int32]int64{7: 12},
					Pgs: map[int32]*monitorpb.PGInfos{7: {Pi: []*monitorpb.PGInfo{{
						Pgid:      0,
						State:     1,
						Coreindex: 2,
						Osdid:     []int32{3},
					}}}},
				},
			},
		},
	}
	clusterMap, err := DecodeGetClusterMapResponse(response, 7)
	if err != nil {
		t.Fatal(err)
	}
	if clusterMap.OSDMapEpoch != 11 || clusterMap.PGMapEpoch != 12 || len(clusterMap.PGs) != 1 {
		t.Fatalf("unexpected cluster map: %+v", clusterMap)
	}
	osd := clusterMap.OSDs[3]
	if osd.Address != "10.0.0.3" || !osd.Up || !osd.In ||
		osd.Shards[2].endpoint(TransportTCP, osd.Address).Port != 12000 {
		t.Fatalf("unexpected OSD: %+v", osd)
	}
	if clusterMap.PGs[0].ShardID != 2 || len(clusterMap.PGs[0].Replicas) != 1 {
		t.Fatalf("unexpected PG: %+v", clusterMap.PGs[0])
	}
	if clusterMap.PGs[0].Immutable {
		t.Fatal("omitted mode must default to mutable")
	}
	response.GetGetClusterMapResponse().GetGpmResponse().GetPgs()[7].GetPi()[0].Mode = monitorpb.PoolMode_IMMUTABLE
	clusterMap, err = DecodeGetClusterMapResponse(response, 7)
	if err != nil || len(clusterMap.PGs) != 1 || !clusterMap.PGs[0].Immutable {
		t.Fatalf("immutable mode not preserved: %+v, %v", clusterMap, err)
	}
	pgInfo := response.GetGetClusterMapResponse().GetGpmResponse().GetPgs()[7]
	pgInfo.GetPi()[0].PlacementEpoch = 7
	pgInfo.Replication = &monitorpb.ReplicationPolicy{Version: 1, Replicas: 1, WriteAcks: 1}
	clusterMap, err = DecodeGetClusterMapResponse(response, 7)
	if err != nil || clusterMap.PGs[0].ImmutableCopies != 1 {
		t.Fatalf("explicit one-copy policy not preserved: %+v, %v", clusterMap, err)
	}
	targets := immutableReplicaTargets(clusterMap, 7, clusterMap.PGs[0])
	if len(targets) != 1 || targets[0].Epoch() != 7 {
		t.Fatalf("independent placement epoch not routed: %+v", targets)
	}
	pgInfo.Replication = &monitorpb.ReplicationPolicy{Version: 1, Replicas: 3, WriteAcks: 2}
	if _, err := DecodeGetClusterMapResponse(response, 7); err == nil {
		t.Fatal("accepted W < N using the all-ACK policy version")
	}
	replica := pgInfo.GetPi()[0]
	for _, test := range []struct {
		name string
		edit func(*monitorpb.PGInfo)
	}{
		{"remapped bit", func(pg *monitorpb.PGInfo) { pg.State |= 1 << 4 }},
		{"pending members", func(pg *monitorpb.PGInfo) { pg.Newosdid = []int32{1, 2, 4} }},
		{"raft proof", func(pg *monitorpb.PGInfo) { pg.ConfirmedMembershipIndex = 7 }},
	} {
		t.Run(test.name, func(t *testing.T) {
			pgInfo.Replication = &monitorpb.ReplicationPolicy{Version: 1, Replicas: 1, WriteAcks: 1}
			candidate := *replica
			test.edit(&candidate)
			pgInfo.Pi[0] = &candidate
			defer func() { pgInfo.Pi[0] = replica }()
			if _, err := DecodeGetClusterMapResponse(response, 7); err == nil {
				t.Fatal("routed an unsupported Immutable remap")
			}
		})
	}
	pgInfo.Replication = &monitorpb.ReplicationPolicy{Version: 2, Replicas: 3, WriteAcks: 2}
	savedReplicas := replica.Osdid
	replica.Osdid = []int32{1, 2, 3}
	clusterMap, err = DecodeGetClusterMapResponse(response, 7)
	if err != nil || clusterMap.PGs[0].ImmutableCopies != 3 || clusterMap.PGs[0].ImmutableWriteAcks != 2 {
		t.Fatalf("quorum policy not preserved: %+v, %v", clusterMap, err)
	}
	replica.Osdid = savedReplicas
	pgInfo.Replication = nil
	pgInfo.Replication = &monitorpb.ReplicationPolicy{Version: 3, Erasure: &monitorpb.ErasurePolicy{Version: 1, Data: 2, Parity: 1}}
	replica.Osdid = []int32{81, 3, 17}
	clusterMap, err = DecodeGetClusterMapResponse(response, 7)
	if err != nil || !clusterMap.PGs[0].Erasure.Supported() {
		t.Fatalf("EC policy not preserved: %+v, %v", clusterMap, err)
	}
	for slot, target := range immutableReplicaTargets(clusterMap, 7, clusterMap.PGs[0]) {
		if target.OSDID != replica.Osdid[slot] || target.Erasure != clusterMap.PGs[0].Erasure {
			t.Fatalf("EC slot %d lost placement: %+v", slot, target)
		}
	}
	pgInfo.Replication.Replicas = 3
	if _, err := DecodeGetClusterMapResponse(response, 7); err == nil {
		t.Fatal("accepted concurrent replication and EC policies")
	}
	pgInfo.Replication.Replicas = 0
	replica.Osdid[2] = replica.Osdid[0]
	if _, err := DecodeGetClusterMapResponse(response, 7); err == nil {
		t.Fatal("accepted duplicate EC slots")
	}
	pgInfo.Replication = nil
	replica.Osdid = savedReplicas
	wireShard := response.GetGetClusterMapResponse().GetGomResponse().GetOsds()[0].GetShardedPorts()[2]
	rdma := &monitorpb.ShardEndpoint{
		Transport: monitorpb.EndpointTransport_ENDPOINT_TRANSPORT_RDMA,
		Address:   "10.1.0.3", Port: 13000,
	}
	tcp := &monitorpb.ShardEndpoint{
		Transport: monitorpb.EndpointTransport_ENDPOINT_TRANSPORT_TCP,
		Address:   "10.2.0.3", Port: 14000,
	}
	wireShard.Endpoints = []*monitorpb.ShardEndpoint{rdma, tcp}
	clusterMap, err = DecodeGetClusterMapResponse(response, 7)
	if err != nil {
		t.Fatal(err)
	}
	if shard := clusterMap.OSDs[3].Shards[2]; len(shard.Endpoints) != 2 ||
		shard.endpoint(TransportTCP, "") != (Endpoint{TransportTCP, tcp.Address, 14000}) ||
		shard.endpoint(TransportRDMA, "") != (Endpoint{TransportRDMA, rdma.Address, 13000}) {
		t.Fatalf("did not preserve both advertised endpoints: %+v", shard)
	}
	wireShard.Endpoints = []*monitorpb.ShardEndpoint{rdma}
	clusterMap, err = DecodeGetClusterMapResponse(response, 7)
	if err != nil {
		t.Fatal(err)
	}
	if shard := clusterMap.OSDs[3].Shards[2]; len(shard.Endpoints) != 1 || shard.endpoint(TransportTCP, "10.0.0.3").Port != 0 {
		t.Fatalf("RDMA-only shard incorrectly inherited the legacy port: %+v", shard)
	}
	response.GetGetClusterMapResponse().GetGpmResponse().GetPgs()[7].GetPi()[0].Mode = monitorpb.PoolMode(99)
	if _, err := DecodeGetClusterMapResponse(response, 7); err == nil {
		t.Fatal("unknown pool mode must not be routed as mutable")
	}
}

func TestDecodeMonitorClusterMapMapsNoOSDsToRetryableStatus(t *testing.T) {
	response := &monitorpb.Response{
		Union: &monitorpb.Response_GetClusterMapResponse{
			GetClusterMapResponse: &monitorpb.GetClusterMapResponse{
				GomResponse: &monitorpb.GetOsdMapResponse{Errorcode: monitorpb.OsdMapErrorCode_noOsdsExist},
				GpmResponse: &monitorpb.GetPgMapResponse{},
			},
		},
	}
	_, err := DecodeGetClusterMapResponse(response, 1)
	monitorStatus, ok := err.(*MonitorError)
	if !ok || monitorStatus.Status != status.StatusOSDDown {
		t.Fatalf("error = %T %v, want OSD down status", err, err)
	}
}

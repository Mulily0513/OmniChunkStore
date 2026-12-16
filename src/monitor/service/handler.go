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
package service

import (
	"context"
	"fmt"
	"monitor/cluster"
	"monitor/config/settings"
	"monitor/observability"
	"monitor/transport/protocol/generated"

	"github.com/google/uuid"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

func HandleRequest(request *msg.Request, ctx context.Context, managed *settings.Manager, state *cluster.Cluster) (*msg.Response, error) {
	switch payload := request.Union.(type) {
	case *msg.Request_ConfigRequest:
		return handleConfig(ctx, managed, payload.ConfigRequest)
	case *msg.Request_CreatePoolRequest:
		// Access the fields of the CreatePoolRequest
		observability.Info(ctx, "Received CreatePoolRequest")
		pn := payload.CreatePoolRequest.GetName()
		ps := payload.CreatePoolRequest.GetPgsize()
		pc := payload.CreatePoolRequest.GetPgcount()
		fd := payload.CreatePoolRequest.GetFailuredomain()
		root := payload.CreatePoolRequest.GetRoot()

		cperr := msg.CreatePoolErrorCode_createPoolOk

		pid, err := state.ProcessCreatePoolMessage(ctx, pn, int(ps), int(pc), fd, root, payload.CreatePoolRequest.GetMode())
		if err != nil {
			if err == cluster.EPoolAlreadyExists {
				cperr = msg.CreatePoolErrorCode_poolNameExists
			} else if err == cluster.EFailureDomainNeedNotSatisfied {
				cperr = msg.CreatePoolErrorCode_failureDomainNeedNotSatisfied
			} else if err == cluster.ENoEnoughOsd {
				cperr = msg.CreatePoolErrorCode_noEnoughOsd
			} else if err == cluster.EInternalError {
				cperr = msg.CreatePoolErrorCode_internalError
			}
		}

		response := &msg.Response{
			Union: &msg.Response_CreatePoolResponse{
				CreatePoolResponse: &msg.CreatePoolResponse{
					Poolid:    int32(pid),
					Errorcode: cperr,
				},
			},
		}

		return response, nil

	case *msg.Request_DeletePoolRequest:
		// Access the fields of the CreatePoolRequest
		observability.Info(ctx, "Received CreatePoolRequest")
		pn := payload.DeletePoolRequest.GetName()

		isOk := true
		err := state.ProcessDeletePoolMessage(ctx, pn)
		if err != nil {
			isOk = false
		}

		response := &msg.Response{
			Union: &msg.Response_DeletePoolResponse{
				DeletePoolResponse: &msg.DeletePoolResponse{
					Ok: isOk,
				},
			},
		}

		return response, nil

	case *msg.Request_ListPoolsRequest:
		observability.Info(ctx, "Received ListPoolsRequest")

		pis, _ := state.ProcessListPoolsMessage(ctx)
		response := &msg.Response{
			Union: &msg.Response_ListPoolsResponse{
				ListPoolsResponse: &msg.ListPoolsResponse{
					Pi: pis,
				},
			},
		}

		return response, nil

	case *msg.Request_ApplyIdRequest:
		// Access the fields of the ApplyIdRequest
		observability.Info(ctx, "Received ApplyIdRequest")
		_uuid := payload.ApplyIdRequest.GetUuid()
		rc := msg.ApplyIDErrorCode_ApplyIdOk
		oid := -1
		_, err := uuid.Parse(_uuid)
		if err != nil {
			observability.Error(ctx, "Error received ApplyIdRequest, error uuid:", _uuid)
			rc = msg.ApplyIDErrorCode_InvalidUUid
		} else {
			oid, rc = state.ProcessApplyIDMessage(ctx, _uuid)
		}

		// Create a ApplyIdResponse
		response := &msg.Response{
			Union: &msg.Response_ApplyIdResponse{
				ApplyIdResponse: &msg.ApplyIDResponse{
					Id:        int32(oid),
					Uuid:      _uuid, //we should send the uuid back for redundancy
					Errorcode: rc,
				},
			},
		}

		return response, nil

	case *msg.Request_BootRequest:
		// Access the fields of the BootRequest
		id := payload.BootRequest.GetOsdId()
		uuid := payload.BootRequest.GetUuid()

		//protoc-gen-gogo seems different name here
		size := payload.BootRequest.GetSize_()
		sharded_ports := payload.BootRequest.GetShardedPorts()
		addr := payload.BootRequest.GetAddress()
		host := payload.BootRequest.GetHost()
		core_num := payload.BootRequest.GetCoreNum()
		osd_config := payload.BootRequest.GetConfig()
		observability.Info(ctx, "Received BootRequest from osd ", id, " address ", addr)

		errnum := state.ProcessBootMessage(ctx, id, uuid, size, sharded_ports, host, addr, core_num, osd_config)

		// Create a BootResponse
		response := &msg.Response{
			Union: &msg.Response_BootResponse{
				BootResponse: &msg.BootResponse{
					Result: int32(errnum),
				},
			},
		}

		return response, nil

	case *msg.Request_LeaderBeElectedRequest:
		leaderId := payload.LeaderBeElectedRequest.GetLeaderId()
		poolId := payload.LeaderBeElectedRequest.GetPoolId()
		pgId := payload.LeaderBeElectedRequest.GetPgId()
		osdListM := payload.LeaderBeElectedRequest.GetOsdList()
		newOsdListM := payload.LeaderBeElectedRequest.GetNewOsdList()
		observability.Info(ctx, "Received LeaderBeElectedRequest, pg ", poolId, ".", pgId)

		var osdList []int
		var newOsdList []int
		for _, val := range osdListM {
			osdList = append(osdList, int(val))
		}
		for _, val := range newOsdListM {
			newOsdList = append(newOsdList, int(val))
		}
		isOk := true
		err := state.ProcessLeaderBeElected(ctx, int(leaderId), poolId, pgId, osdList, newOsdList)
		if err != nil {
			isOk = false
		}

		response := &msg.Response{
			Union: &msg.Response_LeaderBeElectedResponse{
				LeaderBeElectedResponse: &msg.LeaderBeElectedResponse{
					Ok: isOk,
				},
			},
		}

		return response, nil

	case *msg.Request_PgMemberChangeFinishRequest:
		result := payload.PgMemberChangeFinishRequest.GetResult()
		poolId := payload.PgMemberChangeFinishRequest.GetPoolId()
		pgId := payload.PgMemberChangeFinishRequest.GetPgId()
		osdListM := payload.PgMemberChangeFinishRequest.GetOsdList()
		observability.Info(ctx, "Received PgMemberChangeFinishRequest, pg ", poolId, ".", pgId)

		var osdList []int
		for _, val := range osdListM {
			osdList = append(osdList, int(val))
		}
		isOk := true
		err := state.ProcessPgMemberChangeFinish(ctx, int(result), poolId, pgId, osdList)
		if err != nil {
			isOk = false
		}

		response := &msg.Response{
			Union: &msg.Response_PgMemberChangeFinishResponse{
				PgMemberChangeFinishResponse: &msg.PgMemberChangeFinishResponse{
					Ok: isOk,
				},
			},
		}

		return response, nil

	case *msg.Request_OsdStopRequest:
		observability.Info(ctx, "Received StopRequest")
		id := payload.OsdStopRequest.GetId()

		ok := state.ProcessOsdStopMessage(ctx, id)

		// Create a StopResponse
		response := &msg.Response{
			Union: &msg.Response_OsdStopResponse{
				OsdStopResponse: &msg.OsdStopResponse{
					Ok: ok,
				},
			},
		}

		return response, nil

	case *msg.Request_HeartbeatRequest:
		observability.Info(ctx, "Received HeartbeatRequest:")
		observability.Info(ctx, "ID:", payload.HeartbeatRequest.GetId())

		// Create a HeartbeatResponse
		response := &msg.Response{
			Union: &msg.Response_HeartbeatResponse{
				HeartbeatResponse: &msg.HeartbeatResponse{
					Ok: true,
				},
			},
		}

		return response, nil

	case *msg.Request_GetClusterMapRequest:
		pv := payload.GetClusterMapRequest.GpmRequest.GetPoolVersions()

		// OSD version vectors describe known pools, not a pool filter. They
		// must also discover pools created after their initial boot.
		gpmr, _ := state.ProcessGetPgMapMessage(ctx, pv, payload.GetClusterMapRequest.GomRequest.GetOsdid() > 0)

		cv := payload.GetClusterMapRequest.GomRequest.GetCurrentversion()
		osdId := payload.GetClusterMapRequest.GomRequest.GetOsdid()
		odi, mapVersion, rc := state.ProcessGetOsdMapMessage(ctx, cv, osdId)
		observability.Info(ctx, "Received GetClusterMapRequest from osd ", osdId)

		// Create a GetPgMapResponse
		response := &msg.Response{
			Union: &msg.Response_GetClusterMapResponse{
				GetClusterMapResponse: &msg.GetClusterMapResponse{
					GomResponse: &msg.GetOsdMapResponse{
						Errorcode:     rc,
						Osdmapversion: mapVersion,
						Osds:          odi,
					},
					GpmResponse: gpmr,
				},
			},
		}

		return response, nil

	case *msg.Request_GetPgmapRequest:
		observability.Info(ctx, "Received GetPgMapRequest:")
		pv := payload.GetPgmapRequest.GetPoolVersions()

		gpmr, _ := state.ProcessGetPgMapMessage(ctx, pv, false)

		// Create a GetPgMapResponse
		response := &msg.Response{
			Union: &msg.Response_GetPgmapResponse{
				GetPgmapResponse: gpmr,
			},
		}

		return response, nil

	case *msg.Request_GetOsdmapRequest:
		observability.Info(ctx, "Received GetOsdMapRequest:")
		cv := payload.GetOsdmapRequest.GetCurrentversion()
		osdId := payload.GetOsdmapRequest.GetOsdid()
		odi, mapVersion, rc := state.ProcessGetOsdMapMessage(ctx, cv, osdId)

		// Create a GetPgMapResponse
		response := &msg.Response{
			Union: &msg.Response_GetOsdmapResponse{
				GetOsdmapResponse: &msg.GetOsdMapResponse{
					Errorcode:     rc,
					Osdmapversion: mapVersion,
					Osds:          odi,
				},
			},
		}

		return response, nil

	case *msg.Request_OsdOutRequest:
		observability.Info(ctx, "Received OsdOutRequest")
		osdid := payload.OsdOutRequest.GetOsdid()

		ok := state.ProcessOsdOutMessage(ctx, osdid)

		// Create a OsdOutResponse
		response := &msg.Response{
			Union: &msg.Response_OsdOutResponse{
				OsdOutResponse: &msg.OsdOutResponse{
					Ok: ok,
				},
			},
		}

		return response, nil

	case *msg.Request_OsdInRequest:
		observability.Info(ctx, "Received OsdInRequest")
		osdid := payload.OsdInRequest.GetOsdid()

		ok := state.ProcessOsdInMessage(ctx, osdid)

		// Create a OsdInResponse
		response := &msg.Response{
			Union: &msg.Response_OsdInResponse{
				OsdInResponse: &msg.OsdInResponse{
					Ok: ok,
				},
			},
		}

		return response, nil

	case *msg.Request_NoReblanceRequest:
		observability.Info(ctx, "Received NoReblanceRequest")
		set := payload.NoReblanceRequest.GetSet()

		ok := state.ProcessNoReblanceMessage(ctx, set)

		// Create a NoReblanceResponse
		response := &msg.Response{
			Union: &msg.Response_NoReblanceResponse{
				NoReblanceResponse: &msg.NoReblanceResponse{
					Ok: ok,
				},
			},
		}

		return response, nil

	case *msg.Request_NoOutRequest:
		observability.Info(ctx, "Received NoOutRequest")
		set := payload.NoOutRequest.GetSet()

		ok := state.ProcessNoOutMessage(ctx, set)

		// Create a NoOutResponse
		response := &msg.Response{
			Union: &msg.Response_NoOutResponse{
				NoOutResponse: &msg.NoOutResponse{
					Ok: ok,
				},
			},
		}

		return response, nil

	case *msg.Request_GetClusterStatusRequest:
		observability.Info(ctx, "Received GetClusterStatusRequest")

		status := state.PorcessGetClusterStatusMessage(ctx)

		response := &msg.Response{
			Union: &msg.Response_GetClusterStatusResponse{
				GetClusterStatusResponse: status,
			},
		}

		return response, nil

	case *msg.Request_DataStatisticsRequest:
		observability.Info(ctx, "Received DataStatisticsRequest")

		data := payload.DataStatisticsRequest.GetData()

		ok := state.PorcessDataStatisticsMessage(ctx, &data)

		response := &msg.Response{
			Union: &msg.Response_DataStatisticsResponse{
				DataStatisticsResponse: &msg.DataStatisticsResponse{
					Ok: ok,
				},
			},
		}

		return response, nil

	case *msg.Request_OsdConfigRequest:
		observability.Info(ctx, "Received OsdConfigRequest")
		osd_id := payload.OsdConfigRequest.GetOsdid()
		response := &msg.Response{
			Union: &msg.Response_OsdConfigResponse{
				OsdConfigResponse: &msg.OsdConfigResponse{
					Config: state.ProcessOsdConfigMessage(ctx, osd_id),
				},
			},
		}

		return response, nil

	case *msg.Request_PgOsdInfoRequest:
		observability.Warn(ctx, "Received GetPgOsdInfoRequest")
		poolIds := payload.PgOsdInfoRequest.GetPoolIds()

		gpo, _ := state.ProcessGetPgOsdInfoMessage(ctx, poolIds)

		response := &msg.Response{
			Union: &msg.Response_PgOsdInfoResponse{
				PgOsdInfoResponse: gpo,
			},
		}

		return response, nil

	default:
		observability.Info(ctx, "Unknown payload type")
		return nil, fmt.Errorf("unknown payload type")
	}

	return nil, fmt.Errorf("unknown payload type")
}

func handleConfig(ctx context.Context, managed *settings.Manager, request *msg.ConfigRequest) (*msg.Response, error) {
	var snapshot settings.Snapshot
	var instances []*msg.ConfigInstanceStatus
	var err error
	switch request.GetOperation() {
	case msg.ConfigRequest_APPLY:
		if request.GetInstance() != "" {
			return nil, status.Error(codes.InvalidArgument, "apply does not accept an instance")
		}
		changes := make([]settings.Change, 0, len(request.GetChanges()))
		for _, mutation := range request.GetChanges() {
			change := settings.Change{Scope: mutation.GetScope(), Key: mutation.GetKey()}
			if mutation == nil {
				return nil, status.Error(codes.InvalidArgument, "missing config mutation")
			}
			switch operation := mutation.Operation.(type) {
			case *msg.ConfigMutation_Value:
				change.Value = &operation.Value
			case *msg.ConfigMutation_Unset:
				if !operation.Unset {
					return nil, status.Error(codes.InvalidArgument, "unset must be true")
				}
			default:
				return nil, status.Error(codes.InvalidArgument, "config mutation requires a value or unset")
			}
			changes = append(changes, change)
		}
		snapshot.Revision, err = managed.Apply(ctx, changes)
	case msg.ConfigRequest_DUMP, msg.ConfigRequest_SNAPSHOT:
		if len(request.GetChanges()) != 0 || (request.GetOperation() == msg.ConfigRequest_DUMP && request.GetInstance() != "") {
			return nil, status.Error(codes.InvalidArgument, "unexpected config request fields")
		}
		snapshot, err = managed.Dump(ctx)
		if err == nil && request.GetOperation() == msg.ConfigRequest_SNAPSHOT {
			snapshot, err = snapshot.Effective(request.GetInstance())
		}
	case msg.ConfigRequest_REPORT:
		if request.GetReport() == nil || request.GetInstance() != "" || len(request.GetChanges()) != 0 {
			return nil, status.Error(codes.InvalidArgument, "invalid config report request")
		}
		err = managed.Report(ctx, *request.GetReport())
	case msg.ConfigRequest_STATUS:
		if request.GetReport() != nil || len(request.GetChanges()) != 0 {
			return nil, status.Error(codes.InvalidArgument, "unexpected config status request fields")
		}
		instances, err = managed.Status(ctx, request.GetInstance())
	default:
		return nil, status.Error(codes.InvalidArgument, "missing config operation")
	}
	if err != nil {
		return nil, err
	}
	return &msg.Response{Union: &msg.Response_ConfigResponse{ConfigResponse: &msg.ConfigResponse{
		Revision: snapshot.Revision, Values: snapshot.Values, Instances: instances,
	}}}, nil
}

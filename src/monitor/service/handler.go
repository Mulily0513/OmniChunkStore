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
	"errors"
	"fmt"
	"monitor/cluster"
	"monitor/config/settings"
	"monitor/metadata"
	"monitor/observability"
	"monitor/transport/protocol/generated"

	"github.com/google/uuid"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

func HandleRequest(request *msg.Request, ctx context.Context, managed *settings.Manager, state *cluster.Cluster) (*msg.Response, error) {
	switch payload := request.Union.(type) {
	case *msg.Request_RegisterOsdManagement:
		id, err := uuid.Parse(payload.RegisterOsdManagement.GetUuid())
		if err != nil || id == uuid.Nil {
			return nil, status.Error(codes.InvalidArgument, "expected a nonzero OSD UUID")
		}
		endpoint, err := cluster.NormalizeOSDManagementEndpoint(payload.RegisterOsdManagement.GetEndpoint())
		if err != nil {
			return nil, status.Error(codes.InvalidArgument, err.Error())
		}
		if err := state.RegisterOSDManagement(ctx, id, endpoint); err != nil {
			if errors.Is(err, cluster.ErrManagementEndpointInUse) {
				return nil, status.Error(codes.AlreadyExists, err.Error())
			}
			return nil, status.Error(codes.Unavailable, err.Error())
		}
		return &msg.Response{Union: &msg.Response_OsdManagementRegistration{
			OsdManagementRegistration: &msg.OSDManagementRegistration{Uuid: id.String(), Endpoint: endpoint},
		}}, nil
	case *msg.Request_ConfigRequest:
		return handleConfig(ctx, managed, payload.ConfigRequest)
	case *msg.Request_StageImmutableTransition:
		transition := payload.StageImmutableTransition
		if transition.GetPoolId() <= 0 || transition.GetSourceEpoch() == 0 || len(transition.GetTargetMembers()) == 0 {
			return nil, status.Error(codes.InvalidArgument, "pool ID, source epoch and ordered target members are required")
		}
		members := make([]int, 0, len(transition.GetTargetMembers()))
		for _, member := range transition.GetTargetMembers() {
			members = append(members, int(member))
		}
		err := state.StageImmutableTransition(ctx, cluster.PoolID(transition.GetPoolId()), transition.GetPgId(), transition.GetSourceEpoch(), members)
		if errors.Is(err, metadata.ErrFenceLost) || errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
			return nil, status.Error(codes.Unavailable, err.Error())
		}
		if err != nil {
			return nil, status.Error(codes.FailedPrecondition, err.Error())
		}
		return &msg.Response{Union: &msg.Response_StageImmutableTransition{
			StageImmutableTransition: &msg.StageImmutableTransitionResponse{TargetEpoch: transition.GetSourceEpoch() + 1},
		}}, nil
	case *msg.Request_CreatePoolRequest:
		// Access the fields of the CreatePoolRequest
		observability.Info(ctx, "Received CreatePoolRequest")
		pn := payload.CreatePoolRequest.GetName()
		ps := payload.CreatePoolRequest.GetPgsize()
		pc := payload.CreatePoolRequest.GetPgcount()
		fd := payload.CreatePoolRequest.GetFailuredomain()
		root := payload.CreatePoolRequest.GetRoot()

		cperr := msg.CreatePoolErrorCode_createPoolOk

		pid, err := state.ProcessCreatePoolMessage(ctx, pn, int(ps), int(pc), fd, root, payload.CreatePoolRequest.GetMode(), payload.CreatePoolRequest.GetReplication())
		if err != nil {
			if err == cluster.EPoolAlreadyExists {
				cperr = msg.CreatePoolErrorCode_poolNameExists
			} else if err == cluster.EFailureDomainNeedNotSatisfied {
				cperr = msg.CreatePoolErrorCode_failureDomainNeedNotSatisfied
			} else if err == cluster.ENoEnoughOsd {
				cperr = msg.CreatePoolErrorCode_noEnoughOsd
			} else {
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

	case *msg.Request_GetClusterMapRequest:
		pv := payload.GetClusterMapRequest.GpmRequest.GetPoolVersions()

		gpmr, _ := state.ProcessGetPgMapMessage(ctx, pv, false)

		cv := payload.GetClusterMapRequest.GomRequest.GetCurrentversion()
		odi, mapVersion, rc := state.ProcessGetOsdMapMessage(ctx, cv)
		observability.Info(ctx, "Received GetClusterMapRequest")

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
		odi, mapVersion, rc := state.ProcessGetOsdMapMessage(ctx, cv)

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

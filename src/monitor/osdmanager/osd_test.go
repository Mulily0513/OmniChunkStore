/* Copyright (c) 2026 OmniStore contributors
 * omnistore is licensed under Mulan PSL v2.
 */
package osdmanager

import (
	"context"
	"monitor/placement"
	msg "monitor/transport/protocol/generated"
	"testing"
)

func TestBootRejectsInvalidTypedEndpoints(t *testing.T) {
	tcp := msg.EndpointTransport_ENDPOINT_TRANSPORT_TCP
	tests := map[string][]*msg.ShardEndpoint{
		"nil":          {nil},
		"unknown":      {{Transport: 99, Address: "osd-1", Port: 9000}},
		"zero port":    {{Transport: tcp, Address: "osd-1"}},
		"invalid port": {{Transport: tcp, Address: "osd-1", Port: 65536}},
		"empty host":   {{Transport: tcp, Port: 9000}},
		"duplicate":    {{Transport: tcp, Address: "osd-1", Port: 9000}, {Transport: tcp, Address: "osd-1", Port: 9001}},
	}
	for name, endpoints := range tests {
		t.Run(name, func(t *testing.T) {
			shards := map[uint32]*msg.ShardCore{0: {Port: 9000, Endpoints: endpoints}}
			if code := ProcessBootMessage(context.Background(), nil, 7, "uuid", 1024, shards, "host", "osd-1", 1, ""); code != OSD_ERR_ADDRESS_INVALID {
				t.Fatalf("Boot returned %v, want OSD_ERR_ADDRESS_INVALID", code)
			}
		})
	}
}

func TestIsValidAddress(t *testing.T) {
	valid := []string{
		"127.0.0.1",
		"10.0.0.12",
		"omnistore-osd-1",
		"osd-1.storage.svc.cluster.local",
	}
	for _, address := range valid {
		if !isValidAddress(address) {
			t.Errorf("isValidAddress(%q) = false, want true", address)
		}
	}

	invalid := []string{
		"",
		"-osd",
		"osd-",
		"osd_name",
		"osd:1234",
	}
	for _, address := range invalid {
		if isValidAddress(address) {
			t.Errorf("isValidAddress(%q) = true, want false", address)
		}
	}
}

func TestProcessApplyIDMessageReusesExistingOSDID(t *testing.T) {
	previous := placement.AllOSDInfo
	defer func() { placement.AllOSDInfo = previous }()

	const osdUUID = "123e4567-e89b-12d3-a456-426614174000"
	placement.AllOSDInfo = placement.OsdMap{
		Osdinfo: map[placement.OSDID]*placement.OSDInfo{
			7: {Osdid: 7, Uuid: osdUUID},
		},
	}

	id, code := ProcessApplyIDMessage(context.Background(), nil, osdUUID)
	if id != 7 {
		t.Fatalf("ProcessApplyIDMessage() id = %d, want 7", id)
	}
	if code != msg.ApplyIDErrorCode_ApplyIdOk {
		t.Fatalf("ProcessApplyIDMessage() code = %v, want ApplyIdOk", code)
	}
}

func TestProcessBootMessageRejectsUUIDForAnotherOSD(t *testing.T) {
	previous := placement.AllOSDInfo
	defer func() { placement.AllOSDInfo = previous }()

	placement.AllOSDInfo = placement.OsdMap{
		Osdinfo: map[placement.OSDID]*placement.OSDInfo{
			7: {Osdid: 7, Uuid: "123e4567-e89b-12d3-a456-426614174000"},
		},
	}

	code := ProcessBootMessage(
		context.Background(),
		nil,
		7,
		"123e4567-e89b-12d3-a456-426614174001",
		1024,
		nil,
		"osd-7",
		"127.0.0.1",
		1,
		"",
	)
	if code != OSD_ERR_ID_CONFLICT {
		t.Fatalf("ProcessBootMessage() code = %v, want OSD_ERR_ID_CONFLICT", code)
	}
}

func TestProcessBootMessageAcceptsIdenticalRetry(t *testing.T) {
	previous := placement.AllOSDInfo
	defer func() { placement.AllOSDInfo = previous }()

	const osdUUID = "123e4567-e89b-12d3-a456-426614174000"
	placement.AllOSDInfo = placement.OsdMap{
		Osdinfo: map[placement.OSDID]*placement.OSDInfo{
			7: {
				Osdid:   7,
				Uuid:    osdUUID,
				IsUp:    true,
				Address: "127.0.0.1",
				Host:    "osd-7",
				CoreNum: 1,
			},
		},
	}

	code := ProcessBootMessage(
		context.Background(),
		nil,
		7,
		osdUUID,
		1024,
		nil,
		"osd-7",
		"127.0.0.1",
		1,
		"",
	)
	if code != SUCCESS {
		t.Fatalf("ProcessBootMessage() code = %v, want SUCCESS", code)
	}
}

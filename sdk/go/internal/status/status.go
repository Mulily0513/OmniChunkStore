package status

import (
	"errors"
	"fmt"
)

var (
	ErrCorrupt     = errors.New("omnistore: chunk checksum or metadata is corrupt")
	ErrUnsupported = errors.New("omnistore: operation is not supported")
	ErrConflict    = errors.New("omnistore: chunk ID already belongs to different content")
	ErrDeleted     = errors.New("omnistore: chunk ID has been permanently deleted")
)

// These status values are shared by the Protobuf RPC clients and the public
// SDK error mapping. They are application statuses, not a second wire format.
const (
	ServiceOSD uint8 = 2

	OpGetLeader    uint8 = 1
	OpReadObject   uint8 = 2
	OpWriteObject  uint8 = 3
	OpDeleteObject uint8 = 4
	OpStatObject   uint8 = 5
	OpListObjects  uint8 = 6

	StatusOK             uint32 = 0
	StatusInvalidRequest uint32 = 1
	StatusNotFound       uint32 = 2
	StatusRetryLater     uint32 = 4
	StatusNotLeader      uint32 = 5
	StatusPGInitializing uint32 = 6
	StatusOSDDown        uint32 = 7
	StatusInternalError  uint32 = 8
	StatusPGRouteMiss    uint32 = 9
)

type StatusError struct {
	Service uint8
	Opcode  uint8
	Status  uint32
}

func (e *StatusError) Error() string {
	return fmt.Sprintf("OSD RPC failed: service=%d opcode=%d status=%d", e.Service, e.Opcode, e.Status)
}

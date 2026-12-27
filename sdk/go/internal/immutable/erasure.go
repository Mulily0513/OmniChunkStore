package immutable

import (
	"bytes"
	"context"
	"crypto/sha256"
	"fmt"
	"time"

	"omnistorage/sdk/go/internal/ec"
	datapb "omnistorage/sdk/go/internal/protocol/chunkserverpb"
	"omnistorage/sdk/go/internal/routing"
	"omnistorage/sdk/go/internal/status"
)

type FragmentCall func(context.Context, routing.Target, *datapb.NativeChunkRequest) (*datapb.NativeChunkReply, error)

type CodingObserver func(time.Duration, error)

func ValidateErasureTargets(scheme ec.Scheme, targets []routing.Target) error {
	if !scheme.Supported() || len(targets) != scheme.Data+scheme.Parity {
		return fmt.Errorf("invalid EC placement: %d+%d with %d slots", scheme.Data, scheme.Parity, len(targets))
	}
	var seen [10]int32
	for slot, target := range targets {
		if !target.Immutable || target.PoolID != targets[0].PoolID || target.PGID != targets[0].PGID || target.Epoch() != targets[0].Epoch() ||
			target.Erasure != scheme || target.ImmutableCopies != 0 || target.ImmutableWriteAcks != 0 || target.OSDID <= 0 {
			return fmt.Errorf("invalid EC target at slot %d", slot)
		}
		for _, prior := range seen[:slot] {
			if prior == target.OSDID {
				return fmt.Errorf("duplicate EC OSD %d", prior)
			}
		}
		seen[slot] = target.OSDID
	}
	return nil
}

func WriteErasure(ctx context.Context, scheme ec.Scheme, targets []routing.Target, id uint64, payload []byte,
	send NativeCall, abandoned *AbandonedID, observe CodingObserver) error {
	if err := ValidateErasureTargets(scheme, targets); err != nil {
		return err
	}
	layout, err := ec.NewLayout(scheme, len(payload))
	if err != nil {
		return err
	}
	var started time.Time
	if observe != nil {
		started = time.Now()
	}
	fragments, err := layout.Encode(payload)
	if observe != nil {
		observe(time.Since(started), err)
	}
	if err != nil {
		return err
	}
	content := sha256.Sum256(payload)
	evidence := make([]int32, len(targets))
	crc := make([][]byte, len(targets))
	for slot, target := range targets {
		evidence[slot], crc[slot] = target.OSDID, checksums(fragments[slot])
	}
	for _, phase := range []datapb.NativeChunkRequest_Operation{datapb.NativeChunkRequest_PREPARE, datapb.NativeChunkRequest_COMMIT} {
		if err := ctx.Err(); err != nil {
			return err
		}
		done := make(chan error, len(targets))
		for slot, target := range targets {
			request := NativeRequest(target, id, phase)
			request.Fragment = &datapb.EcFragment{LayoutVersion: ec.LayoutVersion, Slot: uint32(slot),
				OriginalSize: uint32(len(payload)), ContentId: content[:]}
			request.Crc32CLe = crc[slot]
			if phase == datapb.NativeChunkRequest_PREPARE {
				request.Data = fragments[slot]
			} else {
				request.Length = uint64(layout.FragmentSize())
				request.PreparedOsds = evidence
			}
			go func(target routing.Target, request *datapb.NativeChunkRequest) {
				done <- send(ctx, target, request)
			}(target, request)
		}
		var failed error
		for range targets {
			failed = replicaOutcome(failed, <-done, abandoned)
		}
		if failed != nil {
			return failed
		}
	}
	return nil
}

func fragmentLayout(scheme ec.Scheme, slot int, reply *datapb.NativeChunkReply) (ec.Layout, error) {
	fragment := reply.GetFragment()
	if fragment == nil || fragment.LayoutVersion != ec.LayoutVersion || fragment.Slot != uint32(slot) ||
		fragment.OriginalSize > ec.MaxChunkSize || len(fragment.ContentId) != sha256.Size {
		return ec.Layout{}, status.ErrCorrupt
	}
	layout, err := ec.NewLayout(scheme, int(fragment.OriginalSize))
	if err != nil || reply.Size_ != uint32(layout.FragmentSize()) {
		return ec.Layout{}, status.ErrCorrupt
	}
	return layout, nil
}

func statErasure(ctx context.Context, scheme ec.Scheme, targets []routing.Target, id uint64, call FragmentCall) (ec.Layout, []byte, error) {
	var failed error
	for slot, target := range targets {
		if err := ctx.Err(); err != nil {
			return ec.Layout{}, nil, err
		}
		reply, err := call(ctx, target, NativeRequest(target, id, datapb.NativeChunkRequest_STAT))
		if err == nil {
			var layout ec.Layout
			layout, err = fragmentLayout(scheme, slot, reply)
			if err == nil {
				return layout, reply.Fragment.ContentId, nil
			}
		}
		failed = preferReadError(failed, err)
	}
	return ec.Layout{}, nil, failed
}

func StatErasure(ctx context.Context, scheme ec.Scheme, targets []routing.Target, id uint64, call FragmentCall) (uint32, error) {
	if err := ValidateErasureTargets(scheme, targets); err != nil {
		return 0, err
	}
	layout, _, err := statErasure(ctx, scheme, targets, id, call)
	return uint32(layout.OriginalSize()), err
}

func ReadErasure(ctx context.Context, scheme ec.Scheme, targets []routing.Target, id, offset uint64, length int, call FragmentCall, observe CodingObserver) ([]byte, error) {
	if err := ValidateErasureTargets(scheme, targets); err != nil {
		return nil, err
	}
	layout, content, err := statErasure(ctx, scheme, targets, id, call)
	if err != nil {
		return nil, err
	}
	spans, err := layout.Range(offset, length)
	if err != nil || len(spans) == 0 {
		return nil, err
	}
	fetch := func(span ec.Span) ([]byte, error) {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		target := targets[span.Index]
		request := NativeRequest(target, id, datapb.NativeChunkRequest_READ)
		request.Offset, request.Length = uint64(span.Offset), uint64(span.Length)
		reply, err := call(ctx, target, request)
		if err != nil {
			return nil, err
		}
		actual, err := fragmentLayout(scheme, span.Index, reply)
		if err != nil || actual != layout || !bytes.Equal(reply.Fragment.ContentId, content) || len(reply.Data) != span.Length {
			return nil, status.ErrCorrupt
		}
		return reply.Data, nil
	}
	if available := layout.OriginalSize() - int(offset); length > available {
		length = available
	}
	result := make([]byte, 0, length)
	var failed error
	for _, span := range spans {
		data, err := fetch(span)
		if err != nil {
			failed = err
			break
		}
		result = append(result, data...)
	}
	if failed == nil {
		if len(result) == layout.OriginalSize() {
			digest := sha256.Sum256(result)
			if !bytes.Equal(digest[:], content) {
				return nil, status.ErrCorrupt
			}
		}
		return result, nil
	}
	fragments := make([][]byte, len(targets))
	available := 0
	for slot := range targets {
		fragment, err := fetch(ec.Span{Index: slot, Length: layout.FragmentSize()})
		if err != nil {
			failed = preferReadError(failed, err)
			continue
		}
		fragments[slot] = fragment
		available++
		if available == scheme.Data {
			break
		}
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if available < scheme.Data {
		// A committed fragment was observed. A missing shard is not a missing chunk.
		return nil, preferReadError(&status.StatusError{Status: status.StatusRetryLater}, failed)
	}
	var started time.Time
	if observe != nil {
		started = time.Now()
	}
	err = layout.Reconstruct(fragments, true)
	if observe != nil {
		observe(time.Since(started), err)
	}
	if err != nil {
		return nil, err
	}
	hash := sha256.New()
	remaining := layout.OriginalSize()
	for _, fragment := range fragments[:scheme.Data] {
		count := len(fragment)
		if count > remaining {
			count = remaining
		}
		_, _ = hash.Write(fragment[:count])
		remaining -= count
	}
	if !bytes.Equal(hash.Sum(nil), content) {
		return nil, status.ErrCorrupt
	}
	result = result[:0]
	for _, span := range spans {
		result = append(result, fragments[span.Index][span.Offset:span.Offset+span.Length]...)
	}
	return result, nil
}

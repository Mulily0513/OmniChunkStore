package ec

import (
	"errors"
	"fmt"
	"sync"

	"github.com/klauspost/reedsolomon"
)

var ErrTooFewFragments = errors.New("not enough verified EC fragments")

type cachedCodec struct {
	once  sync.Once
	codec reedsolomon.Encoder
	err   error
}

var codecs = map[Scheme]*cachedCodec{
	{2, 1}: {},
	{4, 2}: {},
	{8, 2}: {},
}

func (layout Layout) codec() (reedsolomon.Encoder, error) {
	entry := codecs[layout.scheme]
	if entry == nil {
		return nil, errors.New("unsupported EC scheme")
	}
	entry.once.Do(func() {
		entry.codec, entry.err = reedsolomon.New(layout.scheme.Data, layout.scheme.Parity,
			reedsolomon.WithCauchyMatrix(), reedsolomon.WithMaxGoroutines(1))
	})
	return entry.codec, entry.err
}

// Encode borrows fully populated data fragments from payload. Partial data
// fragments and parity fragments are owned by the returned slice.
func (layout Layout) Encode(payload []byte) ([][]byte, error) {
	if len(payload) != layout.originalBytes {
		return nil, fmt.Errorf("EC payload length %d does not match layout %d", len(payload), layout.originalBytes)
	}
	codec, err := layout.codec()
	if err != nil {
		return nil, err
	}
	fragments := make([][]byte, layout.FragmentCount())
	size := layout.fragmentBytes
	if size == 0 {
		return fragments, nil
	}
	complete := len(payload) / size
	for index := 0; index < complete; index++ {
		start, end := index*size, (index+1)*size
		fragments[index] = payload[start:end:end]
	}
	storage := make([]byte, (len(fragments)-complete)*size)
	for index := complete; index < len(fragments); index++ {
		start, end := (index-complete)*size, (index-complete+1)*size
		fragments[index] = storage[start:end:end]
	}
	if complete < layout.scheme.Data {
		copy(fragments[complete], payload[complete*size:])
	}
	if err := codec.Encode(fragments); err != nil {
		return nil, err
	}
	return fragments, nil
}

// Reconstruct fills missing fragments in place. Callers must validate chunk
// identity and checksums before supplying a fragment; a missing or rejected
// fragment is represented by nil.
func (layout Layout) Reconstruct(fragments [][]byte, dataOnly bool) error {
	codec, err := layout.codec()
	if err != nil {
		return err
	}
	if len(fragments) != layout.FragmentCount() {
		return fmt.Errorf("EC fragment count %d does not match layout %d", len(fragments), layout.FragmentCount())
	}
	available := 0
	for index, fragment := range fragments {
		if fragment == nil {
			continue
		}
		if len(fragment) != layout.fragmentBytes {
			return fmt.Errorf("EC fragment %d length %d does not match layout %d", index, len(fragment), layout.fragmentBytes)
		}
		available++
	}
	if layout.fragmentBytes == 0 {
		return nil
	}
	if available < layout.scheme.Data {
		return ErrTooFewFragments
	}
	if dataOnly {
		return codec.ReconstructData(fragments)
	}
	return codec.Reconstruct(fragments)
}

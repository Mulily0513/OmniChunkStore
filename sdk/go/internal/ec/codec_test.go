package ec

import (
	"bytes"
	"errors"
	"fmt"
	"math/bits"
	"reflect"
	"testing"
)

var schemes = []Scheme{{2, 1}, {4, 2}, {8, 2}}

func TestCauchyV1WireVectors(t *testing.T) {
	for position, want := range [][][]byte{{{143, 1}}, {{61, 41}, {125, 233}}, {{131, 108}, {209, 158}}} {
		scheme := schemes[position]
		payload := make([]byte, scheme.Data*2-1)
		for index := range payload {
			payload[index] = byte(index + 1)
		}
		layout, err := NewLayout(scheme, len(payload))
		if err != nil {
			t.Fatal(err)
		}
		fragments, err := layout.Encode(payload)
		if err != nil {
			t.Fatal(err)
		}
		if fragments[scheme.Data-1][1] != 0 || !reflect.DeepEqual(fragments[scheme.Data:], want) {
			t.Fatalf("unexpected v1 fragments for %v: %v", scheme, fragments)
		}
	}
}

func TestReconstructEveryRecoverableFailurePattern(t *testing.T) {
	for _, configured := range schemes {
		scheme := configured
		t.Run(fmt.Sprintf("%d+%d", scheme.Data, scheme.Parity), func(t *testing.T) {
			t.Parallel()
			payload := make([]byte, 65539)
			for index := range payload {
				payload[index] = byte(index ^ (index >> 8))
			}
			layout, err := NewLayout(scheme, len(payload))
			if err != nil {
				t.Fatal(err)
			}
			fragments, err := layout.Encode(payload)
			if err != nil {
				t.Fatal(err)
			}
			for mask := uint(1); mask < 1<<layout.FragmentCount(); mask++ {
				lost := bits.OnesCount(mask)
				if lost > scheme.Parity+1 {
					continue
				}
				remaining := append([][]byte(nil), fragments...)
				for index := range remaining {
					if mask&(1<<index) != 0 {
						remaining[index] = nil
					}
				}
				err := layout.Reconstruct(remaining, false)
				if lost > scheme.Parity {
					if !errors.Is(err, ErrTooFewFragments) {
						t.Fatalf("mask %b: expected too few fragments, got %v", mask, err)
					}
					continue
				}
				if err != nil || !reflect.DeepEqual(remaining, fragments) {
					t.Fatalf("mask %b: reconstruction differs from original: %v", mask, err)
				}
			}
			degraded := append([][]byte(nil), fragments...)
			degraded[0] = nil
			if scheme.Parity == 2 {
				degraded[scheme.Data] = nil
			}
			if err := layout.Reconstruct(degraded, true); err != nil || !bytes.Equal(degraded[0], fragments[0]) {
				t.Fatalf("data-only reconstruction failed: %v", err)
			}
			if scheme.Parity == 2 && degraded[scheme.Data] != nil {
				t.Fatal("data-only decode rebuilt an unneeded parity fragment")
			}
		})
	}
}

func TestLayoutRangeAndShortChunks(t *testing.T) {
	for _, scheme := range schemes {
		for _, size := range []int{0, 1, 2, 17, MaxChunkSize} {
			payload := make([]byte, size)
			for index := range payload {
				payload[index] = byte(index) + 1
			}
			layout, err := NewLayout(scheme, size)
			if err != nil || layout.OriginalSize() != size {
				t.Fatalf("layout %v, %d: %v", scheme, size, err)
			}
			fragments, err := layout.Encode(payload)
			if err != nil {
				t.Fatal(err)
			}
			start := 0
			if size >= 2 {
				start = layout.FragmentSize() - 1
			}
			spans, err := layout.Range(uint64(start), MaxChunkSize)
			if err != nil {
				t.Fatal(err)
			}
			var logical []byte
			for _, span := range spans {
				if span.Index >= scheme.Data {
					t.Fatal("healthy read must not reference parity")
				}
				logical = append(logical, fragments[span.Index][span.Offset:span.Offset+span.Length]...)
			}
			if !bytes.Equal(logical, payload[start:]) {
				t.Fatal("range missed data or included padding")
			}
			if spans, err := layout.Range(^uint64(0), 1); err != nil || len(spans) != 0 {
				t.Fatalf("out-of-range read: %v, %v", spans, err)
			}
		}
	}
}

func TestInvalidLayoutAndFragmentSize(t *testing.T) {
	for _, invalid := range []int{-1, MaxChunkSize + 1} {
		if _, err := NewLayout(Scheme{2, 1}, invalid); err == nil {
			t.Fatalf("accepted invalid size %d", invalid)
		}
	}
	if _, err := NewLayout(Scheme{3, 1}, 10); err == nil {
		t.Fatal("accepted unversioned scheme")
	}
	layout, err := NewLayout(Scheme{2, 1}, 10)
	if err != nil {
		t.Fatal(err)
	}
	if err := layout.Reconstruct([][]byte{make([]byte, 5), make([]byte, 4), nil}, true); err == nil {
		t.Fatal("accepted wrongly sized fragment")
	}
}

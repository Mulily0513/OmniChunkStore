package ec

import "fmt"

const (
	LayoutVersion = 1
	MaxChunkSize  = 4 << 20
)

type Scheme struct {
	Data, Parity int
}

func (scheme Scheme) Supported() bool {
	switch scheme {
	case Scheme{2, 1}, Scheme{4, 2}, Scheme{8, 2}:
		return true
	default:
		return false
	}
}

type Layout struct {
	scheme        Scheme
	originalBytes int
	fragmentBytes int
}

func NewLayout(scheme Scheme, originalBytes int) (Layout, error) {
	if !scheme.Supported() || originalBytes < 0 || originalBytes > MaxChunkSize {
		return Layout{}, fmt.Errorf("invalid EC layout: %d+%d, %d bytes", scheme.Data, scheme.Parity, originalBytes)
	}
	return Layout{scheme, originalBytes, (originalBytes + scheme.Data - 1) / scheme.Data}, nil
}

func (layout Layout) Scheme() Scheme    { return layout.scheme }
func (layout Layout) OriginalSize() int { return layout.originalBytes }
func (layout Layout) FragmentSize() int { return layout.fragmentBytes }
func (layout Layout) FragmentCount() int {
	return layout.scheme.Data + layout.scheme.Parity
}

type Span struct {
	Index, Offset, Length int
}

func (layout Layout) Range(offset uint64, length int) ([]Span, error) {
	if !layout.scheme.Supported() || length < 0 {
		return nil, fmt.Errorf("invalid EC read range: offset %d, length %d", offset, length)
	}
	if length == 0 || offset >= uint64(layout.originalBytes) {
		return nil, nil
	}
	position := int(offset)
	if available := layout.originalBytes - position; length > available {
		length = available
	}
	var spans []Span
	for length > 0 {
		index, start := position/layout.fragmentBytes, position%layout.fragmentBytes
		count := layout.fragmentBytes - start
		if count > length {
			count = length
		}
		spans = append(spans, Span{index, start, count})
		position += count
		length -= count
	}
	return spans, nil
}

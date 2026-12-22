package transport

import (
	"testing"

	"github.com/gostdlib/base/concurrency/sync"

	"github.com/johnsiilver/splat/buffers"
)

// TestPad checks that Pad returns pad zero bytes and that appending to its result never writes into the array every
// Vec's pad shares: a later Pad of any Vec is still all zero.
func TestPad(t *testing.T) {
	t.Parallel()

	ctx := t.Context()
	tests := []struct {
		name string
		pad  int
	}{
		{name: "Success: an empty pad appended to leaves later pads zero", pad: 0},
		{name: "Success: a 3-byte pad appended to leaves later pads zero", pad: 3},
		{name: "Success: a MaxPad pad appended to leaves later pads zero", pad: MaxPad},
	}
	for _, test := range tests {
		v := NewOwnedVec(buffers.Get(ctx, sync.NextOwner(), 1), buffers.Buffer{}, test.pad)
		p := v.Pad()
		if len(p) != test.pad {
			t.Errorf("TestPad(%s): len(Pad()) = %d, want %d", test.name, len(p), test.pad)
		}
		_ = append(p, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF)

		later := NewOwnedVec(buffers.Get(ctx, sync.NextOwner(), 1), buffers.Buffer{}, MaxPad)
		for i, b := range later.Pad() {
			if b != 0 {
				t.Errorf("TestPad(%s): a later Pad()[%d] = %#x, want 0", test.name, i, b)
			}
		}
		if zeroPad[MaxPad] != 0 {
			t.Errorf("TestPad(%s): the shared pad array's spare byte = %#x, want 0", test.name, zeroPad[MaxPad])
		}
		v.Release(ctx)
		later.Release(ctx)
	}
}

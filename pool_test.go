package yamux

import (
	"bytes"
	"testing"

	gsync "github.com/gostdlib/base/concurrency/sync"
	"github.com/kylelemons/godebug/pretty"

	"github.com/johnsiilver/splat/buffers"
)

// panicked runs f and reports whether it panicked. The panic value is never inspected: a panic means "die", and which
// check fired is not something a row classifies.
func panicked(f func()) (did bool) {
	defer func() {
		did = recover() != nil
	}()
	f()
	return false
}

func TestTakeQueued(t *testing.T) {
	t.Parallel()

	ctx := t.Context()

	tests := []struct {
		name string
		// op is the row's one operation, given the sender's handle (queued) and the send loop's (taken).
		op        func(queued, taken buffers.Buffer)
		wantPanic bool
	}{
		{
			name: "Success: the send loop's handle from takeQueued reads the frame",
			op:   func(_, taken buffers.Buffer) { _ = taken.Bytes() },
		},
		{
			name: "Success: the send loop's handle from takeQueued releases the frame",
			op:   func(_, taken buffers.Buffer) { taken.Release(ctx) },
		},
		{
			name:      "Error: after the send loop takes a queued frame, the sender's handle cannot Release it",
			op:        func(queued, _ buffers.Buffer) { queued.Release(ctx) },
			wantPanic: true,
		},
	}

	for _, test := range tests {
		s := &Session{sendOwner: gsync.NextOwner()}
		queued := buffers.Get(ctx, gsync.NextOwner(), headerSize)
		taken := s.takeQueued(queued)

		did := panicked(func() { test.op(queued, taken) })
		switch {
		case did && !test.wantPanic:
			t.Errorf("TestTakeQueued(%s): got panic, want no panic", test.name)
		case !did && test.wantPanic:
			t.Errorf("TestTakeQueued(%s): got no panic, want panic", test.name)
		}
	}
}

func TestSegmentedBufferRelease(t *testing.T) {
	t.Parallel()

	data := []byte("0123456789")

	tests := []struct {
		name string
		// reads holds the size of each Read call's buffer, in order.
		reads []int
		want  [][]byte
	}{
		{
			name:  "Success: reading a segment in one read returns all its bytes and releases the segment",
			reads: []int{10},
			want:  [][]byte{data},
		},
		{
			name:  "Success: reading a segment in two parts returns all its bytes, and the second read returns the remaining bytes",
			reads: []int{4, 10},
			want:  [][]byte{data[:4], data[4:]},
		},
	}

	for _, test := range tests {
		s := newSegmentedBuffer(1024)
		var scratch [coalesceMax]byte
		if err := s.Append(t.Context(), bytes.NewReader(data), uint32(len(data)), scratch[:]); err != nil {
			t.Errorf("TestSegmentedBufferRelease(%s): Append: got err == %s, want err == nil", test.name, err)
			continue
		}

		var got [][]byte
		for _, size := range test.reads {
			p := make([]byte, size)
			var n int
			var err error
			if panicked(func() { n, err = s.Read(t.Context(), p) }) {
				t.Errorf("TestSegmentedBufferRelease(%s): Read(%d bytes) panicked, want no panic", test.name, size)
				break
			}
			if err != nil {
				t.Errorf("TestSegmentedBufferRelease(%s): Read(%d bytes): got err == %s, want err == nil", test.name, size, err)
				break
			}
			got = append(got, p[:n])
		}
		if diff := pretty.Compare(test.want, got); diff != "" {
			t.Errorf("TestSegmentedBufferRelease(%s): reads: -want +got:\n%s", test.name, diff)
		}
		if s.Len() != 0 || !s.b[0].IsZero() {
			t.Errorf("TestSegmentedBufferRelease(%s): got Len %d, slot zero %t after reading everything, want 0 and true", test.name, s.Len(), s.b[0].IsZero())
		}
	}
}

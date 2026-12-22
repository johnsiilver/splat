package yamux

import (
	"math"
	"sync/atomic"
	"testing"
	"time"

	"github.com/gostdlib/base/values/sizes"
)

func TestIncrSendWindow(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name    string
		update  uint32
		wantErr bool
	}{
		{name: "Success: a window update that keeps the send window under 4 GiB is applied and the session stays open", update: sizes.MiB},
		{name: "Success: a window update that takes the send window to exactly math.MaxUint32 is applied", update: math.MaxUint32 - initialStreamWindow},
		{
			name:    "Error: a window update that would take the send window past math.MaxUint32 ends the session",
			update:  math.MaxUint32 - initialStreamWindow + 1,
			wantErr: true,
		},
	}

	for _, test := range tests {
		sess, peer, recorded := rawSession(t, false, quietConfig(), &fakeMemory{})
		writeFrames(t, peer, encode(typeWindowUpdate, flagSYN, 1, 0))
		stream, err := acceptWithin(t, sess)
		if err != nil {
			t.Fatalf("TestIncrSendWindow(%s): AcceptStream: %s", test.name, err)
		}
		writeFrames(t, peer, encode(typeWindowUpdate, 0, 1, test.update))
		// The overflow is the session's close error (ErrSendWindowOverflow); no caller branches on its type, so the test
		// checks only that the session closed and the window was left alone. The protocol-error GoAway the close writes
		// is checked by TestRecv.
		_, open := barrier(t, peer, recorded)

		switch {
		case open && test.wantErr:
			t.Errorf("TestIncrSendWindow(%s): got the session open, want it closed", test.name)
			continue
		case !open && !test.wantErr:
			t.Errorf("TestIncrSendWindow(%s): got the session closed, want it open", test.name)
			continue
		case open:
			if got, want := atomic.LoadUint32(&stream.sendWindow), uint32(initialStreamWindow)+test.update; got != want {
				t.Errorf("TestIncrSendWindow(%s): got send window %d, want %d", test.name, got, want)
			}
			continue
		}

		if !within(5*time.Second, sess.IsClosed) {
			t.Errorf("TestIncrSendWindow(%s): the session did not close", test.name)
		}
		if got := atomic.LoadUint32(&stream.sendWindow); got != initialStreamWindow {
			t.Errorf("TestIncrSendWindow(%s): got send window %d after the refused update, want it unchanged at %d", test.name, got, initialStreamWindow)
		}
	}
}

func TestChunkLen(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name    string
		window  uint32
		need    uint32
		maxData uint32
		remain  int
		want    uint32
	}{
		{name: "Success: the bytes left are the smallest bound", window: 1000, need: 129, maxData: 500, remain: 100, want: 100},
		{name: "Success: the window left after the reserve is the smallest bound", window: 300, need: 129, maxData: 500, remain: 1000, want: 172},
		{name: "Success: maxData is the smallest bound", window: 1000, need: 129, maxData: 500, remain: 1000, want: 500},
		{name: "Success: exactly 4 GiB left is clamped, not truncated to 0", window: math.MaxUint32, need: 1, maxData: 65524, remain: 1 << 32, want: 65524},
		{name: "Success: 8 GiB left with no other bound clamps to math.MaxUint32", window: math.MaxUint32, need: 1, maxData: math.MaxUint32, remain: 1 << 33, want: math.MaxUint32},
		{name: "Success: exactly math.MaxUint32 left is kept", window: math.MaxUint32, need: 1, maxData: math.MaxUint32, remain: math.MaxUint32, want: math.MaxUint32},
	}

	for _, test := range tests {
		if got := chunkLen(test.window, test.need, test.maxData, test.remain); got != test.want {
			t.Errorf("TestChunkLen(%s): got %d, want %d", test.name, got, test.want)
		}
	}
}

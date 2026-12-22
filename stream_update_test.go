package yamux

import (
	"testing"
	"time"

	"github.com/gostdlib/base/values/sizes"
)

// TestReadUpdatePastDeadline checks that a Read that took its bytes sends the window update they free even when the
// stream's read deadline has passed. Read returns the bytes either way (it ignores the update's result), and the
// receive cap already counts the credit, so an update dropped at the deadline was lost for good: the peer's send window
// stayed short and its next large write stalled. Python twin: test_yamux_take_then_update_cancelled (the update is sent
// from a task the cancelled read leaves behind).
func TestReadUpdatePastDeadline(t *testing.T) {
	t.Parallel()

	const n = 200 * sizes.KiB
	tests := []struct {
		name string
		// pastDeadline sets the read deadline in the past once the bytes are buffered.
		pastDeadline bool
	}{
		{name: "Success: no read deadline: the window update is sent"},
		{name: "Success: the read deadline has passed: the window update is still sent", pastDeadline: true},
	}

	for _, test := range tests {
		sess, stream, peer, recorded := startReadPeer(t, encode(typeData, 0, 1, n))
		waitFor(t, "200 KiB buffered", func() bool { return stream.recvBuf.Len() == n })
		if test.pastDeadline {
			if err := stream.SetReadDeadline(time.Now().Add(-time.Second)); err != nil {
				t.Fatalf("TestReadUpdatePastDeadline(%s): SetReadDeadline: %s", test.name, err)
			}
		}
		buf := make([]byte, n)
		got := 0
		for got < n {
			m, err := stream.Read(buf[got:])
			if err != nil {
				t.Fatalf("TestReadUpdatePastDeadline(%s): Read after %d bytes: got err == %s, want err == nil", test.name, got, err)
			}
			got += m
		}

		sent := false
		timeout := time.After(2 * time.Second)
	WAIT:
		for !sent {
			select {
			case hdr, ok := <-recorded:
				if !ok {
					break WAIT
				}
				sent = hdr.MsgType() == typeWindowUpdate && hdr.StreamID() == stream.id && hdr.Length() > 0
			case <-timeout:
				break WAIT
			}
		}
		if !sent {
			t.Errorf("TestReadUpdatePastDeadline(%s): no window update for the %d bytes read, want one", test.name, n)
		}
		_ = peer.Close()
		_ = sess.Close()
	}
}

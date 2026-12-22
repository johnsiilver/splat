package yamux

import (
	"io"
	"net"
	"testing"
	"time"

	gsync "github.com/gostdlib/base/concurrency/sync"
	"github.com/gostdlib/base/context"
	"github.com/gostdlib/base/values/sizes"

	"github.com/johnsiilver/splat/buffers"
)

// gatedConn passes writes through until armed closes; after that it lets gateAfter more bytes through and then blocks
// until release closes. It stalls the peer's DATA frame part-way, so the reader's direct fill is claimed and running.
type gatedConn struct {
	net.Conn
	gateAfter int
	sent      int
	gated     bool
	armed     chan struct{}
	release   chan struct{}
}

func (g *gatedConn) Write(b []byte) (int, error) {
	select {
	case <-g.armed:
	default:
		return g.Conn.Write(b)
	}
	total := 0
	for len(b) > 0 {
		if !g.gated && g.sent >= g.gateAfter {
			g.gated = true
			<-g.release
		}
		n := len(b)
		if n > 1024 {
			n = 1024
		}
		w, err := g.Conn.Write(b[:n])
		total += w
		g.sent += w
		if err != nil {
			return total, err
		}
		b = b[n:]
	}
	return total, nil
}

// abandonPair returns a client stream cs and the server stream ss it opened (one byte already exchanged), the server
// session, and the gate on the client's writes.
func abandonPair(t *testing.T) (*gatedConn, *Stream, *Stream, *Session) {
	t.Helper()

	c1, c2 := net.Pipe()
	gc := &gatedConn{Conn: c1, gateAfter: 12 + 2048, armed: make(chan struct{}), release: make(chan struct{})}
	cfg := DefaultConfig()
	cfg.EnableKeepAlive = false
	cli, err := Client(t.Context(), gc, cfg, nil)
	if err != nil {
		t.Fatalf("%s: abandonPair: Client: %s", t.Name(), err)
	}
	srv, err := Server(t.Context(), c2, cfg, nil)
	if err != nil {
		t.Fatalf("%s: abandonPair: Server: %s", t.Name(), err)
	}
	t.Cleanup(func() {
		cli.Close()
		srv.Close()
	})
	cs, err := cli.OpenStream(t.Context())
	if err != nil {
		t.Fatalf("%s: abandonPair: OpenStream: %s", t.Name(), err)
	}
	if _, err := cs.Write([]byte("x")); err != nil {
		t.Fatalf("%s: abandonPair: Write: %s", t.Name(), err)
	}
	ss, err := srv.AcceptStream()
	if err != nil {
		t.Fatalf("%s: abandonPair: AcceptStream: %s", t.Name(), err)
	}
	if _, err := ss.Read(make([]byte, 1)); err != nil {
		t.Fatalf("%s: abandonPair: Read: %s", t.Name(), err)
	}
	return gc, cs, ss, srv
}

// TestAbandonResetsPeer pins that a ReadDirect whose deadline fires while its parked buffer is being filled resets the
// stream: the peer's next Write fails at once instead of parking on a window that never reopens (the bytes it sent
// would otherwise sit unreadable in the reader's buffer), and the reader's session drops the stream. A Read that
// completes is the control: the stream stays open and the peer's Write goes through.
func TestAbandonResetsPeer(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name string
		// abandon fires the reader's deadline mid-fill; otherwise the gate opens and the Read completes.
		abandon     bool
		wantErr     bool
		wantStreams int
	}{
		{name: "Success: a Read that completes leaves the stream open and the peer's Write goes through", wantStreams: 1},
		{name: "Error: a Read abandoned mid-fill resets the stream and the peer's next Write fails", abandon: true, wantErr: true},
	}

	for _, test := range tests {
		gc, cs, ss, srv := abandonPair(t)
		pool := context.Pool(t.Context())

		readDone := make(chan error, 1)
		if !pool.Default().Submit(t.Context(), func() {
			// Half the frame: the rest of it arrives after the buffer is full (readDirect's remainder).
			_, out, err := ss.ReadDirect(buffers.Get(t.Context(), gsync.NextOwner(), 32*sizes.KiB))
			out.Release(t.Context())
			readDone <- err
		}) {
			t.Fatalf("TestAbandonResetsPeer: Submit refused the work")
		}
		deadline := time.Now().Add(5 * time.Second)
		for !slotParked(ss) && time.Now().Before(deadline) {
			time.Sleep(time.Millisecond)
		}
		close(gc.armed)
		writeDone := make(chan error, 1)
		if !pool.Default().Submit(t.Context(), func() {
			_, err := cs.Write(make([]byte, 64*sizes.KiB))
			writeDone <- err
		}) {
			t.Fatalf("TestAbandonResetsPeer: Submit refused the work")
		}
		for !slotClaimed(ss) && time.Now().Before(deadline) {
			time.Sleep(time.Millisecond)
		}
		if !slotClaimed(ss) {
			t.Fatalf("TestAbandonResetsPeer(%s): the peer's DATA frame never claimed the parked buffer", test.name)
		}
		// The abandoning Read must have returned before the gate opens: with the fill still stalled it can only find
		// the slot claimed and unfilled, so it abandons. Opening the gate first would let the fill finish and the Read
		// return its bytes instead.
		var readErr error
		switch {
		case test.abandon:
			_ = ss.SetReadDeadline(time.Now())
			readErr = <-readDone
			close(gc.release)
			if readErr == nil {
				t.Fatalf("TestAbandonResetsPeer(%s): Read: got err == nil, want the deadline's error", test.name)
			}
		default:
			close(gc.release)
			if readErr = <-readDone; readErr != nil {
				t.Fatalf("TestAbandonResetsPeer(%s): Read: got err == %s, want err == nil", test.name, readErr)
			}
		}
		<-writeDone

		// The reader drains what is left so the control's peer has window for the next Write.
		if !test.abandon {
			if !pool.Default().Submit(t.Context(), func() { io.Copy(io.Discard, ss) }) {
				t.Fatalf("TestAbandonResetsPeer: Submit refused the work")
			}
		}
		_ = cs.SetWriteDeadline(time.Now().Add(3 * time.Second))
		start := time.Now()
		_, err := cs.Write(make([]byte, sizes.MiB))
		elapsed := time.Since(start)
		switch {
		case err == nil && test.wantErr:
			t.Errorf("TestAbandonResetsPeer(%s): peer Write: got err == nil, want err != nil", test.name)
		case err != nil && !test.wantErr:
			t.Errorf("TestAbandonResetsPeer(%s): peer Write: got err == %s, want err == nil", test.name, err)
		case err != nil && elapsed > time.Second:
			t.Errorf("TestAbandonResetsPeer(%s): peer Write failed after %v, want within 1s (it parked: no reset reached it)", test.name, elapsed)
		}

		// The reader's session drops an abandoned stream (cleanup), and keeps an open one.
		for srv.NumStreams() != test.wantStreams && time.Now().Before(start.Add(time.Second)) {
			time.Sleep(time.Millisecond)
		}
		if got := srv.NumStreams(); got != test.wantStreams {
			t.Errorf("TestAbandonResetsPeer(%s): reader session holds %d streams, want %d", test.name, got, test.wantStreams)
		}
		// The rest of the abandoned frame is read off the connection and dropped, never retained in the receive buffer.
		// fillDone clears the abandoned slot only after the remainder was handled, so wait for that first.
		if test.abandon {
			for slotClaimed(ss) && time.Now().Before(start.Add(5*time.Second)) {
				time.Sleep(time.Millisecond)
			}
			if slotClaimed(ss) {
				t.Fatalf("TestAbandonResetsPeer(%s): the abandoned fill never ended", test.name)
			}
			if n := ss.recvBuf.Len(); n != 0 {
				t.Errorf("TestAbandonResetsPeer(%s): the abandoned stream retains %d bytes nobody can read", test.name, n)
			}
		}
	}
}

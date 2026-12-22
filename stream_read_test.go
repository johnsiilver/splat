package yamux

import (
	"bytes"
	"io"
	"net"
	"testing"
	"time"

	"github.com/gostdlib/base/context"
	"github.com/gostdlib/base/values/sizes"

	"github.com/johnsiilver/splat/errors"
)

// recordFrames reads every frame the client writes on conn, dropping DATA payloads, and sends each header on the
// returned channel. The channel closes when conn does. Call it from the test goroutine: it fails t when the read loop
// cannot be submitted.
func recordFrames(ctx context.Context, t *testing.T, conn net.Conn) <-chan header {
	t.Helper()
	out := make(chan header, 4096)
	// A read loop that parks until conn closes: it goes on the package's default pool, never a Limited one, whose slot it
	// would hold for good (t.Context() carries no pool, so context.Pool is that default pool already).
	ok := context.Pool(ctx).Default().Submit(ctx, func() {
		defer close(out)
		for {
			var hdr header
			if _, err := io.ReadFull(conn, hdr[:]); err != nil {
				return
			}
			if hdr.MsgType() == typeData && hdr.Length() > 0 {
				if _, err := io.CopyN(io.Discard, conn, int64(hdr.Length())); err != nil {
					return
				}
			}
			out <- hdr
		}
	})
	if !ok {
		t.Fatalf("%s: recordFrames: Submit: the read loop was not started", t.Name())
	}
	return out
}

// waitFor polls cond every millisecond and fails the test if it is not true within 5 seconds.
func waitFor(t *testing.T, what string, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for !cond() {
		if time.Now().After(deadline) {
			t.Fatalf("%s: waitFor: %s: not reached within 5s", t.Name(), what)
		}
		time.Sleep(time.Millisecond)
	}
}

// readStateIs reports whether the stream's read half is in state want.
func readStateIs(stream *Stream, want halfStreamState) func() bool {
	return func() bool {
		stream.stateLock.Lock()
		defer stream.stateLock.Unlock()
		return stream.readState == want
	}
}

// startReadPeer opens stream 1 from a Go client session against a hand-written peer that ACKs it and writes frames.
func startReadPeer(t *testing.T, frames ...header) (*Session, *Stream, net.Conn, <-chan header) {
	t.Helper()
	clientConn, peerConn := net.Pipe()
	config := DefaultConfig()
	config.EnableKeepAlive = false
	sess, err := Client(t.Context(), clientConn, config, nil)
	if err != nil {
		t.Fatalf("%s: startReadPeer: Client: %v", t.Name(), err)
	}
	recorded := recordFrames(t.Context(), t, peerConn)
	stream, err := sess.OpenStream(t.Context())
	if err != nil {
		t.Fatalf("%s: startReadPeer: OpenStream: %v", t.Name(), err)
	}
	ack := encode(typeWindowUpdate, flagACK, 1, 0)
	if _, err := peerConn.Write(ack[:]); err != nil {
		t.Fatalf("%s: startReadPeer: peer write: %v", t.Name(), err)
	}
	for _, f := range frames {
		buf := f[:]
		if f.MsgType() == typeData && f.Length() > 0 {
			buf = append(buf, make([]byte, f.Length())...)
		}
		if _, err := peerConn.Write(buf); err != nil {
			t.Fatalf("%s: startReadPeer: peer write: %v", t.Name(), err)
		}
	}
	return sess, stream, peerConn, recorded
}

// TestStreamRead covers what a stream still reads when its peer finishes: the peer sends 200 KiB on stream 1, with
// or without FIN, and may hang up. Reading in 16 KiB chunks passes the half-window point, where Read wants to send a
// window update.
func TestStreamRead(t *testing.T) {
	t.Parallel()

	const n = 200 * 1024
	data := encode(typeData, 0, 1, n)
	fin := encode(typeData, flagFIN, 1, 0)

	tests := []struct {
		name   string
		frames []header
		hangUp bool
		// wantN is the number of bytes read before the read error.
		wantN int
		// wantErr means the read ends in an error other than io.EOF.
		wantErr bool
		// wantNoUpdate means the client sends no window update for stream 1 once the peer's FIN arrived.
		wantNoUpdate bool
		// readState is the state the stream's read half reaches before reading starts.
		readState halfStreamState
	}{
		{
			name:      "Success: the peer sends FIN then hangs up: every byte, then EOF",
			frames:    []header{data, fin},
			hangUp:    true,
			wantN:     n,
			readState: halfClosed,
		},
		{
			name:         "Success: the peer sends FIN and stays: every byte, then EOF, and no window update after FIN",
			frames:       []header{data, fin},
			wantN:        n,
			wantNoUpdate: true,
			readState:    halfClosed,
		},
		{
			name:      "Error: the session ends with no FIN: the next read reports the reset at once, bytes still buffered",
			frames:    []header{data},
			hangUp:    true,
			wantErr:   true,
			readState: halfReset,
		},
	}

	for _, test := range tests {
		sess, stream, peerConn, recorded := startReadPeer(t, test.frames...)
		if test.hangUp {
			peerConn.Close()
		}
		// The FIN and the force-close at session end are both applied asynchronously: wait for the read half to get there.
		waitFor(t, "TestStreamRead("+test.name+")", readStateIs(stream, test.readState))

		stream.SetReadDeadline(time.Now().Add(5 * time.Second))
		got, buf := 0, make([]byte, 16*1024)
		var err error
		for err == nil {
			var k int
			k, err = stream.Read(buf)
			got += k
		}
		switch {
		case err == io.EOF && test.wantErr:
			t.Errorf("TestStreamRead(%s): got io.EOF after %d bytes, want a reset error", test.name, got)
		case err != io.EOF && !test.wantErr:
			t.Errorf("TestStreamRead(%s): got err == %s after %d bytes, want io.EOF", test.name, err, got)
		}
		if got != test.wantN {
			t.Errorf("TestStreamRead(%s): read %d bytes, want %d", test.name, got, test.wantN)
		}

		if test.wantNoUpdate {
			checkNoUpdateBeforeBarrier(t, test.name, sess, recorded)
		}
		sess.Close()
		peerConn.Close()
	}
}

// checkNoUpdateBeforeBarrier opens stream 3 as a barrier: frames leave through the session's FIFO send queue, so
// any window update the reads above queued for stream 1 reaches the peer before stream 3's WINDOW_UPDATE|SYN.
func checkNoUpdateBeforeBarrier(t *testing.T, name string, sess *Session, recorded <-chan header) {
	t.Helper()
	if _, err := sess.OpenStream(t.Context()); err != nil {
		t.Fatalf("TestStreamRead(%s): barrier OpenStream: %v", name, err)
	}
	timeout := time.After(5 * time.Second)
	for {
		select {
		case hdr, ok := <-recorded:
			if !ok {
				t.Fatalf("TestStreamRead(%s): connection closed before the barrier", name)
			}
			if hdr.MsgType() == typeWindowUpdate && hdr.StreamID() == 3 && hdr.Flags()&flagSYN != 0 {
				return
			}
			if hdr.MsgType() == typeWindowUpdate && hdr.StreamID() == 1 && hdr.Flags()&flagSYN == 0 && hdr.Length() > 0 {
				t.Errorf("TestStreamRead(%s): client sent a window update of %d after the peer's FIN", name, hdr.Length())
			}
		case <-timeout:
			t.Fatalf("TestStreamRead(%s): barrier not seen within 5s", name)
		}
	}
}

// TestStreamReadUpdateFails checks that bytes already read are returned with a nil error when the window update
// they trigger cannot be sent. The peer stops reading, so the client's send loop blocks on the pipe; writes on a
// second stream fill the 64-slot send queue; the update then waits out the read deadline.
func TestStreamReadUpdateFails(t *testing.T) {
	t.Parallel()

	const n = 200 * 1024
	clientConn, peerConn := net.Pipe()
	defer peerConn.Close()
	config := DefaultConfig()
	config.EnableKeepAlive = false
	sc := &stallConn{Conn: clientConn}
	sess, err := Client(t.Context(), sc, config, nil)
	if err != nil {
		t.Fatalf("TestStreamReadUpdateFails: Client: %v", err)
	}
	defer sess.Close()

	stream, err := sess.OpenStream(t.Context())
	if err != nil {
		t.Fatalf("TestStreamReadUpdateFails: OpenStream: %v", err)
	}
	// Read until stream 1's SYN (an RTT ping may come first), then never read again. peerRead counts the bytes read,
	// so the test can tell when the send loop is parked in a write the peer will never read.
	var peerRead int64
	for {
		var hdr header
		k, err := io.ReadFull(peerConn, hdr[:])
		if err != nil {
			t.Fatalf("TestStreamReadUpdateFails: peer read: %v", err)
		}
		peerRead += int64(k)
		if hdr.MsgType() == typeWindowUpdate && hdr.StreamID() == 1 && hdr.Flags()&flagSYN != 0 {
			break
		}
	}
	ack := encode(typeWindowUpdate, flagACK, 1, 0)
	data := encode(typeData, 0, 1, n)
	if _, err := peerConn.Write(append(append(ack[:], data[:]...), make([]byte, n)...)); err != nil {
		t.Fatalf("TestStreamReadUpdateFails: peer write: %v", err)
	}

	filler, err := sess.OpenStream(t.Context())
	if err != nil {
		t.Fatalf("TestStreamReadUpdateFails: filler OpenStream: %v", err)
	}
	ok := context.Pool(t.Context()).Submit(t.Context(), func() {
		// Each one-byte write queues a frame; the queue fills and the last writes block until the session closes.
		for i := 0; i < 2*sendQueueCap; i++ {
			if _, err := filler.Write([]byte{0}); err != nil {
				return
			}
		}
	})
	if !ok {
		t.Fatalf("TestStreamReadUpdateFails: Submit: the filler was not started")
	}
	// The queue is full for good only once the send loop parked in its write: before that, its first take frees up to
	// maxCoalesce slots, and control frames fillCtrlLane queued are taken instead of parking.
	waitFor(t, "TestStreamReadUpdateFails: send loop parked in its write", sc.parked(peerRead))
	waitFor(t, "TestStreamReadUpdateFails: send queue full", func() bool { return sess.queue.length() >= sendQueueCap })
	// The window update rides the control lane: fill it too, so the update parks and misses its deadline.
	fillCtrlLane(t, sess)
	waitFor(t, "TestStreamReadUpdateFails: stream 1 data buffered", func() bool { return stream.recvBuf.Len() == n })

	stream.SetReadDeadline(time.Now().Add(200 * time.Millisecond))
	buf := make([]byte, 16*1024)
	// The window update is due once half the window is free: on the read that brings the total to 128 KiB.
	for read := 0; read < 128*1024; {
		k, err := stream.Read(buf)
		if k != len(buf) || err != nil {
			t.Fatalf("TestStreamReadUpdateFails: Read after %d bytes: got (%d, %v), want (%d, nil)", read, k, err, len(buf))
		}
		read += k
	}
}

// TestStreamReadZeroLength checks that a zero-length Read returns at once, even with nothing buffered.
func TestStreamReadZeroLength(t *testing.T) {
	t.Parallel()

	sess, stream, peerConn, _ := startReadPeer(t)
	defer peerConn.Close()
	defer sess.Close()

	stream.SetReadDeadline(time.Now().Add(time.Second))
	k, err := stream.Read(nil)
	if k != 0 || err != nil {
		t.Errorf("TestStreamReadZeroLength: got (%d, %v), want (0, nil)", k, err)
	}
}

// TestRead pins that Read is an ordinary net.Conn read: it never parks the caller's slice for direct delivery, so
// nothing writes into the slice once Read has returned, also when the deadline fires while a DATA frame is mid-way.
func TestRead(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name string
		run  func(t *testing.T, p *rawPeer) error
	}{
		{name: "Success: a waiting 8 KiB Read gets an 8 KiB frame through the receive buffer, never direct", run: readNoPark},
		{name: "Error: a Read whose deadline fires mid-frame returns ErrTimeout and its slice is never written afterwards", run: readTimeoutMidFrame},
	}

	for _, test := range tests {
		p := newRawPeer(t)
		if err := test.run(t, p); err != nil {
			t.Errorf("TestRead(%s): %s", test.name, err)
		}
	}
}

func readNoPark(t *testing.T, p *rawPeer) error {
	ctx := t.Context()
	b := make([]byte, 8*sizes.KiB)
	ch := readAsync(ctx, p.stream, b)
	// The Read must never publish its slice; looking for a park also gives it time to block before the frame comes.
	if within(50*time.Millisecond, func() bool { return slotParked(p.stream) }) {
		return failure("Read parked its slice for direct delivery")
	}
	body := pattern(8*sizes.KiB, 14)
	if err := p.data(body); err != nil {
		return err
	}
	r, ok := waitRead(ch)
	switch {
	case !ok:
		return failure("Read did not return")
	case r.err != nil:
		return r.err
	case !bytes.Equal(b[:r.n], body[:r.n]):
		return failure("Read got the wrong bytes")
	case p.stream.directBytes.Load() != 0:
		return failure("a frame went direct into a plain Read's slice")
	}
	rest := make([]byte, len(body)-r.n)
	if err := readFull(p.stream, rest); err != nil {
		return err
	}
	if !bytes.Equal(rest, body[r.n:]) {
		return failure("the rest of the frame was lost")
	}
	return nil
}

func readTimeoutMidFrame(t *testing.T, p *rawPeer) error {
	// The header of an 8 KiB frame and one byte of it, then the peer stalls.
	body := pattern(8*sizes.KiB, 13)
	if err := p.dataHead(len(body)); err != nil {
		return err
	}
	if _, err := p.conn.Write(body[:1]); err != nil {
		return err
	}
	if err := p.stream.SetReadDeadline(time.Now().Add(100 * time.Millisecond)); err != nil {
		return err
	}
	untouched := bytes.Repeat([]byte{0x58}, len(body))
	b := bytes.Clone(untouched)
	// ErrTimeout is checked by type: net.Conn callers (net/http, bufio users) branch on a timeout to retry the read.
	if n, err := p.stream.Read(b); n != 0 || !errors.Is(err, ErrTimeout) {
		return failure("Read did not time out with nothing read")
	}
	if err := p.stream.SetReadDeadline(time.Time{}); err != nil {
		return err
	}
	// The peer sends the rest of the frame after Read returned: it must land in the receive buffer, not in b.
	if _, err := p.conn.Write(body[1:]); err != nil {
		return err
	}
	if !within(5*time.Second, func() bool { return p.stream.recvBuf.Len() == uint32(len(body)) }) {
		return failure("the frame was not buffered")
	}
	if !bytes.Equal(b, untouched) {
		return failure("the frame was written into the slice of a Read that had already returned")
	}
	got := make([]byte, len(body))
	if err := readFull(p.stream, got); err != nil {
		return err
	}
	if !bytes.Equal(got, body) {
		return failure("the frame read after the timeout is wrong")
	}
	return nil
}

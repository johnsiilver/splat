package yamux

import (
	"io"
	"net"
	"sync/atomic"
	"testing"
	"time"

	"github.com/gostdlib/base/context"

	"github.com/johnsiilver/splat/errors"
)

// stalledSession returns a client session whose peer never reads, so its send loop parks on the first frame it
// writes, and the peer's end of the pipe for writing frames to the session.
func stalledSession(t *testing.T) (*Session, net.Conn) {
	t.Helper()

	conf := DefaultConfig()
	conf.EnableKeepAlive = false
	c1, c2 := net.Pipe()
	sess, err := Client(t.Context(), &stallConn{Conn: c1}, conf, nil)
	if err != nil {
		t.Fatalf("%s: stalledSession: Client: %s", t.Name(), err)
	}
	t.Cleanup(func() {
		sess.Close()
		c1.Close()
		c2.Close()
	})
	return sess, c2
}

// stallConn is the session's end of a pipe whose peer stops reading. It counts the bytes of every Write the send loop
// entered, before the write starts, so a test can tell that the loop is parked in a write for good (parked).
type stallConn struct {
	net.Conn
	entered atomic.Int64
}

// Write implements net.Conn.
func (c *stallConn) Write(b []byte) (int, error) {
	c.entered.Add(int64(len(b)))
	return c.Conn.Write(b)
}

// parked reports whether the send loop is parked in a write for good, given that the peer read peerRead bytes and
// then stopped reading. The send loop is the only writer, so bytes entered past what the peer read belong to a Write
// that can never return. A Write counted only while in flight is not enough: net.Pipe hands the bytes to the reader
// before the Write returns, so a write the peer fully read would still look parked.
func (c *stallConn) parked(peerRead int64) func() bool {
	return func() bool { return c.entered.Load() > peerRead }
}

// fillSendQueue writes on a stream of its own until sess's send queue is full and its send loop is parked in a write,
// then fills the control lane (fillCtrlLane) and the sparse lane (fillSparseLane): every frame a stream sends then
// parks.
func fillSendQueue(t *testing.T, sess *Session) {
	t.Helper()

	filler, err := sess.OpenStream(t.Context())
	if err != nil {
		t.Fatalf("%s: fillSendQueue: OpenStream: %s", t.Name(), err)
	}
	ok := context.Pool(t.Context()).Submit(t.Context(), func() {
		for i := 0; i < 2*sendQueueCap; i++ {
			if _, err := filler.Write([]byte{1}); err != nil {
				return
			}
		}
	})
	if !ok {
		t.Fatalf("%s: fillSendQueue: Submit: the filler was not started", t.Name())
	}
	// The queue is full for good only once the send loop parked in its write: before that, its first take frees up to
	// maxCoalesce slots, and an operation that looked parked on a full queue is queued instead.
	sc := sess.conn.(*stallConn)
	waitFor(t, "fillSendQueue: send loop parked in its write", sc.parked(0))
	waitFor(t, "fillSendQueue: send queue full", func() bool { return sess.queue.length() >= sendQueueCap })
	fillCtrlLane(t, sess)
	fillSparseLane(t, sess)
}

// fillSparseLane fills sess's sparse lane with one-byte Writes of new streams, so a small frame of a stream whose run
// has room goes to the (full) data lane and parks too. The send loop must be parked in its write.
func fillSparseLane(t *testing.T, sess *Session) {
	t.Helper()

	nsparse := func() int {
		sess.queue.mu.Lock()
		defer sess.queue.mu.Unlock()
		return sess.queue.nsparse
	}
	for i := 0; i < sparseCap && nsparse() < sparseCap; i++ {
		s, err := sess.OpenStream(t.Context())
		if err != nil {
			t.Fatalf("%s: fillSparseLane: OpenStream: %s", t.Name(), err)
		}
		if _, err := s.Write([]byte{1}); err != nil {
			t.Fatalf("%s: fillSparseLane: Write: %s", t.Name(), err)
		}
	}
	if n := nsparse(); n < sparseCap {
		t.Fatalf("%s: fillSparseLane: sparse lane holds items of %d streams, want %d", t.Name(), n, sparseCap)
	}
}

// fillCtrlLane fills sess's control lane with header-only window updates, so a window update, SYN or RST parks too.
// The send loop must be parked in its write, so nothing takes them.
func fillCtrlLane(t *testing.T, sess *Session) {
	t.Helper()

	for i := 0; i < ctrlQueueCap; i++ {
		if !sess.tryQueue(nil, encode(typeWindowUpdate, 0, 0, 0)) {
			break
		}
	}
	sess.queue.mu.Lock()
	n := len(sess.queue.ctrl)
	sess.queue.mu.Unlock()
	if n < ctrlQueueCap {
		t.Fatalf("%s: fillCtrlLane: control lane holds %d frames, want %d", t.Name(), n, ctrlQueueCap)
	}
}

// inboundLen is what the peer sends on the inbound stream: past half the initial window, so reading it all makes
// Read send a window update.
const inboundLen = 200 * 1024

// inboundStream has the peer open stream 2 with inboundLen bytes of data and returns the session's side of it.
func inboundStream(t *testing.T, sess *Session, peer net.Conn) *Stream {
	t.Helper()

	hdr := encode(typeData, flagSYN, 2, inboundLen)
	if _, err := peer.Write(append(hdr[:], make([]byte, inboundLen)...)); err != nil {
		t.Fatalf("%s: inboundStream: peer write: %s", t.Name(), err)
	}
	s, err := sess.AcceptStream()
	if err != nil {
		t.Fatalf("%s: inboundStream: AcceptStream: %s", t.Name(), err)
	}
	return s
}

// TestCleanup checks that the close path's cleanup never strands an operation parked in the session's send queue: it
// expires the stream's deadlines instead of cancelling them, so a parked Write or a Read sending its window update
// returns at once rather than waiting for the session to die.
func TestCleanup(t *testing.T) {
	// Not parallel: every row asserts that a parked operation returns within a wall-time bound.

	tests := []struct {
		name string
		// fill fills both lanes of the session's send queue before the operation starts, so the operation parks in
		// sendMsg.
		fill bool
		// read reads all of an inbound stream's data (which makes Read send a window update) instead of a Write.
		read    bool
		wantN   int
		wantErr bool
	}{
		{
			name:  "Success: a Write with room on the send queue completes",
			wantN: 1,
		},
		{
			name:    "Error: a Write parked on a full send queue ends once cleanup runs, not at its 30 s deadline",
			fill:    true,
			wantErr: true,
		},
		{
			name:  "Success: a Read parked sending its window update on a full send queue returns its data once cleanup runs",
			fill:  true,
			read:  true,
			wantN: inboundLen,
		},
	}

	for _, test := range tests {
		sess, peer := stalledSession(t)
		var target *Stream
		switch {
		case test.read:
			target = inboundStream(t, sess, peer)
		default:
			s, err := sess.OpenStream(t.Context())
			if err != nil {
				t.Fatalf("TestCleanup(%s): OpenStream: %s", test.name, err)
			}
			target = s
			target.SetWriteDeadline(time.Now().Add(30 * time.Second))
		}
		if test.fill {
			fillSendQueue(t, sess)
		}

		type result struct {
			n   int
			err error
		}
		done := make(chan result, 1)
		ok := context.Pool(t.Context()).Submit(t.Context(), func() {
			var r result
			switch {
			case test.read:
				r.n, r.err = io.ReadFull(target, make([]byte, inboundLen))
			default:
				r.n, r.err = target.Write([]byte{'x'})
			}
			done <- r
		})
		if !ok {
			t.Fatalf("TestCleanup(%s): Submit: the operation was not started", test.name)
		}
		// cleanup is what the close path runs once both halves are closed. With room on the queue the operation
		// finishes first; on a full queue it is parked in sendMsg when cleanup runs.
		var got result
		switch {
		case test.fill:
			time.Sleep(50 * time.Millisecond) // let the operation park in sendMsg on the full queue
			target.cleanup()
			select {
			case got = <-done:
			case <-time.After(time.Second):
				t.Errorf("TestCleanup(%s): operation still parked 1s after cleanup", test.name)
				continue
			}
		default:
			got = <-done
			target.cleanup()
		}
		switch {
		case got.err == nil && test.wantErr:
			t.Errorf("TestCleanup(%s): got err == nil, want err != nil", test.name)
			continue
		case got.err != nil && !test.wantErr:
			t.Errorf("TestCleanup(%s): got err == %s, want err == nil", test.name, got.err)
			continue
		case got.err != nil:
			continue
		}
		if got.n != test.wantN {
			t.Errorf("TestCleanup(%s): got n == %d, want %d", test.name, got.n, test.wantN)
		}
	}
}

// TestParkedRead checks what ends a Read parked on an empty stream after this side's CloseWrite: the close path both
// notifies the reader and expires its deadline, and the Read must report what closed the stream, never ErrTimeout.
// Each row runs many times because the two signals race only when the close lands as the Read enters its wait.
func TestParkedRead(t *testing.T) {
	t.Parallel()

	const iterations = 300

	tests := []struct {
		name string
		// reset has the peer reset the stream instead of closing it.
		reset   bool
		wantErr bool
	}{
		{
			name: "Success: the peer's FIN ends the parked Read with io.EOF",
		},
		{
			name:    "Error: the peer's RST ends the parked Read with the reset",
			reset:   true,
			wantErr: true,
		},
	}

	for _, test := range tests {
		conf := DefaultConfig()
		conf.EnableKeepAlive = false
		c1, c2 := net.Pipe()
		client, err := Client(t.Context(), c1, conf, nil)
		if err != nil {
			t.Fatalf("TestParkedRead(%s): Client: %s", test.name, err)
		}
		server, err := Server(t.Context(), c2, conf, nil)
		if err != nil {
			t.Fatalf("TestParkedRead(%s): Server: %s", test.name, err)
		}

		for i := 0; i < iterations; i++ {
			cs, err := client.OpenStream(t.Context())
			if err != nil {
				t.Fatalf("TestParkedRead(%s): OpenStream: %s", test.name, err)
			}
			if _, err := cs.Write([]byte{1}); err != nil {
				t.Fatalf("TestParkedRead(%s): Write: %s", test.name, err)
			}
			ss, err := server.AcceptStream()
			if err != nil {
				t.Fatalf("TestParkedRead(%s): AcceptStream: %s", test.name, err)
			}
			if _, err := io.ReadFull(ss, make([]byte, 1)); err != nil {
				t.Fatalf("TestParkedRead(%s): peer Read: %s", test.name, err)
			}
			if err := cs.CloseWrite(); err != nil {
				t.Fatalf("TestParkedRead(%s): CloseWrite: %s", test.name, err)
			}

			done := make(chan error, 1)
			if !context.Pool(t.Context()).Submit(t.Context(), func() {
				_, err := cs.Read(make([]byte, 1))
				done <- err
			}) {
				t.Fatalf("TestParkedRead(%s): Submit: the read was not started", test.name)
			}
			switch {
			case test.reset:
				ss.Reset()
			default:
				ss.Close()
			}
			err = <-done

			if errors.Is(err, ErrTimeout) {
				t.Errorf("TestParkedRead(%s): iteration %d: got ErrTimeout, want what closed the stream", test.name, i)
				break
			}
			switch {
			case test.wantErr:
				// ResetWithError's code reaches the peer's caller only through *StreamError.
				var se *StreamError
				if !errors.As(err, &se) || !classified(err) {
					t.Errorf("TestParkedRead(%s): iteration %d: got err == %v, want a classified error carrying a *StreamError", test.name, i, err)
				}
			case !errors.Is(err, io.EOF):
				// Transports end their read loop cleanly only on io.EOF (fiber/handler.go, http/server.go).
				t.Errorf("TestParkedRead(%s): iteration %d: got err == %v, want io.EOF", test.name, i, err)
			}
			if t.Failed() {
				break
			}
		}
		client.Close()
		server.Close()
		c1.Close()
		c2.Close()
	}
}

// TestReadWrite checks the wait in Read and write when the stream changes state as its deadline expires, which is
// what cleanup does after the close path notifies: the operation must report the new state, never ErrTimeout. The test
// holds the deadline's lock so the operation stops between its state check and its wait, where both signals then land.
// A select with both ready picks at random, so each row runs many times.
func TestReadWrite(t *testing.T) {
	t.Parallel()

	const iterations = 64

	tests := []struct {
		name string
		// write runs a Write on a stream with no send window instead of a Read on an empty stream.
		write bool
		// reset resets the stream instead of closing its read half with a FIN.
		reset   bool
		wantErr bool
	}{
		{
			name: "Success: a Read whose stream gets the peer's FIN as its deadline expires returns io.EOF",
		},
		{
			name:    "Error: a Read whose stream is reset as its deadline expires returns the reset",
			reset:   true,
			wantErr: true,
		},
		{
			name:    "Error: a Write whose stream is reset as its deadline expires returns the reset",
			write:   true,
			reset:   true,
			wantErr: true,
		},
	}

	for _, test := range tests {
		conf := DefaultConfig()
		conf.EnableKeepAlive = false
		c1, c2 := net.Pipe()
		client, err := Client(t.Context(), c1, conf, nil)
		if err != nil {
			t.Fatalf("TestReadWrite(%s): Client: %s", test.name, err)
		}
		server, err := Server(t.Context(), c2, conf, nil)
		if err != nil {
			t.Fatalf("TestReadWrite(%s): Server: %s", test.name, err)
		}

		for i := 0; i < iterations; i++ {
			s, err := client.OpenStream(t.Context())
			if err != nil {
				t.Fatalf("TestReadWrite(%s): OpenStream: %s", test.name, err)
			}
			d := &s.readDeadline
			if test.write {
				d = &s.writeDeadline
				atomic.StoreUint32(&s.sendWindow, 0)
			}

			d.mu.Lock()
			done := make(chan error, 1)
			if !context.Pool(t.Context()).Submit(t.Context(), func() {
				var err error
				switch {
				case test.write:
					_, err = s.Write([]byte{1})
				default:
					_, err = s.Read(make([]byte, 1))
				}
				done <- err
			}) {
				d.mu.Unlock()
				t.Fatalf("TestReadWrite(%s): Submit: the operation was not started", test.name)
			}
			time.Sleep(2 * time.Millisecond) // let the operation pass its state check and block on d's lock

			s.stateLock.Lock()
			switch {
			case test.reset:
				s.readState, s.writeState = halfReset, halfReset
				s.readErr = streamResetErr(t.Context(), 0, true)
				s.writeErr = s.readErr
			default:
				s.readState = halfClosed
			}
			s.stateLock.Unlock()
			s.notifyWaiting()
			close(d.cancel) // what expiring the deadline does
			d.mu.Unlock()
			err = <-done

			switch {
			case test.wantErr:
				// ResetWithError's code reaches the peer's caller only through *StreamError.
				var se *StreamError
				if !errors.As(err, &se) || !classified(err) {
					t.Errorf("TestReadWrite(%s): iteration %d: got err == %v, want a classified error carrying a *StreamError", test.name, i, err)
				}
			case !errors.Is(err, io.EOF):
				// Transports end their read loop cleanly only on io.EOF (fiber/handler.go, http/server.go).
				t.Errorf("TestReadWrite(%s): iteration %d: got err == %v, want io.EOF", test.name, i, err)
			}
			if t.Failed() {
				break
			}
		}
		client.Close()
		server.Close()
		c1.Close()
		c2.Close()
	}
}

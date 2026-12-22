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

// parkBound is how long after its closer starts a parked operation may take to return. Session death cannot rescue a
// row inside it: the session's ConnectionWriteTimeout is 10 s.
const parkBound = 500 * time.Millisecond

// readFrames reads frames from peer, the raw end of a session's pipe, until stop returns true for one or d passes. It
// returns the headers of every frame read; the bodies of data frames are read and dropped.
func readFrames(peer net.Conn, d time.Duration, stop func(hdr header) bool) ([]header, error) {
	if err := peer.SetReadDeadline(time.Now().Add(d)); err != nil {
		return nil, err
	}
	defer peer.SetReadDeadline(time.Time{})

	var got []header
	for {
		var hdr header
		if _, err := io.ReadFull(peer, hdr[:]); err != nil {
			return got, err
		}
		if hdr.MsgType() == typeData && hdr.Length() > 0 {
			if _, err := io.CopyN(io.Discard, peer, int64(hdr.Length())); err != nil {
				return got, err
			}
		}
		got = append(got, hdr)
		if stop(hdr) {
			return got, nil
		}
	}
}

// TestCloseWakesParked checks that every way of closing a stream ends an operation of that stream parked on the
// session's full send queue (a Write, or a Read sending its window update) at once, rather than when the closer's own
// frame gets a queue slot or the session dies.
func TestCloseWakesParked(t *testing.T) {
	// Not parallel: every row asserts that a parked operation returns within a wall-time bound.

	tests := []struct {
		name string
		// read parks a Read that sends its window update instead of a Write.
		read bool
		// closer closes the target stream; nil leaves the Write to its write deadline.
		closer  func(s *Stream) error
		wantN   int
		wantErr bool
	}{
		{
			name:    "Error: Reset ends a Write parked on the full send queue at once",
			closer:  (*Stream).Reset,
			wantErr: true,
		},
		{
			name:   "Success: Reset ends a Read parked sending its window update at once, with its data",
			read:   true,
			closer: (*Stream).Reset,
			wantN:  inboundLen,
		},
		{
			name:    "Error: Close ends a Write parked on the full send queue at once",
			closer:  (*Stream).Close,
			wantErr: true,
		},
		{
			name:   "Success: Close ends a Read parked sending its window update at once, with its data",
			read:   true,
			closer: (*Stream).Close,
			wantN:  inboundLen,
		},
		{
			name:    "Error: CloseWithin ends a parked Write at once, not at its bound",
			closer:  func(s *Stream) error { return s.CloseWithin(time.Now().Add(5 * time.Second)) },
			wantErr: true,
		},
		{
			name:   "Success: CloseWithin ends a parked Read at once, with its data",
			read:   true,
			closer: func(s *Stream) error { return s.CloseWithin(time.Now().Add(5 * time.Second)) },
			wantN:  inboundLen,
		},
		{
			name:    "Error: CloseWrite alone, with the read half open, ends a Write parked on the full send queue at once",
			closer:  (*Stream).CloseWrite,
			wantErr: true,
		},
		{
			name:   "Success: CloseRead alone, with the write half open, ends a Read parked sending its window update, with its data",
			read:   true,
			closer: (*Stream).CloseRead,
			wantN:  inboundLen,
		},
		{
			name:    "Error: a Write parked on the full send queue ends at its write deadline",
			wantErr: true,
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
				t.Fatalf("TestCloseWakesParked(%s): OpenStream: %s", test.name, err)
			}
			target = s
		}
		if test.closer == nil {
			target.SetWriteDeadline(time.Now().Add(150 * time.Millisecond))
		}
		fillSendQueue(t, sess)

		type result struct {
			n   int
			err error
		}
		done := make(chan result, 1)
		context.Pool(t.Context()).Submit(t.Context(), func() {
			var r result
			switch {
			case test.read:
				r.n, r.err = io.ReadFull(target, make([]byte, inboundLen))
			default:
				r.n, r.err = target.Write([]byte{'x'})
			}
			done <- r
		})
		time.Sleep(50 * time.Millisecond) // let the operation park in sendMsg on the full queue

		if test.closer != nil {
			// The closer runs on its own: before the fix it parks on the full queue too, and the row is about the
			// parked operation.
			context.Pool(t.Context()).Submit(t.Context(), func() { _ = test.closer(target) })
		}
		var got result
		select {
		case got = <-done:
		case <-time.After(parkBound):
			t.Errorf("TestCloseWakesParked(%s): operation still parked %s after the closer started", test.name, parkBound)
			continue
		}
		switch {
		case got.err == nil && test.wantErr:
			t.Errorf("TestCloseWakesParked(%s): got err == nil, want err != nil", test.name)
			continue
		case got.err != nil && !test.wantErr:
			t.Errorf("TestCloseWakesParked(%s): got err == %s, want err == nil", test.name, got.err)
			continue
		case got.err != nil:
			continue
		}
		if got.n != test.wantN {
			t.Errorf("TestCloseWakesParked(%s): got n == %d, want %d", test.name, got.n, test.wantN)
		}
	}
}

// TestHandOff checks that Reset and Close never wait for the session's send queue: on a full queue they hand their
// frame off and return at once, and the frame still reaches the peer, after the stream's data, once the queue drains.
func TestHandOff(t *testing.T) {
	// Not parallel: every row asserts that a closer returns within a wall-time bound.

	tests := []struct {
		name string
		// fill fills the send queue before the closer runs.
		fill bool
		// data has the target stream queue 3 bytes of data before the queue fills.
		data   bool
		closer func(s *Stream) error
		// wantFlag is the flag of the frame the peer must get for the stream: flagRST or flagFIN.
		wantFlag uint16
	}{
		{
			name:     "Success: Reset with room on the send queue returns at once and sends the RST",
			closer:   (*Stream).Reset,
			wantFlag: flagRST,
		},
		{
			name:     "Success: Reset on a full send queue returns at once and sends the RST once the queue drains",
			fill:     true,
			closer:   (*Stream).Reset,
			wantFlag: flagRST,
		},
		{
			name:     "Success: Close with room on the send queue returns at once and sends the FIN",
			closer:   (*Stream).Close,
			wantFlag: flagFIN,
		},
		{
			name:     "Success: Close on a full send queue returns at once; the peer reads the stream's data, then its FIN, once the queue drains",
			fill:     true,
			data:     true,
			closer:   (*Stream).Close,
			wantFlag: flagFIN,
		},
	}

	for _, test := range tests {
		sess, peer := stalledSession(t)
		target, err := sess.OpenStream(t.Context())
		if err != nil {
			t.Fatalf("TestHandOff(%s): OpenStream: %s", test.name, err)
		}
		if test.data {
			if _, err := target.Write([]byte("abc")); err != nil {
				t.Fatalf("TestHandOff(%s): Write: %s", test.name, err)
			}
		}
		if test.fill {
			fillSendQueue(t, sess)
		}

		closed := make(chan struct{})
		context.Pool(t.Context()).Submit(t.Context(), func() {
			_ = test.closer(target)
			close(closed)
		})
		select {
		case <-closed:
		case <-time.After(parkBound):
			t.Errorf("TestHandOff(%s): closer still running %s after it started", test.name, parkBound)
		}

		frames, err := readFrames(peer, time.Second, func(hdr header) bool {
			return hdr.StreamID() == target.id && hdr.Flags()&test.wantFlag != 0
		})
		if err != nil {
			t.Errorf("TestHandOff(%s): the peer never got the stream's frame with flags %#x: %s", test.name, test.wantFlag, err)
			continue
		}
		var data uint32
		for _, hdr := range frames {
			if hdr.StreamID() == target.id && hdr.MsgType() == typeData {
				data += hdr.Length()
			}
		}
		want := uint32(0)
		if test.data {
			want = 3
		}
		if data != want {
			t.Errorf("TestHandOff(%s): the peer read %d bytes of the stream's data before its frame, want %d", test.name, data, want)
		}
	}
}

// TestCloseNotifyOrder checks that CloseWrite and CloseRead notify a parked operation before they expire its deadline.
// The operation, woken by the notification, reports what closed the stream; woken by the expired deadline first, it
// would report ErrTimeout. closeHook holds the closer between the two signals until the operation has returned, so
// the order, not the scheduler, decides the result.
func TestCloseNotifyOrder(t *testing.T) {
	t.Parallel()

	const iterations = 20

	tests := []struct {
		name string
		// write parks a Write on a zero send window and closes with CloseWrite, instead of a Read on an empty stream
		// closed with CloseRead.
		write bool
		// grant, with write, has the peer grant the parked Write its byte of send window, and waits for the Write to
		// return, before CloseWrite runs: a close that follows a completed operation leaves its result alone.
		grant   bool
		wantErr bool
	}{
		{
			name:  "Success: a Write parked on a zero send window that the peer's window update wakes returns nil, and the CloseWrite after it leaves that result",
			write: true,
			grant: true,
		},
		{
			name:    "Error: a Write parked on a zero send window ends with the close when CloseWrite runs, never ErrTimeout",
			write:   true,
			wantErr: true,
		},
		{
			name:    "Error: a Read parked on an empty stream ends with the reset when CloseRead runs, never ErrTimeout",
			wantErr: true,
		},
	}

	for _, test := range tests {
		sess, peer := stalledSession(t)
		// The peer discards what it reads: the parked operations need no frame from it, and a peer that never read
		// would fill the control lane with the SYNs of the iterations.
		context.Pool(t.Context()).Submit(t.Context(), func() { _, _ = io.Copy(io.Discard, peer) })
		for i := 0; i < iterations; i++ {
			s, err := sess.OpenStream(t.Context())
			if err != nil {
				t.Fatalf("TestCloseNotifyOrder(%s): OpenStream: %s", test.name, err)
			}
			if test.write {
				atomic.StoreUint32(&s.sendWindow, 0)
			}
			done := make(chan error, 1)
			context.Pool(t.Context()).Submit(t.Context(), func() {
				var err error
				switch {
				case test.write:
					_, err = s.Write([]byte{1})
				default:
					_, err = s.Read(make([]byte, 1))
				}
				done <- err
			})
			time.Sleep(5 * time.Millisecond) // let the operation park in its wait

			var got error
			returned := false
			if test.grant {
				// An ordinary write leaves frontReserve of the window unused, so its byte needs frontReserve+1.
				hdr := encode(typeWindowUpdate, 0, s.id, frontReserve+1)
				if _, err := peer.Write(hdr[:]); err != nil {
					t.Fatalf("TestCloseNotifyOrder(%s): iteration %d: peer window update: %s", test.name, i, err)
				}
				select {
				case got = <-done:
					returned = true
				case <-time.After(time.Second):
					t.Errorf("TestCloseNotifyOrder(%s): iteration %d: Write still parked 1s after the window update", test.name, i)
				}
			}
			s.closeHook = func() {
				if returned {
					return
				}
				select {
				case got = <-done:
					returned = true
				case <-time.After(parkBound):
				}
			}
			switch {
			case test.write:
				s.CloseWrite()
			default:
				s.CloseRead()
			}
			if !returned {
				select {
				case got = <-done:
				case <-time.After(time.Second):
					t.Errorf("TestCloseNotifyOrder(%s): iteration %d: operation still parked 1s after the close", test.name, i)
				}
			}
			if t.Failed() {
				break
			}

			// Negative check only: nothing upstream branches on the error a close wakes (Q5); this pins that the
			// notification, not the expired deadline, decides it.
			if errors.Is(got, ErrTimeout) {
				t.Errorf("TestCloseNotifyOrder(%s): iteration %d: got ErrTimeout, want what closed the stream", test.name, i)
			}
			switch {
			case got == nil && test.wantErr:
				t.Errorf("TestCloseNotifyOrder(%s): iteration %d: got err == nil, want err != nil", test.name, i)
			case got != nil && !test.wantErr:
				t.Errorf("TestCloseNotifyOrder(%s): iteration %d: got err == %s, want err == nil", test.name, i, got)
			}
			if t.Failed() {
				break
			}
		}
	}
}

// TestCloseFence checks that a Write racing Close never puts data on the wire after the stream's FIN: closeWrite
// waits for a data send already in flight before it queues the FIN. sendHook pauses the racing Write inside sendMsg,
// past its deadline check and before it queues, which is the window where a FIN queued without the fence would get
// ahead of the data. The peer reads raw frames, so data after the FIN is seen even when it arrives before the peer
// would have read EOF.
func TestCloseFence(t *testing.T) {
	t.Parallel()

	const iterations = 50

	sess, peer := stalledSession(t)
	var targetID atomic.Uint32
	entered := make(chan struct{}, 1)
	sess.sendHook = func(hdr header) {
		if hdr.MsgType() != typeData || hdr.StreamID() != targetID.Load() {
			return
		}
		select {
		case entered <- struct{}{}:
		default:
		}
		time.Sleep(20 * time.Millisecond)
	}

	// marker writes one byte after each iteration: a DATA frame rides the data lane, FIFO behind every frame the
	// iteration queued there (a SYN would not do: it rides the control lane and passes them).
	marker, err := sess.OpenStream(t.Context())
	if err != nil {
		t.Fatalf("TestCloseFence: OpenStream(marker): %s", err)
	}
	next, err := sess.OpenStream(t.Context())
	if err != nil {
		t.Fatalf("TestCloseFence: OpenStream: %s", err)
	}
	for i := 0; i < iterations; i++ {
		s := next
		targetID.Store(s.id)

		done := make(chan struct{})
		context.Pool(t.Context()).Submit(t.Context(), func() {
			_, _ = s.Write([]byte("data"))
			close(done)
		})
		select {
		case <-entered:
		case <-time.After(time.Second):
			t.Fatalf("TestCloseFence: iteration %d: the Write never reached sendMsg", i)
		}
		_ = s.Close()
		<-done

		next, err = sess.OpenStream(t.Context())
		if err != nil {
			t.Fatalf("TestCloseFence: OpenStream: %s", err)
		}
		// The marker's DATA frame is queued after everything the Write and the Close queued, so reading up to it reads
		// every frame of this iteration. It is larger than sparseMax, so it rides the FIFO data lane by rule, never the
		// sparse lane that could put it ahead of a FIN in the data lane.
		if _, err := marker.Write(make([]byte, sparseMax-headerSize+1)); err != nil {
			t.Fatalf("TestCloseFence: iteration %d: marker Write: %s", i, err)
		}
		finSeen, late := false, false
		_, err = readFrames(peer, time.Second, func(hdr header) bool {
			switch {
			case hdr.StreamID() == marker.id && hdr.MsgType() == typeData:
				return true
			case hdr.StreamID() != s.id:
			case hdr.Flags()&flagFIN != 0:
				finSeen = true
			case finSeen && hdr.MsgType() == typeData:
				late = true
			}
			return false
		})
		if err != nil {
			t.Fatalf("TestCloseFence: iteration %d: reading frames: %s", i, err)
		}
		if !finSeen {
			t.Fatalf("TestCloseFence: iteration %d: the peer never read the FIN of stream %d", i, s.id)
		}
		if late {
			t.Fatalf("TestCloseFence: iteration %d: the peer read data for stream %d after its FIN", i, s.id)
		}
	}
}

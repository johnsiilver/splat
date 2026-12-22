package yamux

import (
	"bytes"
	"fmt"
	"io"
	"math"
	"net"
	"os"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	"github.com/gostdlib/base/context"
	"github.com/gostdlib/base/values/generics/promises"
	"github.com/gostdlib/base/values/sizes"
	"github.com/kylelemons/godebug/pretty"

	"github.com/johnsiilver/splat/errors"
	"github.com/johnsiilver/splat/transport"
)

func TestQuietRecvErr(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name string
		err  error
		want bool
	}{
		{
			name: "Success: A wrapped io.EOF is quiet",
			err:  fmt.Errorf("read header: %w", io.EOF),
			want: true,
		},
		{
			name: "Success: net.ErrClosed inside a *net.OpError is quiet",
			err:  &net.OpError{Op: "read", Net: "tcp", Err: net.ErrClosed},
			want: true,
		},
		{
			name: "Success: io.ErrClosedPipe is quiet",
			err:  io.ErrClosedPipe,
			want: true,
		},
		{
			name: "Success: syscall.ECONNRESET inside an *os.SyscallError inside a *net.OpError is quiet",
			err:  &net.OpError{Op: "read", Net: "tcp", Err: &os.SyscallError{Syscall: "read", Err: syscall.ECONNRESET}},
			want: true,
		},
		{
			name: "Success: A wrapped transport.ErrClosed is quiet",
			err:  fmt.Errorf("conn read: %w", transport.ErrClosed),
			want: true,
		},
		{
			name: "Success: An unrelated error is logged",
			err:  errors.New("something else went wrong"),
			want: false,
		},
		{
			name: "Success: io.ErrUnexpectedEOF is logged",
			err:  io.ErrUnexpectedEOF,
			want: false,
		},
	}

	for _, test := range tests {
		if got := quietRecvErr(test.err); got != test.want {
			t.Errorf("TestQuietRecvErr(%s): got %v, want %v", test.name, got, test.want)
		}
	}
}

// errFakeMemory is the error fakeMemory refuses with.
var errFakeMemory = errors.New("fake memory refused")

// fakeMemory is a memory-manager factory whose first span, or the reservation of its first span, fails. It counts the
// spans it was asked for and the spans that were ended.
type fakeMemory struct {
	failSpan, failReserve bool
	spans, done           atomic.Int32
}

func (f *fakeMemory) newSpan() (MemoryManager, error) {
	first := f.spans.Add(1) == 1
	if first && f.failSpan {
		return nil, errFakeMemory
	}
	return &fakeSpan{mem: f, fail: first && f.failReserve}, nil
}

// fakeSpan is a span of fakeMemory.
type fakeSpan struct {
	mem  *fakeMemory
	fail bool
}

func (s *fakeSpan) ReserveMemory(int, uint8) error {
	if s.fail {
		return errFakeMemory
	}
	return nil
}

func (s *fakeSpan) ReleaseMemory(int) {}

func (s *fakeSpan) Done() { s.mem.done.Add(1) }

// rawSession returns a client (or server) session over net.Pipe whose spans come from mem, the peer's end of the pipe
// for writing hand-made frames, and the headers of every frame the session writes (recordFrames, which also keeps
// the session's send loop from blocking).
func rawSession(t *testing.T, client bool, cfg *Config, mem *fakeMemory) (*Session, net.Conn, <-chan header) {
	t.Helper()

	return rawSessionCtx(t, t.Context(), client, cfg, mem)
}

// rawSessionCtx is rawSession with the session made with ctx.
func rawSessionCtx(t *testing.T, ctx context.Context, client bool, cfg *Config, mem *fakeMemory) (*Session, net.Conn, <-chan header) {
	t.Helper()

	c1, c2 := net.Pipe()
	newSess := Server
	if client {
		newSess = Client
	}
	sess, err := newSess(ctx, c1, cfg, mem.newSpan)
	if err != nil {
		t.Fatalf("%s: rawSession: %v", t.Name(), err)
	}
	t.Cleanup(func() {
		sess.Close()
		c2.Close()
	})
	return sess, c2, recordFrames(t.Context(), t, c2)
}

// writeFrames writes hdrs to the session from its peer.
func writeFrames(t *testing.T, peer net.Conn, hdrs ...header) {
	t.Helper()

	for _, hdr := range hdrs {
		if _, err := peer.Write(hdr[:]); err != nil {
			t.Fatalf("%s: writeFrames(%v): %v", t.Name(), hdr, err)
		}
	}
}

// barrierPing is the ping ID barrier uses.
const barrierPing = 0x5eed

// barrier writes a ping from the peer and waits for its pong: the receive loop handles frames in order, so once the
// pong arrives it has handled every frame written before the ping. It returns the headers the session wrote before
// the pong, and false when the session closed the connection first.
func barrier(t *testing.T, peer net.Conn, recorded <-chan header) ([]header, bool) {
	t.Helper()

	ping := encode(typePing, flagSYN, 0, barrierPing)
	if _, err := peer.Write(ping[:]); err != nil {
		// The session closed the pipe.
		return nil, false
	}
	timer := time.NewTimer(5 * time.Second)
	defer timer.Stop()
	var seen []header
	for {
		select {
		case hdr, ok := <-recorded:
			if !ok {
				return seen, false
			}
			if hdr.MsgType() == typePing && hdr.Flags()&flagACK != 0 && hdr.Length() == barrierPing {
				return seen, true
			}
			seen = append(seen, hdr)
		case <-timer.C:
			t.Fatalf("%s: barrier: no pong within 5s", t.Name())
		}
	}
}

// acceptWithin calls AcceptStream and fails t when it does not return within 5 seconds.
func acceptWithin(t *testing.T, sess *Session) (*Stream, error) {
	t.Helper()

	ctx := t.Context()
	out := make(chan promises.Response[*Stream], 1)
	// AcceptStream parks until a stream comes or the session closes: the default pool, never a Limited one.
	ok := context.Pool(ctx).Default().Submit(ctx, func() {
		stream, err := sess.AcceptStream()
		out <- promises.Response[*Stream]{V: stream, Err: err}
	})
	if !ok {
		t.Fatalf("%s: acceptWithin: Submit: AcceptStream was not started", t.Name())
	}
	select {
	case r := <-out:
		return r.V, r.Err
	case <-time.After(5 * time.Second):
		sess.Close()
		t.Fatalf("%s: acceptWithin: AcceptStream did not return within 5s", t.Name())
	}
	return nil, nil
}

// rstIDs returns the stream IDs of the RST frames in seen, then reads more headers from recorded until it has n IDs.
// barrier only proves an RST was queued: the send loop puts the pong ahead of it, so it can reach the wire after the
// pong.
func rstIDs(t *testing.T, recorded <-chan header, seen []header, n int) []uint32 {
	t.Helper()

	var ids []uint32
	isRST := func(hdr header) bool { return hdr.MsgType() == typeWindowUpdate && hdr.Flags()&flagRST != 0 }
	for _, hdr := range seen {
		if isRST(hdr) {
			ids = append(ids, hdr.StreamID())
		}
	}
	timer := time.NewTimer(5 * time.Second)
	defer timer.Stop()
	for len(ids) < n {
		select {
		case hdr, ok := <-recorded:
			if !ok {
				return ids
			}
			if isRST(hdr) {
				ids = append(ids, hdr.StreamID())
			}
		case <-timer.C:
			return ids
		}
	}
	return ids
}

func TestOpenStream(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name string
		mem  *fakeMemory
		// exhaust makes the first open find the stream IDs used up.
		exhaust bool
		wantErr bool
		// wantDone is how many spans were ended after the first open.
		wantDone int32
	}{
		{
			name: "Success: an open within the backlog succeeds and the next one follows once it is established",
			mem:  &fakeMemory{},
		},
		{
			name:    "Error: a failed span gives the backlog slot back",
			mem:     &fakeMemory{failSpan: true},
			wantErr: true,
		},
		{
			name:     "Error: a refused reservation gives the backlog slot back and ends the span",
			mem:      &fakeMemory{failReserve: true},
			wantErr:  true,
			wantDone: 1,
		},
		{
			name:     "Error: exhausted stream IDs give the backlog slot back and end the span",
			mem:      &fakeMemory{},
			exhaust:  true,
			wantErr:  true,
			wantDone: 1,
		},
	}

	for _, test := range tests {
		cfg := quietConfig()
		cfg.AcceptBacklog = 1
		sess, peer, _ := rawSession(t, true, cfg, test.mem)
		if test.exhaust {
			atomic.StoreUint32(&sess.nextStreamID, math.MaxUint32-1)
		}

		first, err := sess.OpenStream(t.Context())
		if test.exhaust {
			atomic.StoreUint32(&sess.nextStreamID, 1)
		}
		switch {
		case err == nil && test.wantErr:
			t.Errorf("TestOpenStream(%s): first open: got err == nil, want err != nil", test.name)
			continue
		case err != nil && !test.wantErr:
			t.Errorf("TestOpenStream(%s): first open: got err == %s, want err == nil", test.name, err)
			continue
		case err == nil:
			// The backlog of 1 is held by this open until the peer establishes it.
			writeFrames(t, peer, encode(typeWindowUpdate, flagACK, first.StreamID(), 0))
		case !classified(err):
			t.Errorf("TestOpenStream(%s): first open: got err == %v, want an errors.Error with a known Category and Type", test.name, err)
		}
		if got := test.mem.done.Load(); got != test.wantDone {
			t.Errorf("TestOpenStream(%s): spans ended after the first open: got %d, want %d", test.name, got, test.wantDone)
		}

		ctx, cancel := context.WithTimeout(t.Context(), 2*time.Second)
		_, err = sess.OpenStream(ctx)
		cancel()
		if err != nil {
			t.Errorf("TestOpenStream(%s): second open: got err == %s, want err == nil", test.name, err)
		}
	}
}

func TestIncomingStream(t *testing.T) {
	t.Parallel()

	syn := func(id uint32) header { return encode(typeWindowUpdate, flagSYN, id, 0) }
	rst := func(id uint32) header { return encode(typeWindowUpdate, flagRST, id, 0) }

	tests := []struct {
		name   string
		config func(*Config)
		mem    *fakeMemory
		frames []header
		// wantRST are the streams the session reset, in order; wantAccept the streams AcceptStream returns, in order.
		wantRST    []uint32
		wantAccept []uint32
		// wantSpans is how many spans the session asked for; wantDone how many it ended.
		wantSpans, wantDone int32
	}{
		{
			name:       "Success: a SYN within the limits is accepted",
			config:     func(*Config) {},
			mem:        &fakeMemory{},
			frames:     []header{syn(1)},
			wantAccept: []uint32{1},
			wantSpans:  1,
		},
		{
			name:       "Success: a SYN past MaxIncomingStreams is reset before anything is allocated for it",
			config:     func(c *Config) { c.MaxIncomingStreams = 1 },
			mem:        &fakeMemory{},
			frames:     []header{syn(1), syn(3)},
			wantRST:    []uint32{3},
			wantAccept: []uint32{1},
			wantSpans:  1,
		},
		{
			name:       "Success: a SYN past the accept backlog is reset and its span ended once",
			config:     func(c *Config) { c.AcceptBacklog = 1 },
			mem:        &fakeMemory{},
			frames:     []header{syn(1), syn(3)},
			wantRST:    []uint32{3},
			wantAccept: []uint32{1},
			wantSpans:  2,
			wantDone:   1,
		},
		{
			name:       "Success: a failed span resets only that stream",
			config:     func(*Config) {},
			mem:        &fakeMemory{failSpan: true},
			frames:     []header{syn(1), syn(3)},
			wantRST:    []uint32{1},
			wantAccept: []uint32{3},
			wantSpans:  2,
		},
		{
			name:       "Success: a refused reservation resets only that stream and ends its span",
			config:     func(*Config) {},
			mem:        &fakeMemory{failReserve: true},
			frames:     []header{syn(1), syn(3)},
			wantRST:    []uint32{1},
			wantAccept: []uint32{3},
			wantSpans:  2,
			wantDone:   1,
		},
		{
			name:      "Success: a MaxIncomingStreams of zero resets every SYN and allocates nothing",
			config:    func(c *Config) { c.MaxIncomingStreams = 0 },
			mem:       &fakeMemory{},
			frames:    []header{syn(1), syn(3)},
			wantRST:   []uint32{1, 3},
			wantSpans: 0,
		},
		{
			name:       "Success: a backlog filled entirely with streams the peer reset still accepts the next live SYN",
			config:     func(c *Config) { c.AcceptBacklog = 4 },
			mem:        &fakeMemory{},
			frames:     []header{syn(1), rst(1), syn(3), rst(3), syn(5), rst(5), syn(7), rst(7), syn(9)},
			wantAccept: []uint32{9},
			wantSpans:  5,
			wantDone:   4,
		},
		{
			name:       "Success: live streams interleaved with reset ones are accepted in arrival order",
			config:     func(c *Config) { c.AcceptBacklog = 4 },
			mem:        &fakeMemory{},
			frames:     []header{syn(1), syn(3), rst(3), syn(5), syn(7), rst(7), syn(9), syn(11)},
			wantAccept: []uint32{1, 5, 9, 11},
			wantSpans:  6,
			wantDone:   2,
		},
		{
			name:       "Success: a backlog still full of live streams after the sweep resets the next SYN",
			config:     func(c *Config) { c.AcceptBacklog = 2 },
			mem:        &fakeMemory{},
			frames:     []header{syn(1), syn(3), rst(3), syn(5), syn(7)},
			wantRST:    []uint32{7},
			wantAccept: []uint32{1, 5},
			wantSpans:  4,
			wantDone:   2,
		},
	}

	for _, test := range tests {
		cfg := quietConfig()
		test.config(cfg)
		sess, peer, recorded := rawSession(t, false, cfg, test.mem)
		// An RST sent while streamLock is held parks the receive loop with the lock held when the control lane is full.
		var lockedRST atomic.Int32
		sess.sendHook = func(hdr header) {
			if hdr.Flags()&flagRST == 0 {
				return
			}
			if !sess.streamLock.TryLock() {
				lockedRST.Add(1)
				return
			}
			sess.streamLock.Unlock()
		}

		writeFrames(t, peer, test.frames...)
		seen, ok := barrier(t, peer, recorded)
		if !ok {
			t.Errorf("TestIncomingStream(%s): the session closed, want it open", test.name)
			continue
		}
		if diff := pretty.Compare(test.wantRST, rstIDs(t, recorded, seen, len(test.wantRST))); diff != "" {
			t.Errorf("TestIncomingStream(%s): reset streams: -want +got:\n%s", test.name, diff)
		}
		if n := lockedRST.Load(); n != 0 {
			t.Errorf("TestIncomingStream(%s): %d RSTs sent while holding streamLock, want 0", test.name, n)
		}
		if got := test.mem.spans.Load(); got != test.wantSpans {
			t.Errorf("TestIncomingStream(%s): spans asked for: got %d, want %d", test.name, got, test.wantSpans)
		}
		if got := test.mem.done.Load(); got != test.wantDone {
			t.Errorf("TestIncomingStream(%s): spans ended: got %d, want %d", test.name, got, test.wantDone)
		}
		for _, want := range test.wantAccept {
			stream, err := acceptWithin(t, sess)
			if err != nil {
				t.Errorf("TestIncomingStream(%s): AcceptStream: got err == %s, want err == nil", test.name, err)
				break
			}
			if stream.StreamID() != want {
				t.Errorf("TestIncomingStream(%s): AcceptStream: got stream %d, want %d", test.name, stream.StreamID(), want)
			}
		}
		// The session survived the refusals: it still opens streams of its own.
		ctx, cancel := context.WithTimeout(t.Context(), 2*time.Second)
		_, err := sess.OpenStream(ctx)
		cancel()
		if err != nil {
			t.Errorf("TestIncomingStream(%s): OpenStream after: got err == %s, want err == nil", test.name, err)
		}
	}
}

func TestIncomingStreamID(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name string
		// id is the stream the server peer opens on a client session, whose peer's IDs are even.
		id      uint32
		wantErr bool
	}{
		{
			name: "Success: a SYN with an even stream ID is accepted",
			id:   2,
		},
		{
			name:    "Error: a SYN with the session ID 0 closes the session",
			id:      0,
			wantErr: true,
		},
		{
			name:    "Error: a SYN with an odd stream ID closes the session",
			id:      1,
			wantErr: true,
		},
	}

	for _, test := range tests {
		sess, peer, recorded := rawSession(t, true, quietConfig(), &fakeMemory{})

		writeFrames(t, peer, encode(typeWindowUpdate, flagSYN, test.id, 0))
		// The protocol error is the session's close error (ErrInvalidStreamID); no caller branches on its type, so the
		// test checks only that the session closed.
		_, open := barrier(t, peer, recorded)
		switch {
		case open && test.wantErr:
			t.Errorf("TestIncomingStreamID(%s): session open, want it closed", test.name)
			continue
		case !open && !test.wantErr:
			t.Errorf("TestIncomingStreamID(%s): session closed with %v, want it open", test.name, sess.shutdownErr)
			continue
		case !open:
			continue
		}
		stream, err := acceptWithin(t, sess)
		if err != nil {
			t.Errorf("TestIncomingStreamID(%s): AcceptStream: got err == %s, want err == nil", test.name, err)
			continue
		}
		if stream.StreamID() != test.id {
			t.Errorf("TestIncomingStreamID(%s): AcceptStream: got stream %d, want %d", test.name, stream.StreamID(), test.id)
		}
	}
}

func TestEstablishStream(t *testing.T) {
	t.Parallel()

	cfg := quietConfig()
	cfg.AcceptBacklog = 1
	sess, peer, recorded := rawSession(t, true, cfg, &fakeMemory{})
	ack := func(id uint32) header { return encode(typeWindowUpdate, flagACK, id, 0) }

	first, err := sess.OpenStream(t.Context())
	if err != nil {
		t.Fatalf("TestEstablishStream: first OpenStream: %v", err)
	}
	writeFrames(t, peer, ack(first.StreamID()))
	ctx, cancel := context.WithTimeout(t.Context(), 2*time.Second)
	defer cancel()
	second, err := sess.OpenStream(ctx)
	if err != nil {
		t.Fatalf("TestEstablishStream: second OpenStream: %v", err)
	}

	// The peer repeats ACK on the established first stream: the second open's backlog token must stay taken.
	writeFrames(t, peer, ack(first.StreamID()), ack(first.StreamID()), ack(first.StreamID()))
	if _, ok := barrier(t, peer, recorded); !ok {
		t.Fatalf("TestEstablishStream: the session closed after repeated ACKs")
	}
	if got := len(sess.synCh); got != 1 {
		t.Errorf("TestEstablishStream: backlog tokens held after repeated ACKs: got %d, want 1", got)
	}

	writeFrames(t, peer, ack(second.StreamID()))
	if _, ok := barrier(t, peer, recorded); !ok {
		t.Fatalf("TestEstablishStream: the session closed after the second ACK")
	}
	if got := len(sess.synCh); got != 0 {
		t.Errorf("TestEstablishStream: backlog tokens held after the second stream was established: got %d, want 0", got)
	}
	if _, err := sess.OpenStream(ctx); err != nil {
		t.Errorf("TestEstablishStream: third OpenStream: got err == %s, want err == nil", err)
	}
}

func TestAcceptStream(t *testing.T) {
	t.Parallel()

	syn := func(id uint32) header { return encode(typeWindowUpdate, flagSYN, id, 0) }

	tests := []struct {
		name   string
		frames []header
		wantID uint32
	}{
		{
			name:   "Success: a stream the peer reset before it was accepted is skipped",
			frames: []header{syn(1), encode(typeWindowUpdate, flagRST, 1, 0), syn(3)},
			wantID: 3,
		},
		{
			name:   "Success: a stream that only received FIN is still returned",
			frames: []header{syn(1), encode(typeData, flagFIN, 1, 0), syn(3)},
			wantID: 1,
		},
	}

	for _, test := range tests {
		sess, peer, recorded := rawSession(t, false, quietConfig(), &fakeMemory{})
		writeFrames(t, peer, test.frames...)
		if _, ok := barrier(t, peer, recorded); !ok {
			t.Errorf("TestAcceptStream(%s): the session closed, want it open", test.name)
			continue
		}
		stream, err := acceptWithin(t, sess)
		if err != nil {
			t.Errorf("TestAcceptStream(%s): got err == %s, want err == nil", test.name, err)
			continue
		}
		if stream.StreamID() != test.wantID {
			t.Errorf("TestAcceptStream(%s): got stream %d, want %d", test.name, stream.StreamID(), test.wantID)
		}
	}
}

func TestNewSession(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name   string
		client bool
	}{
		{
			name:   "Success: a client session keeps its own copy of the config",
			client: true,
		},
		{
			name:   "Success: a server session keeps its own copy of the config",
			client: false,
		},
	}

	for _, test := range tests {
		cfg := quietConfig()
		want := *cfg
		sess, _, _ := rawSession(t, test.client, cfg, &fakeMemory{})

		// The caller changes its Config after the session was made.
		cfg.MaxIncomingStreams = 1
		cfg.ConnectionWriteTimeout = time.Nanosecond
		cfg.MaxMessageSize = 2048

		if sess.config == cfg {
			t.Errorf("TestNewSession(%s): the session holds the caller's *Config, want a copy", test.name)
			continue
		}
		if diff := pretty.Compare(want, *sess.config); diff != "" {
			t.Errorf("TestNewSession(%s): session config: -want +got:\n%s", test.name, diff)
		}
	}
}

func TestHandleStreamMessage(t *testing.T) {
	t.Parallel()

	const limit = 2 * sizes.KiB
	tests := []struct {
		name string
		// known sends the DATA frame on a stream the peer opened; otherwise on a stream the session does not know.
		known   bool
		length  uint32
		wantErr bool
	}{
		{name: "Success: a DATA frame exactly at MaxReceiveFrameSize is accepted and readable", known: true, length: limit},
		{name: "Error: a DATA frame one byte over MaxReceiveFrameSize closes the session", known: true, length: limit + 1, wantErr: true},
		{name: "Success: a DATA frame at MaxReceiveFrameSize for an unknown stream is drained and the session stays open", length: limit},
		{name: "Error: a DATA frame over MaxReceiveFrameSize for an unknown stream closes the session", length: limit + 1, wantErr: true},
	}

	for _, test := range tests {
		cfg := quietConfig()
		cfg.MaxReceiveFrameSize = limit
		sess, peer, recorded := rawSession(t, false, cfg, &fakeMemory{})
		id := uint32(3)
		var stream *Stream
		if test.known {
			id = 1
			writeFrames(t, peer, encode(typeWindowUpdate, flagSYN, id, 0))
			var err error
			if stream, err = acceptWithin(t, sess); err != nil {
				t.Fatalf("TestHandleStreamMessage(%s): AcceptStream: %s", test.name, err)
			}
		}
		body := pattern(int(test.length), 3)
		writeFrames(t, peer, encode(typeData, 0, id, test.length))
		// The session refuses an oversized frame at its header and closes the pipe, so the body write may fail then.
		_, _ = peer.Write(body)
		// The refusal is the session's close error (ErrFrameTooLarge); no caller branches on its type, so the test checks
		// only that the session closed.
		_, open := barrier(t, peer, recorded)
		switch {
		case open && test.wantErr:
			t.Errorf("TestHandleStreamMessage(%s): got the session open, want it closed", test.name)
			continue
		case !open && !test.wantErr:
			t.Errorf("TestHandleStreamMessage(%s): got the session closed with %v, want it open", test.name, sess.shutdownErr)
			continue
		case !open:
			if !within(5*time.Second, sess.IsClosed) {
				t.Errorf("TestHandleStreamMessage(%s): the session did not close", test.name)
			}
			continue
		}
		if stream == nil {
			continue
		}
		got := make([]byte, len(body))
		if err := readFull(stream, got); err != nil {
			t.Errorf("TestHandleStreamMessage(%s): Read: got err == %s, want err == nil", test.name, err)
			continue
		}
		if !bytes.Equal(got, body) {
			t.Errorf("TestHandleStreamMessage(%s): the frame read back differs from the one sent", test.name)
		}
	}
}

func TestVerifyConfig(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name    string
		modify  func(c *Config)
		wantErr bool
	}{
		{name: "Success: the default config is valid", modify: func(*Config) {}},
		{name: "Success: MaxReceiveFrameSize at the 1024-byte floor is valid", modify: func(c *Config) { c.MaxReceiveFrameSize = 1024 }},
		{name: "Success: MaxMessageSize at the 1024-byte floor is valid", modify: func(c *Config) { c.MaxMessageSize = 1024 }},
		{name: "Success: a MaxIncomingStreams of zero, a session that accepts no incoming stream, is valid", modify: func(c *Config) { c.MaxIncomingStreams = 0 }},
		{name: "Success: a zero KeepAliveInterval is valid while keepalives are off", modify: func(c *Config) { c.EnableKeepAlive = false; c.KeepAliveInterval = 0 }},
		{name: "Success: KeepAliveInterval at the 10 ms floor is valid", modify: func(c *Config) { c.KeepAliveInterval = minKeepAliveInterval }},
		{name: "Success: MaxStreamWindowSize equal to InitialStreamWindowSize is valid", modify: func(c *Config) { c.MaxStreamWindowSize = c.InitialStreamWindowSize }},
		{name: "Error: a zero AcceptBacklog is refused", modify: func(c *Config) { c.AcceptBacklog = 0 }, wantErr: true},
		{name: "Error: a zero KeepAliveInterval is refused while keepalives are on", modify: func(c *Config) { c.KeepAliveInterval = 0 }, wantErr: true},
		{name: "Error: a negative KeepAliveInterval is refused while keepalives are on", modify: func(c *Config) { c.KeepAliveInterval = -time.Second }, wantErr: true},
		{name: "Error: a KeepAliveInterval below the 10 ms floor is refused while keepalives are on", modify: func(c *Config) { c.KeepAliveInterval = minKeepAliveInterval - 1 }, wantErr: true},
		{name: "Error: a zero MeasureRTTInterval is refused", modify: func(c *Config) { c.MeasureRTTInterval = 0 }, wantErr: true},
		{name: "Error: a negative MeasureRTTInterval is refused", modify: func(c *Config) { c.MeasureRTTInterval = -time.Second }, wantErr: true},
		{name: "Error: a zero ConnectionWriteTimeout is refused", modify: func(c *Config) { c.ConnectionWriteTimeout = 0 }, wantErr: true},
		{name: "Error: a negative ConnectionWriteTimeout is refused", modify: func(c *Config) { c.ConnectionWriteTimeout = -time.Second }, wantErr: true},
		{name: "Error: an InitialStreamWindowSize below 256 KiB is refused", modify: func(c *Config) { c.InitialStreamWindowSize = initialStreamWindow - 1 }, wantErr: true},
		{name: "Error: a MaxStreamWindowSize below InitialStreamWindowSize is refused", modify: func(c *Config) { c.MaxStreamWindowSize = c.InitialStreamWindowSize - 1 }, wantErr: true},
		{name: "Error: MaxMessageSize below the 1024-byte floor is refused", modify: func(c *Config) { c.MaxMessageSize = 1023 }, wantErr: true},
		{name: "Error: MaxReceiveFrameSize below the 1024-byte floor is refused", modify: func(c *Config) { c.MaxReceiveFrameSize = 1023 }, wantErr: true},
		{name: "Error: a zero MaxReceiveFrameSize is refused", modify: func(c *Config) { c.MaxReceiveFrameSize = 0 }, wantErr: true},
		{name: "Error: a zero PingBacklog is refused", modify: func(c *Config) { c.PingBacklog = 0 }, wantErr: true},
	}

	for _, test := range tests {
		c := DefaultConfig()
		test.modify(c)
		err := VerifyConfig(c)
		switch {
		case err == nil && test.wantErr:
			t.Errorf("TestVerifyConfig(%s): got err == nil, want err != nil", test.name)
			continue
		case err != nil && !test.wantErr:
			t.Errorf("TestVerifyConfig(%s): got err == %s, want err == nil", test.name, err)
			continue
		case err == nil:
			continue
		}
		// Typed checks: a caller of Client/Server tells a bad Config (ErrInvalidConfig) from a failed session, and a
		// retry loop (retry/exponential) stops on errors.ErrPermanent instead of retrying a Config that cannot pass.
		if !errors.Is(err, ErrInvalidConfig) {
			t.Errorf("TestVerifyConfig(%s): got err == %v, want it to match ErrInvalidConfig", test.name, err)
		}
		if !errors.Is(err, errors.ErrPermanent) {
			t.Errorf("TestVerifyConfig(%s): got err == %v, want it to wrap errors.ErrPermanent", test.name, err)
		}
		if !classified(err) {
			t.Errorf("TestVerifyConfig(%s): got err == %v, want an errors.Error with a known Category and Type", test.name, err)
		}
	}
}

// TestEnqueueAccept floods a server session with SYN+RST pairs interleaved with live SYNs while an application accepts
// concurrently, so sweeps of the accept backlog race AcceptStream. Every live stream must come out of AcceptStream in
// arrival order unless the session refused it with an RST (a backlog genuinely full of live streams), and no dead
// stream may stay counted once the backlog is drained. A reset stream the application accepted before its RST arrived
// is a legitimate accept, so those are left out of the comparison.
func TestEnqueueAccept(t *testing.T) {
	t.Parallel()

	const rounds = 300
	cfg := quietConfig()
	cfg.AcceptBacklog = 4
	cfg.MaxIncomingStreams = 2 * rounds
	sess, peer, recorded := rawSession(t, false, cfg, &fakeMemory{})

	ctx := t.Context()
	accepted := make(chan uint32, rounds)
	ok := context.Pool(ctx).Default().Submit(ctx, func() {
		defer close(accepted)
		for {
			stream, err := sess.AcceptStream()
			if err != nil {
				return
			}
			accepted <- stream.StreamID()
		}
	})
	if !ok {
		t.Fatalf("TestEnqueueAccept: Submit: the accept loop was not started")
	}

	var live []uint32
	for i := uint32(0); i < rounds; i++ {
		l, d := 1+4*i, 3+4*i
		live = append(live, l)
		writeFrames(t, peer, encode(typeWindowUpdate, flagSYN, d, 0), encode(typeWindowUpdate, flagSYN, l, 0), encode(typeWindowUpdate, flagRST, d, 0))
	}
	seen, open := barrier(t, peer, recorded)
	if !open {
		t.Fatalf("TestEnqueueAccept: the session closed with %v, want it open", sess.shutdownErr)
	}

	// Every live stream ends up accepted or refused with an RST; the barrier's pong can pass RSTs queued before it, so
	// RSTs keep being read from recorded until every live stream is accounted for.
	refused := map[uint32]bool{}
	isRST := func(hdr header) bool { return hdr.MsgType() == typeWindowUpdate && hdr.Flags()&flagRST != 0 }
	for _, hdr := range seen {
		if isRST(hdr) {
			refused[hdr.StreamID()] = true
		}
	}
	var got []uint32
	accounted := func() bool {
		n := len(got)
		for _, id := range live {
			if refused[id] {
				n++
			}
		}
		return n >= len(live)
	}
	timer := time.NewTimer(5 * time.Second)
	defer timer.Stop()
	for !accounted() {
		select {
		case id := <-accepted:
			if id%4 == 1 {
				got = append(got, id)
			}
		case hdr := <-recorded:
			if isRST(hdr) {
				refused[hdr.StreamID()] = true
			}
		case <-timer.C:
			t.Fatalf("TestEnqueueAccept: %d accepted and %d refused of %d live streams within 5s", len(got), len(refused), len(live))
		}
	}
	var want []uint32
	for _, id := range live {
		if !refused[id] {
			want = append(want, id)
		}
	}
	if diff := pretty.Compare(want, got); diff != "" {
		t.Errorf("TestEnqueueAccept: accepted streams: -want +got:\n%s", diff)
	}
	waitFor(t, "the drained backlog counts no dead stream", func() bool {
		sess.streamLock.Lock()
		defer sess.streamLock.Unlock()
		return sess.backlogDead == 0 && len(sess.acceptCh) == 0
	})
}

// TestStart pins the session context's cancellation semantics: cancelling the context passed to Client or Server does
// not close the session, which stays fully usable (it opens a stream, exchanges data both ways) and closes normally.
func TestStart(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name string
		// client makes the session under test the client; its peer is the other end.
		client bool
	}{
		{name: "Success: a client session outlives the cancelled context it was made with", client: true},
		{name: "Success: a server session outlives the cancelled context it was made with", client: false},
	}

	for _, test := range tests {
		c1, c2 := net.Pipe()
		ctx, cancel := context.WithCancel(t.Context())
		mine, peerStart := Server, Client
		if test.client {
			mine, peerStart = Client, Server
		}
		sess, err := mine(ctx, c1, quietConfig(), nil)
		if err != nil {
			cancel()
			t.Fatalf("TestStart(%s): session: %s", test.name, err)
		}
		peer, err := peerStart(t.Context(), c2, quietConfig(), nil)
		if err != nil {
			cancel()
			t.Fatalf("TestStart(%s): peer session: %s", test.name, err)
		}
		t.Cleanup(func() {
			peer.Close()
			sess.Close()
		})
		cancel()

		if sess.IsClosed() {
			t.Errorf("TestStart(%s): the session closed when its context was cancelled", test.name)
			continue
		}
		open, cancelOpen := context.WithTimeout(t.Context(), 5*time.Second)
		stream, err := sess.OpenStream(open)
		cancelOpen()
		if err != nil {
			t.Errorf("TestStart(%s): OpenStream after the cancel: got err == %s, want err == nil", test.name, err)
			continue
		}
		remote, err := acceptWithin(t, peer)
		if err != nil {
			t.Errorf("TestStart(%s): peer AcceptStream: got err == %s, want err == nil", test.name, err)
			continue
		}
		stream.SetDeadline(time.Now().Add(5 * time.Second))
		remote.SetDeadline(time.Now().Add(5 * time.Second))
		// net.Pipe is synchronous, but each session's send loop writes while its receive loop reads, so a write and
		// the peer's read on the same goroutine do not deadlock.
		if _, err := stream.Write([]byte("ping")); err != nil {
			t.Errorf("TestStart(%s): Write: got err == %s, want err == nil", test.name, err)
			continue
		}
		got := make([]byte, 4)
		if err := readFull(remote, got); err != nil || string(got) != "ping" {
			t.Errorf("TestStart(%s): peer read: got %q, %v, want \"ping\", nil", test.name, got, err)
			continue
		}
		if _, err := remote.Write([]byte("pong")); err != nil {
			t.Errorf("TestStart(%s): peer Write: got err == %s, want err == nil", test.name, err)
			continue
		}
		if err := readFull(stream, got); err != nil || string(got) != "pong" {
			t.Errorf("TestStart(%s): read: got %q, %v, want \"pong\", nil", test.name, got, err)
			continue
		}
		if err := stream.Close(); err != nil {
			t.Errorf("TestStart(%s): stream Close: got err == %s, want err == nil", test.name, err)
		}
		if err := sess.Close(); err != nil {
			t.Errorf("TestStart(%s): session Close: got err == %s, want err == nil", test.name, err)
		}
		if !sess.IsClosed() {
			t.Errorf("TestStart(%s): the session is open after Close", test.name)
		}
	}
}

// TestStartLogs pins that a session logs through the context it was made with: the peer sends a GoAway with an
// unknown error code, the session logs one line naming the code, and that line reaches the context's logger and not the
// process's default logger. Each row uses a code of its own, so rows and other tests cannot see each other's lines.
func TestStartLogs(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name   string
		client bool
		code   uint32
	}{
		{name: "Success: a client session logs to its context's logger", client: true, code: 0x5eed01},
		{name: "Success: a server session logs to its context's logger", client: false, code: 0x5eed02},
	}

	for _, test := range tests {
		want := fmt.Sprintf("%s%d", watchPrefix, test.code)
		// captured outlives the test: with -count, earlier runs of this row left their lines in it.
		before := captured.count(want)
		sess, peer, _ := rawSessionCtx(t, captureCtx, test.client, quietConfig(), &fakeMemory{})
		writeFrames(t, peer, encode(typeGoAway, 0, 0, test.code))
		if !within(5*time.Second, sess.IsClosed) {
			t.Errorf("TestStartLogs(%s): the session did not close on the GoAway", test.name)
			continue
		}
		if got := captured.count(want) - before; got != 1 {
			t.Errorf("TestStartLogs(%s): lines %q on the context's logger: got %d, want 1", test.name, want, got)
		}
		if got := defaultSeen.count(want); got != 0 {
			t.Errorf("TestStartLogs(%s): lines %q on the default logger: got %d, want 0", test.name, want, got)
		}
	}
}

// errInjectedWrite is the write error TestRecvSendLoopDone makes the session's connection return.
var errInjectedWrite = errors.New("injected write failure")

// TestRecvSendLoopDone: the receive loop is parked in sendRST (refusing a SYN) on a full control lane when the send
// loop's write fails. park then returns the internal errSendLoopDone up the receive loop; that sentinel must not become
// the session's error, also when the receive loop gets to close the session before send does (sendErrHook holds send
// back until the session closed, or 500 ms): the session's error is the write error. A write that timed out is
// reported as ErrConnectionWriteTimeout wrapping the connection's own error.
func TestRecvSendLoopDone(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name string
		// holdSend makes send wait (sendErrHook) for the receive loop's close before it takes shutdownLock.
		holdSend bool
		// writeErr is what the connection's write returns; nil means errInjectedWrite.
		writeErr error
		// want are the errors the session's error must wrap; nil means errInjectedWrite alone.
		want []error
	}{
		{name: "Success: the session's error is the write error when send records it first"},
		{name: "Success: the session's error is the write error when the receive loop gets there first", holdSend: true},
		{
			name:     "Success: a timed-out write is ErrConnectionWriteTimeout wrapping the connection's error",
			holdSend: true,
			writeErr: os.ErrDeadlineExceeded,
			want:     []error{ErrConnectionWriteTimeout, os.ErrDeadlineExceeded},
		},
	}
	for _, test := range tests {
		c1, c2 := net.Pipe()
		conn := &recConn{Conn: c1}
		stalled := conn.stall()
		cfg := quietConfig()
		cfg.MaxIncomingStreams = 0
		sess, err := Client(t.Context(), conn, cfg, nil)
		if err != nil {
			t.Fatalf("TestRecvSendLoopDone(%s): Client: %s", test.name, err)
		}
		t.Cleanup(func() {
			conn.release()
			sess.Close()
			c2.Close()
		})
		// The startup ping parks the send loop in its write: nothing takes from the queue from here.
		select {
		case <-stalled:
		case <-time.After(5 * time.Second):
			t.Fatalf("TestRecvSendLoopDone(%s): the send loop never wrote", test.name)
		}
		fillCtrlLane(t, sess)
		if test.holdSend {
			sess.sendErrHook = func() {
				select {
				case <-sess.shutdownCh:
				case <-time.After(500 * time.Millisecond):
				}
			}
		}
		// MaxIncomingStreams 0: the receive loop refuses the peer's SYN with an RST, which parks on the full lane.
		writeFrames(t, c2, encode(typeWindowUpdate, flagSYN, 2, 0))
		waitFor(t, "the RST parked", func() bool {
			sess.queue.mu.Lock()
			defer sess.queue.mu.Unlock()
			return len(sess.queue.ctrlWait) == 1
		})
		writeErr, want := test.writeErr, test.want
		if writeErr == nil {
			writeErr, want = errInjectedWrite, []error{errInjectedWrite}
		}
		conn.fail(writeErr)
		conn.release()

		if !within(5*time.Second, sess.IsClosed) {
			t.Errorf("TestRecvSendLoopDone(%s): the session did not close after its write failed", test.name)
			continue
		}
		// The session's error is what OpenStream and AcceptStream report: it must be the cause (the write error, and
		// for a timeout the documented ErrConnectionWriteTimeout too), never the internal sentinel, which no caller can
		// match.
		_, err = sess.OpenStream(t.Context())
		if errors.Is(err, errSendLoopDone) {
			t.Errorf("TestRecvSendLoopDone(%s): OpenStream after the close: got err == %v, want the write error, not errSendLoopDone", test.name, err)
		}
		for _, w := range want {
			if !errors.Is(err, w) {
				t.Errorf("TestRecvSendLoopDone(%s): OpenStream after the close: got err == %v, want it to wrap %v", test.name, err, w)
			}
		}
		if !classified(err) {
			t.Errorf("TestRecvSendLoopDone(%s): OpenStream after the close: got err == %v, want an errors.Error with a known Category and Type", test.name, err)
		}
	}
}

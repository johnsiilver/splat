package yamux

import (
	"io"
	"math"
	"net"
	"sync/atomic"
	"testing"
	"time"

	"github.com/gostdlib/base/context"
	"github.com/gostdlib/base/values/sizes"
	"github.com/kylelemons/godebug/pretty"

	"github.com/johnsiilver/splat/errors"
)

// rawFrame is one frame a test peer writes by hand.
type rawFrame struct {
	msgType uint8
	flags   uint16
	length  uint32 // for DATA, the payload length is taken from payload instead
	payload []byte
}

func (f rawFrame) bytes() []byte {
	length := f.length
	if f.msgType == typeData {
		length = uint32(len(f.payload))
	}
	hdr := encode(f.msgType, f.flags, 1, length)
	return append(hdr[:], f.payload...)
}

// TestHandleGoAway drives a Go client session from a hand-written server peer. The peer ACKs the client's stream 1,
// then writes frames that include a GO_AWAY, and the client reads the stream to its end.
func TestHandleGoAway(t *testing.T) {
	t.Parallel()

	ack := rawFrame{msgType: typeWindowUpdate, flags: flagACK}
	hello := rawFrame{msgType: typeData, payload: []byte("hello")}
	world := rawFrame{msgType: typeData, payload: []byte(" world")}
	fin := rawFrame{msgType: typeData, flags: flagFIN}
	normal := rawFrame{msgType: typeGoAway, length: goAwayNormal}
	protoErr := rawFrame{msgType: typeGoAway, length: goAwayProtoErr}

	tests := []struct {
		name string
		// frames are written by the peer after the client opened stream 1.
		frames []rawFrame
		// hangUp closes the peer's end of the connection once frames are written.
		hangUp            bool
		wantData          string
		wantReadErr       bool
		wantSessionClosed bool
		wantOpenErr       bool
	}{
		{
			name:        "Success: a normal GO_AWAY keeps serving the open stream and refuses new streams",
			frames:      []rawFrame{ack, hello, normal, world, fin},
			wantData:    "hello world",
			wantOpenErr: true,
		},
		{
			name:              "Success: the open stream drains after a normal GO_AWAY and the peer hanging up",
			frames:            []rawFrame{ack, hello, normal, world, fin},
			hangUp:            true,
			wantData:          "hello world",
			wantSessionClosed: true,
			wantOpenErr:       true,
		},
		{
			name:              "Success: the session ends when the peer hangs up without a GO_AWAY",
			frames:            []rawFrame{ack, hello, world, fin},
			hangUp:            true,
			wantData:          "hello world",
			wantSessionClosed: true,
			wantOpenErr:       true,
		},
		{
			name:              "Error: an error-code GO_AWAY ends the session",
			frames:            []rawFrame{ack, hello, protoErr},
			wantReadErr:       true,
			wantSessionClosed: true,
			wantOpenErr:       true,
		},
	}

	for _, test := range tests {
		clientConn, peerConn := net.Pipe()
		config := DefaultConfig()
		config.EnableKeepAlive = false
		sess, err := Client(t.Context(), clientConn, config, nil)
		if err != nil {
			t.Fatalf("TestHandleGoAway(%s): Client: %v", test.name, err)
		}
		// net.Pipe is synchronous: drain everything the client writes (SYN, window updates, pings).
		// The drain parks until the pipe closes: the package's default pool, never a Limited one.
		if !context.Pool(t.Context()).Default().Submit(t.Context(), func() { _, _ = io.Copy(io.Discard, peerConn) }) {
			t.Fatalf("TestHandleGoAway(%s): Submit refused the drain", test.name)
		}

		stream, err := sess.OpenStream(t.Context())
		if err != nil {
			t.Fatalf("TestHandleGoAway(%s): OpenStream: %v", test.name, err)
		}
		for _, f := range test.frames {
			// A failed write means the client already dropped the connection; the checks below report what that cost.
			if _, err := peerConn.Write(f.bytes()); err != nil {
				break
			}
		}
		if test.hangUp {
			peerConn.Close()
		}

		stream.SetReadDeadline(time.Now().Add(5 * time.Second))
		got, err := io.ReadAll(stream)
		switch {
		case err == nil && test.wantReadErr:
			t.Errorf("TestHandleGoAway(%s): read: got err == nil, want err != nil", test.name)
		case err != nil && !test.wantReadErr:
			t.Errorf("TestHandleGoAway(%s): read: got err == %s, want err == nil", test.name, err)
		case err == nil && string(got) != test.wantData:
			t.Errorf("TestHandleGoAway(%s): read: got %q, want %q", test.name, got, test.wantData)
		}

		closed := false
		select {
		case <-sess.CloseChan():
			closed = true
		case <-time.After(time.Second):
		}
		if closed != test.wantSessionClosed {
			t.Errorf("TestHandleGoAway(%s): session closed == %v, want %v", test.name, closed, test.wantSessionClosed)
		}

		_, err = sess.OpenStream(t.Context())
		switch {
		case err == nil && test.wantOpenErr:
			t.Errorf("TestHandleGoAway(%s): OpenStream after: got err == nil, want err != nil", test.name)
		case err != nil && !test.wantOpenErr:
			t.Errorf("TestHandleGoAway(%s): OpenStream after: got err == %s, want err == nil", test.name, err)
		}

		sess.Close()
		peerConn.Close()
	}
}

// smallSockBuf is the socket buffer size tcpSession sets with small: small enough that a few frames fill the
// session's send buffer and the peer's receive buffer.
const smallSockBuf = 4 * sizes.KiB

// tcpSession returns a server session on the accepted end of a loopback TCP connection (a *net.TCPConn, which has
// CloseWrite) and the dialed peer end. With small, the session's send buffer and the peer's receive buffer are cut to
// smallSockBuf before the session starts.
func tcpSession(t *testing.T, cfg *Config, small bool) (*Session, *net.TCPConn) {
	t.Helper()

	ln, err := net.ListenTCP("tcp", &net.TCPAddr{IP: net.IPv4(127, 0, 0, 1)})
	if err != nil {
		t.Fatalf("%s: tcpSession: Listen: %v", t.Name(), err)
	}
	defer ln.Close()
	peer, err := net.DialTCP("tcp", nil, ln.Addr().(*net.TCPAddr))
	if err != nil {
		t.Fatalf("%s: tcpSession: Dial: %v", t.Name(), err)
	}
	conn, err := ln.AcceptTCP()
	if err != nil {
		peer.Close()
		t.Fatalf("%s: tcpSession: Accept: %v", t.Name(), err)
	}
	if small {
		if err := peer.SetReadBuffer(smallSockBuf); err != nil {
			t.Fatalf("%s: tcpSession: SetReadBuffer: %v", t.Name(), err)
		}
		if err := conn.SetWriteBuffer(smallSockBuf); err != nil {
			t.Fatalf("%s: tcpSession: SetWriteBuffer: %v", t.Name(), err)
		}
	}
	sess, err := Server(t.Context(), conn, cfg, nil)
	if err != nil {
		peer.Close()
		conn.Close()
		t.Fatalf("%s: tcpSession: Server: %v", t.Name(), err)
	}
	t.Cleanup(func() {
		sess.Close()
		peer.Close()
	})
	return sess, peer
}

// rawTCPSession is rawSession over loopback TCP (tcpSession): a server session, its peer, and the headers of every
// frame the session writes, on a channel that closes when the peer reads EOF or an error.
func rawTCPSession(t *testing.T, cfg *Config) (*Session, net.Conn, <-chan header) {
	t.Helper()

	sess, peer := tcpSession(t, cfg, false)
	return sess, peer, recordFrames(t.Context(), t, peer)
}

// rawBytes returns hdr followed by payload, as a peer writes them.
func rawBytes(hdr header, payload ...byte) []byte {
	return append(hdr[:], payload...)
}

// writeRaw writes chunks to the session from its peer, stopping at the first failed write: a session that detected a
// violation stops reading and closes the connection, so a later write may fail.
func writeRaw(peer net.Conn, chunks [][]byte) {
	for _, c := range chunks {
		if _, err := peer.Write(c); err != nil {
			return
		}
	}
}

// collect returns every header on recorded until it closes, failing t when it is still open after 5 seconds.
func collect(t *testing.T, recorded <-chan header) []header {
	t.Helper()

	timer := time.NewTimer(5 * time.Second)
	defer timer.Stop()
	var got []header
	for {
		select {
		case hdr, ok := <-recorded:
			if !ok {
				return got
			}
			got = append(got, hdr)
		case <-timer.C:
			t.Fatalf("%s: collect: the session's connection is still open after 5s", t.Name())
			return got
		}
	}
}

// goAwayCodes returns the error codes of the GoAway frames in hdrs, in order.
func goAwayCodes(hdrs []header) []uint32 {
	var codes []uint32
	for _, hdr := range hdrs {
		if hdr.MsgType() == typeGoAway {
			codes = append(codes, hdr.Length())
		}
	}
	return codes
}

// flood writes zero bytes to peer, as a peer that is still sending after its violation, until stop is set or a write
// fails. It returns a channel that closes when it stopped.
func flood(t *testing.T, peer net.Conn, stop *atomic.Bool) <-chan struct{} {
	t.Helper()

	done := make(chan struct{})
	// The peer's write deadline bounds a write the session no longer reads.
	peer.SetWriteDeadline(time.Now().Add(5 * time.Second))
	// A write loop that runs until stop or a failed write: the default pool, never a Limited one.
	ok := context.Pool(t.Context()).Default().Submit(t.Context(), func() {
		defer close(done)
		chunk := make([]byte, 4*sizes.KiB)
		for !stop.Load() {
			if _, err := peer.Write(chunk); err != nil {
				return
			}
		}
	})
	if !ok {
		t.Fatalf("%s: flood: Submit: the write loop was not started", t.Name())
	}
	return done
}

// violations are the frames a client peer writes to commit each protocol violation on a server session configured by
// violationConfig, with the sentinel the session's error wraps.
var violations = []struct {
	name     string
	frames   [][]byte
	sentinel error
}{
	{
		name:     "a frame with protocol version 1",
		frames:   [][]byte{func() []byte { h := encode(typePing, flagSYN, 0, 1); h[0] = 1; return h[:] }()},
		sentinel: ErrInvalidVersion,
	},
	{
		name:     "a frame with an unknown message type",
		frames:   [][]byte{rawBytes(encode(typeGoAway+1, 0, 0, 0))},
		sentinel: ErrInvalidMsgType,
	},
	{
		name:     "a SYN with the session ID 0",
		frames:   [][]byte{rawBytes(encode(typeWindowUpdate, flagSYN, 0, 0))},
		sentinel: ErrInvalidStreamID,
	},
	{
		name:     "a SYN with a stream ID of the server's own parity",
		frames:   [][]byte{rawBytes(encode(typeWindowUpdate, flagSYN, 2, 0))},
		sentinel: ErrInvalidStreamID,
	},
	{
		name:     "a second SYN for an open stream",
		frames:   [][]byte{rawBytes(encode(typeWindowUpdate, flagSYN, 1, 0)), rawBytes(encode(typeWindowUpdate, flagSYN, 1, 0))},
		sentinel: ErrDuplicateStream,
	},
	{
		name:     "a DATA frame over MaxReceiveFrameSize",
		frames:   [][]byte{rawBytes(encode(typeData, 0, 1, violationFrameMax+1))},
		sentinel: ErrFrameTooLarge,
	},
	{
		name:     "a DATA frame over the stream's receive window",
		frames:   [][]byte{rawBytes(encode(typeWindowUpdate, flagSYN, 1, 0)), rawBytes(encode(typeData, 0, 1, initialStreamWindow+1))},
		sentinel: ErrRecvWindowExceeded,
	},
	{
		name:     "a window update that overflows the stream's send window",
		frames:   [][]byte{rawBytes(encode(typeWindowUpdate, flagSYN, 1, 0)), rawBytes(encode(typeWindowUpdate, 0, 1, math.MaxUint32-initialStreamWindow+1))},
		sentinel: ErrSendWindowOverflow,
	},
}

// violationFrameMax is the MaxReceiveFrameSize of violationConfig: larger than the initial stream window, so a DATA
// frame can exceed the window without exceeding the frame limit.
const violationFrameMax = 4 * initialStreamWindow

// violationConfig is the config of the sessions the violations are committed on.
func violationConfig() *Config {
	cfg := quietConfig()
	cfg.MaxReceiveFrameSize = violationFrameMax
	return cfg
}

// wellFormed are the frames of a well-formed exchange: the client peer opens stream 1 and sends it five bytes.
var wellFormed = [][]byte{rawBytes(encode(typeWindowUpdate, flagSYN, 1, 0)), rawBytes(encode(typeData, 0, 1, 5), []byte("hello")...)}

func TestRecv(t *testing.T) {
	t.Parallel()

	type row struct {
		name   string
		frames [][]byte
		// sentinel is the violation the session's error must wrap when wantErr is set.
		sentinel error
		wantErr  bool
	}
	tests := []row{
		{name: "Success: a well-formed exchange produces no GoAway and the session stays open", frames: wellFormed},
	}
	for _, v := range violations {
		tests = append(tests, row{name: "Error: " + v.name + " gets exactly one protocol-error GoAway before the close", frames: v.frames, sentinel: v.sentinel, wantErr: true})
	}

	for _, test := range tests {
		sess, peer, recorded := rawSession(t, false, violationConfig(), &fakeMemory{})
		writeRaw(peer, test.frames)

		if !test.wantErr {
			seen, open := barrier(t, peer, recorded)
			if !open {
				t.Errorf("TestRecv(%s): the session closed with %v, want it open", test.name, sess.shutdownErr)
				continue
			}
			if codes := goAwayCodes(seen); len(codes) != 0 {
				t.Errorf("TestRecv(%s): got GoAways with codes %v, want none", test.name, codes)
			}
			continue
		}

		if diff := pretty.Compare([]uint32{goAwayProtoErr}, goAwayCodes(collect(t, recorded))); diff != "" {
			t.Errorf("TestRecv(%s): GoAway codes on the wire: -want +got:\n%s", test.name, diff)
		}
		if !within(5*time.Second, sess.IsClosed) {
			t.Errorf("TestRecv(%s): the session did not close", test.name)
			continue
		}
		// The sentinels are the documented errors a session ends with (const.go), and recv branches on the
		// violation's identity (isProtocolErr) to send the GoAway: the error OpenStream reports must still be it.
		_, err := sess.OpenStream(t.Context())
		if !errors.Is(err, test.sentinel) {
			t.Errorf("TestRecv(%s): OpenStream after the close: got err == %v, want it to wrap %v", test.name, err, test.sentinel)
		}
		if !classified(err) {
			t.Errorf("TestRecv(%s): OpenStream after the close: got err == %v, want an errors.Error with a known Category and Type", test.name, err)
		}
	}
}

// tcpRuns is how many sessions TestRecvTCP runs per row. Every one must deliver the GoAway: after the write, close
// half-closes the connection, so the GoAway and then the FIN are queued ahead of any RST, and drains what the peer
// still sends until EOF or goAwayDrainTime, so the peer, which stops sending once it read the GoAway, leaves no
// unread data behind that would make the final close send an RST.
const tcpRuns = 5

func TestRecvTCP(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name    string
		frames  [][]byte
		wantErr bool
	}{
		{name: "Success: a well-formed exchange over TCP produces no GoAway and the session stays open", frames: wellFormed},
		{name: "Error: a DATA frame over MaxReceiveFrameSize whose peer keeps writing still gets the GoAway", frames: violations[5].frames, wantErr: true},
		{name: "Error: a frame with protocol version 1 whose peer keeps writing still gets the GoAway", frames: violations[0].frames, wantErr: true},
		{name: "Error: a second SYN for an open stream whose peer keeps writing still gets the GoAway", frames: violations[4].frames, wantErr: true},
	}

	for _, test := range tests {
		for run := 0; run < tcpRuns; run++ {
			sess, peer := tcpSession(t, violationConfig(), true)
			// The session has a backlog for the peer, which does not read yet: two streams each write a full window,
			// more than the send loop takes in one batch, so once the send loop is stuck writing into the full send
			// buffer and peer receive buffer, data items stay queued. The GoAway then queues in the kernel behind the
			// rest of that batch and has not left the session's socket when the session closes. The writes end with an
			// error when the session closes.
			for i := 0; i < 2; i++ {
				stream, err := sess.OpenStream(t.Context())
				if err != nil {
					t.Fatalf("TestRecvTCP(%s): run %d: OpenStream: %v", test.name, run, err)
				}
				if !context.Pool(t.Context()).Default().Submit(t.Context(), func() { stream.Write(make([]byte, initialStreamWindow)) }) {
					t.Fatalf("TestRecvTCP(%s): run %d: Submit: the backlog write was not started", test.name, run)
				}
			}
			waitFor(t, "the send loop is stuck with data queued", func() bool { return sess.queue.length() > 0 })
			writeRaw(peer, test.frames)
			recorded := recordFrames(t.Context(), t, peer)

			if !test.wantErr {
				seen, open := barrier(t, peer, recorded)
				if !open {
					t.Errorf("TestRecvTCP(%s): run %d: the session closed with %v, want it open", test.name, run, sess.shutdownErr)
					break
				}
				if codes := goAwayCodes(seen); len(codes) != 0 {
					t.Errorf("TestRecvTCP(%s): run %d: got GoAways with codes %v, want none", test.name, run, codes)
				}
				continue
			}

			// The peer is still sending when the session reads its violation and closes: the bytes it has not read
			// yet are what used to make the kernel reset the connection.
			var stop atomic.Bool
			done := flood(t, peer, &stop)
			var codes []uint32
			timer := time.NewTimer(5 * time.Second)
		read:
			for {
				select {
				case hdr, ok := <-recorded:
					if !ok {
						break read
					}
					if hdr.MsgType() == typeGoAway {
						codes = append(codes, hdr.Length())
						stop.Store(true)
					}
				case <-timer.C:
					t.Fatalf("TestRecvTCP(%s): run %d: the session's connection is still open after 5s", test.name, run)
				}
			}
			timer.Stop()
			stop.Store(true)
			<-done
			if diff := pretty.Compare([]uint32{goAwayProtoErr}, codes); diff != "" {
				t.Errorf("TestRecvTCP(%s): run %d: GoAway codes the peer read: -want +got:\n%s", test.name, run, diff)
				break
			}
		}
	}
}

func TestClose(t *testing.T) {
	// Not parallel: every row asserts that the close finishes within a wall-time bound.

	// bound is the documented GoAway cost of a close, goAwayWaitTime + goAwayDrainTime, plus scheduling slack.
	const bound = goAwayWaitTime + goAwayDrainTime + 500*time.Millisecond

	violate := func(sess *Session, peer net.Conn) { writeRaw(peer, violations[2].frames) }
	tests := []struct {
		name string
		tcp  bool
		// trigger starts the close: a call on the session, or a violation written by the peer, which then stays silent
		// with the connection open.
		trigger   func(sess *Session, peer net.Conn)
		wantCodes []uint32
	}{
		{
			name:    "Success: Close over net.Pipe sends no GoAway",
			trigger: func(sess *Session, _ net.Conn) { sess.Close() },
		},
		{
			name:    "Success: Close over TCP sends no GoAway",
			tcp:     true,
			trigger: func(sess *Session, _ net.Conn) { sess.Close() },
		},
		{
			name:      "Success: CloseWithError over net.Pipe delivers its code",
			trigger:   func(sess *Session, _ net.Conn) { sess.CloseWithError(goAwayInternalErr) },
			wantCodes: []uint32{goAwayInternalErr},
		},
		{
			name:      "Success: CloseWithError over TCP delivers its code and a silent peer cannot hold the close open",
			tcp:       true,
			trigger:   func(sess *Session, _ net.Conn) { sess.CloseWithError(goAwayInternalErr) },
			wantCodes: []uint32{goAwayInternalErr},
		},
		{
			name:      "Success: a protocol violation over net.Pipe closes within the bound",
			trigger:   violate,
			wantCodes: []uint32{goAwayProtoErr},
		},
		{
			name:      "Success: a protocol violation over TCP whose peer stays silent and open closes within the bound",
			tcp:       true,
			trigger:   violate,
			wantCodes: []uint32{goAwayProtoErr},
		},
	}

	for _, test := range tests {
		var (
			sess     *Session
			peer     net.Conn
			recorded <-chan header
		)
		switch {
		case test.tcp:
			sess, peer, recorded = rawTCPSession(t, quietConfig())
		default:
			sess, peer, recorded = rawSession(t, false, quietConfig(), &fakeMemory{})
		}

		start := time.Now()
		test.trigger(sess, peer)
		select {
		case <-sess.CloseChan():
		case <-time.After(5 * time.Second):
			t.Errorf("TestClose(%s): the session did not start closing within 5s", test.name)
			continue
		}
		// Close waits on shutdownLock for the close in progress to finish, then returns at once.
		sess.Close()
		if elapsed := time.Since(start); elapsed > bound {
			t.Errorf("TestClose(%s): the close took %v, want at most %v", test.name, elapsed, bound)
		}
		if diff := pretty.Compare(test.wantCodes, goAwayCodes(collect(t, recorded))); diff != "" {
			t.Errorf("TestClose(%s): GoAway codes on the wire: -want +got:\n%s", test.name, diff)
		}
	}
}

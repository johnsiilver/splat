package yamux

import (
	"net"
	"os"
	"os/exec"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	gsync "github.com/gostdlib/base/concurrency/sync"

	"github.com/johnsiilver/splat/buffers"
	"github.com/johnsiilver/splat/errors"
)

// loopPanicEnv selects the body that TestLoopPanicChild runs. TestLoopPanic sets it in the child's environment.
const loopPanicEnv = "YAMUX_LOOP_PANIC_CHILD"

const (
	// childTimeout is the child's own -test.timeout.
	childTimeout = 30 * time.Second
	// childBound is the wall-clock time a child must finish in. A test timeout also exits 2, so a child that takes as
	// long as childTimeout must not count as a panic.
	childBound = 15 * time.Second
)

// fakeConn is a net.Conn that drives a Session without a peer. Read returns the bytes in in, then blocks until Close.
// Write discards the bytes and offers each frame's header on writes (dropped when writes is full). The panic fields
// make Read or Write panic, and a non-nil gate holds every Write until the gate closes.
type fakeConn struct {
	in         []byte
	readPanic  bool
	writePanic bool
	gate       chan struct{}
	writes     chan header
	closed     chan struct{}
	closing    atomic.Bool
}

func newFakeConn(in []byte) *fakeConn {
	return &fakeConn{in: in, writes: make(chan header, 64), closed: make(chan struct{})}
}

func (c *fakeConn) Read(p []byte) (int, error) {
	if c.readPanic {
		panic("fakeConn: Read panics")
	}
	if len(c.in) > 0 {
		n := copy(p, c.in)
		c.in = c.in[n:]
		return n, nil
	}
	<-c.closed
	return 0, net.ErrClosed
}

func (c *fakeConn) Write(p []byte) (int, error) {
	if c.writePanic {
		panic("fakeConn: Write panics")
	}
	var hdr header
	copy(hdr[:], p)
	select {
	case c.writes <- hdr:
	default:
	}
	if c.gate != nil {
		select {
		case <-c.gate:
		case <-c.closed:
			return 0, net.ErrClosed
		}
	}
	select {
	case <-c.closed:
		return 0, net.ErrClosed
	default:
	}
	return len(p), nil
}

func (c *fakeConn) Close() error {
	if c.closing.CompareAndSwap(false, true) {
		close(c.closed)
	}
	return nil
}

func (c *fakeConn) LocalAddr() net.Addr              { return pipeAddr{} }
func (c *fakeConn) RemoteAddr() net.Addr             { return pipeAddr{} }
func (c *fakeConn) SetDeadline(time.Time) error      { return nil }
func (c *fakeConn) SetReadDeadline(time.Time) error  { return nil }
func (c *fakeConn) SetWriteDeadline(time.Time) error { return nil }

// quietConfig is DefaultConfig without keepalives or log output.
func quietConfig() *Config {
	config := DefaultConfig()
	config.EnableKeepAlive = false
	return config
}

// childEnviron is the parent's environment without loopPanicEnv and without GOTRACEBACK, so the child's panic exit
// status is Go's default.
func childEnviron() []string {
	var env []string
	for _, kv := range os.Environ() {
		if strings.HasPrefix(kv, loopPanicEnv+"=") || strings.HasPrefix(kv, "GOTRACEBACK=") {
			continue
		}
		env = append(env, kv)
	}
	return env
}

// TestLoopPanic runs TestLoopPanicChild in a child process for each row. A panic in the send loop or the receive
// loop must end the process (exit status 2, Go's unrecovered-panic status; a failed test exits 1). The loops must not
// turn a panic into a session error.
func TestLoopPanic(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name string
		// child is the value of loopPanicEnv: the body TestLoopPanicChild runs.
		child    string
		wantExit int
	}{
		{
			name:     "Success: a session over a connection that does not panic closes and the child exits 0",
			child:    "clean",
			wantExit: 0,
		},
		{
			name:     "Error: a panic in the connection's Write in the send loop ends the process with exit status 2",
			child:    "write",
			wantExit: 2,
		},
		{
			name:     "Error: a panic in the connection's Read in the receive loop ends the process with exit status 2",
			child:    "read",
			wantExit: 2,
		},
		{
			name:     "Error: a queued frame that the sender released panics in takeQueued and ends the process with exit status 2",
			child:    "stale",
			wantExit: 2,
		},
	}

	for _, test := range tests {
		start := time.Now()
		cmd := exec.CommandContext(t.Context(), os.Args[0], "-test.run=^TestLoopPanicChild$", "-test.count=1", "-test.timeout="+childTimeout.String())
		cmd.Env = append(childEnviron(), loopPanicEnv+"="+test.child)
		out, err := cmd.CombinedOutput()
		elapsed := time.Since(start)

		exit := 0
		var exitErr *exec.ExitError
		switch {
		case err == nil:
		case errors.As(err, &exitErr):
			exit = exitErr.ExitCode()
		default:
			t.Errorf("TestLoopPanic(%s): could not run the child: %s", test.name, err)
			continue
		}
		if elapsed >= childBound {
			t.Errorf("TestLoopPanic(%s): child took %s, want less than %s (a child timeout also exits 2)\n%s", test.name, elapsed, childBound, out)
			continue
		}
		if exit != test.wantExit {
			t.Errorf("TestLoopPanic(%s): got child exit status %d, want %d\n%s", test.name, exit, test.wantExit, out)
		}
	}
}

// TestLoopPanicChild is the child body of TestLoopPanic. It runs only in a child process that has loopPanicEnv set;
// in a normal run it skips. Each body starts one client session over a fakeConn and waits for the session to close.
// If a loop recovers a panic, the session closes with an error and the child exits 0.
func TestLoopPanicChild(t *testing.T) {
	t.Parallel()

	child := os.Getenv(loopPanicEnv)
	if child == "" {
		t.Skip("TestLoopPanicChild: runs only as a child process of TestLoopPanic")
	}

	conn := newFakeConn(nil)
	switch child {
	case "clean":
	case "write":
		conn.writePanic = true
	case "read":
		conn.readPanic = true
	case "stale":
		conn.gate = make(chan struct{})
	default:
		t.Fatalf("TestLoopPanicChild: unknown child %q", child)
	}

	sess, err := Client(t.Context(), conn, quietConfig(), nil)
	if err != nil {
		t.Fatalf("TestLoopPanicChild(%s): Client: got err == %s, want err == nil", child, err)
	}

	switch child {
	case "clean":
		sess.Close()
	case "write":
		// Queue a frame through the internal send path, so the send loop calls Write.
		if err := sess.GoAway(); err != nil {
			t.Fatalf("TestLoopPanicChild(%s): GoAway: got err == %s, want err == nil", child, err)
		}
	case "stale":
		queueStale(t, sess, conn)
	}

	select {
	case <-sess.CloseChan():
	case <-time.After(5 * time.Second):
		t.Errorf("TestLoopPanicChild(%s): session did not close within 5s", child)
	}
}

// queueStale holds the send loop inside Write, queues a frame on the send queue, releases the frame through the sender's
// handle, and lets the send loop go on. The send loop then takes a released frame, and takeQueued's Transfer panics.
func queueStale(t *testing.T, sess *Session, conn *fakeConn) {
	t.Helper()

	if err := sess.GoAway(); err != nil {
		t.Fatalf("TestLoopPanicChild(stale): GoAway: got err == %s, want err == nil", err)
	}
	select {
	case <-conn.writes:
	case <-time.After(5 * time.Second):
		t.Fatalf("TestLoopPanicChild(stale): the send loop did not call Write within 5s")
	}

	ctx := t.Context()
	stale := buffers.Get(ctx, gsync.NextOwner(), headerSize)
	hdr := encode(typePing, flagSYN, 0, 1)
	copy(stale.Bytes(), hdr[:])
	if res := sess.queue.tryPut(sendItem{frame: stale}, false); res != putQueued {
		t.Fatalf("TestLoopPanicChild(stale): could not queue the stale frame")
	}
	stale.Release(ctx)
	close(conn.gate)
}

// TestRecvLoop feeds a server session one frame and then a marker ping. A frame that breaks the protocol ends the
// session with an error and the test process stays alive. A good frame is consumed, the marker ping gets its pong,
// and the session stays open.
func TestRecvLoop(t *testing.T) {
	t.Parallel()

	const markerID = 77
	marker := encode(typePing, flagSYN, 0, markerID)

	ping := encode(typePing, flagSYN, 0, 7)
	badVersion := ping
	badVersion[0] = protoVersion + 1
	badType := ping
	badType[1] = typeGoAway + 1

	data := encode(typeData, flagSYN, 1, 5)
	overWindow := encode(typeData, flagSYN, 1, initialStreamWindow+1)

	tests := []struct {
		name    string
		frame   []byte
		wantErr bool
	}{
		{
			name:  "Success: a ping frame is answered and the session stays open",
			frame: ping[:],
		},
		{
			name:  "Success: a data frame inside the receive window opens a stream and the session stays open",
			frame: append(data[:], "hello"...),
		},
		{
			name:    "Error: a frame with an unknown protocol version ends the session",
			frame:   badVersion[:],
			wantErr: true,
		},
		{
			name:    "Error: a frame with an unknown message type ends the session",
			frame:   badType[:],
			wantErr: true,
		},
		{
			name:    "Error: a data frame larger than the receive window ends the session",
			frame:   overWindow[:],
			wantErr: true,
		},
	}

	for _, test := range tests {
		in := append(append([]byte{}, test.frame...), marker[:]...)
		conn := newFakeConn(in)
		sess, err := Server(t.Context(), conn, quietConfig(), nil)
		if err != nil {
			t.Fatalf("TestRecvLoop(%s): Server: got err == %s, want err == nil", test.name, err)
		}

		closed, ok := waitPongOrClose(sess, conn, markerID)
		if !ok {
			t.Errorf("TestRecvLoop(%s): no pong for the marker ping and the session did not close within 5s", test.name)
			sess.Close()
			continue
		}

		var sessErr error
		if closed {
			sess.shutdownLock.Lock()
			sessErr = sess.shutdownErr
			sess.shutdownLock.Unlock()
		}
		switch {
		case !closed && test.wantErr:
			t.Errorf("TestRecvLoop(%s): session stayed open, want it to end with an error", test.name)
		case closed && !test.wantErr:
			t.Errorf("TestRecvLoop(%s): session ended with err == %v, want it open", test.name, sessErr)
		case closed && sessErr == nil:
			t.Errorf("TestRecvLoop(%s): session ended with err == nil, want err != nil", test.name)
		}
		sess.Close()
	}
}

// waitPongOrClose waits up to 5 seconds for the session to write the pong for ping id, or to close. It reports whether
// the session closed, and false for ok when neither happened.
func waitPongOrClose(sess *Session, conn *fakeConn, id uint32) (closed bool, ok bool) {
	timer := time.NewTimer(5 * time.Second)
	defer timer.Stop()
	for {
		select {
		case hdr := <-conn.writes:
			if hdr.MsgType() == typePing && hdr.Flags()&flagACK == flagACK && hdr.Length() == id {
				return false, true
			}
		case <-sess.CloseChan():
			return true, true
		case <-timer.C:
			return false, false
		}
	}
}

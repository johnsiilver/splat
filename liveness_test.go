package yamux

import (
	"io"
	"log/slog"
	"net"
	"testing"
	"time"

	"github.com/gostdlib/base/context"

	"github.com/johnsiilver/splat/errors"
)

// pingPeer is the far end of a client session's net.Pipe, driven by hand: a reader reports every ping the session
// sends and discards everything else, and the test writes the bytes the session reads. The session's pong windows are
// the test's: each window the session arms is reported on armed and ends when the test sends on wins, so no row
// depends on a clock.
type pingPeer struct {
	conn   net.Conn
	sess   *Session
	pings  chan uint32
	armed  chan struct{}
	wins   chan time.Time
	joined chan struct{}
}

func newPingPeer(t *testing.T) *pingPeer {
	t.Helper()
	return newKeepalivePeer(t, 0)
}

// newKeepalivePeer is newPingPeer with the session's keepalive on, every interval, when interval > 0.
func newKeepalivePeer(t *testing.T, interval time.Duration) *pingPeer {
	t.Helper()
	return newKeepalivePeerCtx(t, t.Context(), interval)
}

// newKeepalivePeerCtx is newKeepalivePeer with the session made with ctx (its logger and other values).
func newKeepalivePeerCtx(t *testing.T, ctx context.Context, interval time.Duration) *pingPeer {
	t.Helper()

	c1, c2 := net.Pipe()
	p := &pingPeer{conn: c2, pings: make(chan uint32, 16), armed: make(chan struct{}, 16), wins: make(chan time.Time), joined: make(chan struct{}, 16)}
	cfg := quietConfig()
	cfg.EnableKeepAlive = interval > 0
	cfg.KeepAliveInterval = interval
	cfg.MeasureRTTInterval = time.Hour
	cfg.pongWindow = func() <-chan time.Time {
		p.armed <- struct{}{}
		return p.wins
	}
	cfg.pingJoined = func() { p.joined <- struct{}{} }
	sess, err := Client(ctx, c1, cfg, nil)
	if err != nil {
		t.Fatalf("%s: newKeepalivePeer: Client: %s", t.Name(), err)
	}
	p.sess = sess
	t.Cleanup(func() {
		sess.Close()
		c2.Close()
	})
	tctx := t.Context()
	context.Pool(tctx).Submit(tctx, func() {
		var hdr header
		for {
			if _, err := io.ReadFull(c2, hdr[:]); err != nil {
				return
			}
			switch {
			case hdr.MsgType() == typePing && hdr.Flags()&flagSYN != 0:
				p.pings <- hdr.Length()
			case hdr.MsgType() == typeData && hdr.Length() > 0:
				if _, err := io.CopyN(io.Discard, c2, int64(hdr.Length())); err != nil {
					return
				}
			}
		}
	})
	return p
}

// write writes b to the session and waits until its receive loop has read all of it.
func (p *pingPeer) write(t *testing.T, b []byte) {
	t.Helper()

	want := p.sess.ReadProgress() + uint64(len(b))
	if _, err := p.conn.Write(b); err != nil {
		t.Fatalf("%s: pingPeer.write: %s", t.Name(), err)
	}
	waitFor(t, "pingPeer.write: bytes read", func() bool { return p.sess.ReadProgress() >= want })
}

// pong answers ping id.
func (p *pingPeer) pong(t *testing.T, id uint32) {
	hdr := encode(typePing, flagACK, 0, id)
	p.write(t, hdr[:])
}

// pingResult is what a ping call returned.
type pingResult struct {
	extended bool
	err      error
}

// pingScript is how the peer answers one ping: bytes arrive in window i when progress[i-1] is true (a DATA frame for
// a stream the session does not know, or with oneFrame the next third of one DATA body whose header arrived before the
// ping), and the pong comes in window pongAt (0: never).
type pingScript struct {
	progress []bool
	pongAt   int
	oneFrame bool
}

// drive answers ping id by script until every one of done's results arrived, and returns them and how many windows
// the session armed.
func (p *pingPeer) drive(t *testing.T, id uint32, script pingScript, done chan pingResult, calls int) ([]pingResult, int) {
	t.Helper()

	slice := make([]byte, 1000)
	var results []pingResult
	windows := 0
	limit := time.After(30 * time.Second)
	for len(results) < calls {
		select {
		case r := <-done:
			results = append(results, r)
			continue
		case <-p.armed:
		case <-limit:
			t.Fatalf("%s: pingPeer.drive: the ping did not end within 30s", t.Name())
		}
		windows++
		if windows-1 < len(script.progress) && script.progress[windows-1] {
			switch {
			case script.oneFrame:
				p.write(t, slice)
			default:
				hdr := encode(typeData, 0, 99, uint32(len(slice)))
				p.write(t, append(hdr[:], slice...))
			}
		}
		if windows == script.pongAt {
			p.pong(t, id)
			continue
		}
		select {
		case p.wins <- time.Time{}:
		case <-limit:
			t.Fatalf("%s: pingPeer.drive: the session did not wait for window %d", t.Name(), windows)
		}
	}
	return results, windows
}

// start answers the session's first RTT measurement at once, so the rows' pings are the only ones in flight.
func (p *pingPeer) start(t *testing.T) {
	t.Helper()

	id := <-p.pings
	<-p.armed
	p.pong(t, id)
	waitFor(t, "pingPeer.start: first ping done", func() bool {
		p.sess.pingLock.Lock()
		defer p.sess.pingLock.Unlock()
		return p.sess.activePing == nil
	})
}

// TestPing pins the pong wait (maxPongWindows): a window in which the session read no byte ends the wait, bytes
// arriving in every window extend it up to maxPongWindows windows, and a pong that needed more than one window is
// reported extended. Bytes are real: they pass through the session's connection and its receive loop's count.
func TestPing(t *testing.T) {
	t.Parallel()

	all := func(n int) []bool {
		b := make([]bool, n)
		for i := range b {
			b[i] = true
		}
		return b
	}
	tests := []struct {
		name   string
		script pingScript
		// joiners is how many more Ping calls join the ping while it waits (a keepalive joining a user Ping).
		joiners      int
		wantWindows  int
		wantExtended bool
		wantErr      bool
	}{
		{name: "Success: a pong in the first window is not extended", script: pingScript{pongAt: 1}, wantWindows: 1},
		{name: "Success: a slow flood (bytes every window) keeps the ping alive until its pong in window 5", script: pingScript{progress: all(4), pongAt: 5}, wantWindows: 5, wantExtended: true},
		{name: "Success: one DATA body arriving in three window-sized slices keeps the ping alive", script: pingScript{progress: all(3), pongAt: 4, oneFrame: true}, wantWindows: 4, wantExtended: true},
		{name: "Success: a Ping that joins an extended ping shares its verdict", script: pingScript{progress: all(2), pongAt: 3}, joiners: 1, wantWindows: 3, wantExtended: true},
		{name: "Error: a peer that sends nothing is dead after one window", script: pingScript{}, wantWindows: 1, wantErr: true},
		{name: "Error: a peer that floods and then stops is dead at the first window without a byte", script: pingScript{progress: all(3)}, wantWindows: 4, wantErr: true},
		{name: "Error: a peer that keeps sending but never pongs is dead at window maxPongWindows", script: pingScript{progress: all(maxPongWindows + 2)}, wantWindows: maxPongWindows, wantErr: true},
	}
	for _, test := range tests {
		p := newPingPeer(t)
		p.start(t)
		if test.script.oneFrame {
			// The body's header arrives before the ping, so only body bytes arrive during the windows.
			hdr := encode(typeData, 0, 99, 3*1000)
			p.write(t, hdr[:])
		}
		ctx := t.Context()
		done := make(chan pingResult, 1+test.joiners)
		context.Pool(ctx).Submit(ctx, func() {
			_, extended, err := p.sess.ping()
			done <- pingResult{extended: extended, err: err}
		})
		id := <-p.pings
		for range test.joiners {
			context.Pool(ctx).Submit(ctx, func() {
				_, extended, err := p.sess.ping()
				done <- pingResult{extended: extended, err: err}
			})
			// The joiner is waiting on the ping in flight before any window ends.
			select {
			case <-p.joined:
			case <-time.After(30 * time.Second):
				t.Fatalf("TestPing(%s): the second Ping did not join within 30s", test.name)
			}
		}
		results, windows := p.drive(t, id, test.script, done, 1+test.joiners)
		if windows != test.wantWindows {
			t.Errorf("TestPing(%s): the ping waited %d windows, want %d", test.name, windows, test.wantWindows)
		}
		for i, r := range results {
			switch {
			case r.err == nil && test.wantErr:
				t.Errorf("TestPing(%s): call %d: got err == nil, want err != nil", test.name, i)
			case r.err != nil && !test.wantErr:
				t.Errorf("TestPing(%s): call %d: got err == %s, want err == nil", test.name, i, r.err)
			case r.err == nil && r.extended != test.wantExtended:
				t.Errorf("TestPing(%s): call %d: extended %v, want %v", test.name, i, r.extended, test.wantExtended)
			}
		}
	}
}

// TestMeasureRTT: a pong that needed more than one window measured the queue ahead of it, not the round trip, so it is
// not folded into the session's RTT; a pong in the first window is.
func TestMeasureRTT(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name    string
		script  pingScript
		wantRTT bool
	}{
		{name: "Success: a pong in the first window sets the RTT", script: pingScript{pongAt: 1}, wantRTT: true},
		{name: "Success: an extended pong leaves the RTT unset", script: pingScript{progress: []bool{true}, pongAt: 2}},
	}
	for _, test := range tests {
		// The session's first RTT measurement is the ping under test.
		p := newPingPeer(t)
		ctx := t.Context()
		done := make(chan pingResult, 1)
		id := <-p.pings
		context.Pool(ctx).Submit(ctx, func() {
			for {
				p.sess.pingLock.Lock()
				active := p.sess.activePing != nil
				p.sess.pingLock.Unlock()
				if !active {
					break
				}
				time.Sleep(time.Millisecond)
			}
			done <- pingResult{}
		})
		_, windows := p.drive(t, id, test.script, done, 1)
		// measureRTT stores the sample after the ping finished.
		if test.wantRTT {
			waitFor(t, "TestMeasureRTT: RTT set", func() bool { return p.sess.RTT() != 0 })
		}
		if got := p.sess.RTT() != 0; got != test.wantRTT || windows != test.script.pongAt {
			t.Errorf("TestMeasureRTT(%s): RTT set %v after %d windows, want %v after %d", test.name, got, windows, test.wantRTT, test.script.pongAt)
		}
	}
}

// cancelMM is a memory manager factory that cancels the OpenStream's context while the stream is being set up, so the
// SYN's send finds the context ended.
func cancelMM(cancel func()) func() (MemoryManager, error) {
	return func() (MemoryManager, error) {
		cancel()
		return nullMemoryManager, nil
	}
}

// TestOpenStreamCancel: an OpenStream whose SYN cannot be queued (its context ended first) leaves no stream behind: it
// is not in the session's maps, its SYN credit is back, and later opens still work.
func TestOpenStreamCancel(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name    string
		cancel  bool
		wantErr bool
	}{
		{name: "Success: an open with a live context registers its stream"},
		{name: "Error: an open whose context ends before its SYN is queued registers nothing", cancel: true, wantErr: true},
	}
	for _, test := range tests {
		ctx, cancel := context.WithCancel(t.Context())
		mm := func() (MemoryManager, error) { return nullMemoryManager, nil }
		if test.cancel {
			mm = cancelMM(cancel)
		}
		c1, c2 := net.Pipe()
		cfg := quietConfig()
		cfg.AcceptBacklog = 1
		client, err := Client(t.Context(), c1, cfg, mm)
		if err != nil {
			t.Fatalf("TestOpenStreamCancel(%s): Client: %s", test.name, err)
		}
		server, err := Server(t.Context(), c2, quietConfig(), nil)
		if err != nil {
			t.Fatalf("TestOpenStreamCancel(%s): Server: %s", test.name, err)
		}
		_, err = client.OpenStream(ctx)
		cancel()
		switch {
		case err == nil && test.wantErr:
			t.Errorf("TestOpenStreamCancel(%s): got err == nil, want err != nil", test.name)
		case err != nil && !test.wantErr:
			t.Errorf("TestOpenStreamCancel(%s): got err == %s, want err == nil", test.name, err)
		}
		wantStreams := 1
		if test.wantErr {
			wantStreams = 0
		}
		client.streamLock.Lock()
		streams, inflight, credits := len(client.streams), len(client.inflight), len(client.synCh)
		client.streamLock.Unlock()
		if streams != wantStreams || inflight != wantStreams || credits != wantStreams {
			t.Errorf("TestOpenStreamCancel(%s): %d streams, %d in flight, %d SYN credits held, want %d each", test.name, streams, inflight, credits, wantStreams)
		}
		client.Close()
		server.Close()
	}
}

// TestKeepalive checks that an idle session is pinged by its keepalive and stays open once the pong comes.
func TestKeepalive(t *testing.T) {
	t.Parallel()

	const interval = 50 * time.Millisecond
	p := newKeepalivePeer(t, interval)
	p.start(t)

	var id uint32
	select {
	case id = <-p.pings:
	case <-time.After(10 * time.Second):
		t.Fatalf("TestKeepalive: no keepalive ping within 10s of an idle interval of %s", interval)
	}
	<-p.armed
	p.pong(t, id)
	waitFor(t, "keepalive ping done", func() bool {
		p.sess.keepaliveLock.Lock()
		defer p.sess.keepaliveLock.Unlock()
		return !p.sess.keepaliveActive
	})
	if p.sess.IsClosed() {
		t.Errorf("TestKeepalive: session closed after the pong, want it open")
	}
}

// TestKeepaliveActive checks that a session that keeps receiving frames is never pinged by its keepalive: the receive
// loop's byte count moves at every tick, and a ping needs a whole interval of quiet ticks.
func TestKeepaliveActive(t *testing.T) {
	// Not parallel: asserts on wall-clock gaps (a frame every interval/10 against a real keepalive timer).

	const interval = 200 * time.Millisecond
	p := newKeepalivePeer(t, interval)
	p.start(t)

	hdr := encode(typeData, 0, 99, 16)
	frame := append(hdr[:], make([]byte, 16)...)
	for end := time.Now().Add(6 * interval); time.Now().Before(end); {
		p.write(t, frame)
		time.Sleep(interval / 10)
	}
	select {
	case id := <-p.pings:
		t.Errorf("TestKeepaliveActive: got ping %d while frames kept arriving, want none", id)
	default:
	}
}

// keepaliveFailed starts the line keepalive logs, at Error level, when its ping fails on an open session.
const keepaliveFailed = "yamux: keepalive failed"

// TestKeepaliveClose: a session closed while its keepalive ping waits for a pong (a peer that never pongs) ends
// quietly: the keepalive logs nothing at Error level and leaves the close's error alone. A ping whose pong window ends
// with no byte read is a real keepalive failure: it is logged and the session closes with ErrKeepAliveTimeout.
func TestKeepaliveClose(t *testing.T) {
	// Not parallel: it counts every Error line logged to keepaliveLogs, which -count reruns of it share; rows and runs
	// must not overlap.

	const interval = 50 * time.Millisecond
	tests := []struct {
		name string
		// timeout ends the ping's pong window with no byte read, instead of closing the session under the ping.
		timeout bool
		wantErr error
	}{
		{name: "Success: a Close during the keepalive ping logs nothing at Error level", wantErr: ErrSessionShutdown},
		{name: "Error: a keepalive ping with no pong logs and closes the session with ErrKeepAliveTimeout", timeout: true, wantErr: ErrKeepAliveTimeout},
	}
	for _, test := range tests {
		before := keepaliveLogs.countAt(slog.LevelError, "")
		p := newKeepalivePeerCtx(t, keepaliveCtx, interval)
		p.start(t)
		select {
		case <-p.pings:
		case <-time.After(10 * time.Second):
			t.Fatalf("TestKeepaliveClose(%s): no keepalive ping within 10s of an idle interval of %s", test.name, interval)
		}
		<-p.armed

		switch {
		case test.timeout:
			p.wins <- time.Time{}
		default:
			p.sess.Close()
		}
		if !within(5*time.Second, p.sess.IsClosed) {
			t.Errorf("TestKeepaliveClose(%s): the session did not close", test.name)
			continue
		}
		// keepaliveActive drops right after Ping returns; give the keepalive's remaining few statements time to log.
		waitFor(t, "the keepalive ping done", func() bool {
			p.sess.keepaliveLock.Lock()
			defer p.sess.keepaliveLock.Unlock()
			return !p.sess.keepaliveActive
		})
		time.Sleep(50 * time.Millisecond)

		wantLines := 0
		if test.timeout {
			wantLines = 1
		}
		if got := keepaliveLogs.countAt(slog.LevelError, "") - before; got != wantLines {
			t.Errorf("TestKeepaliveClose(%s): got %d Error lines, want %d", test.name, got, wantLines)
		}
		if test.timeout && keepaliveLogs.countAt(slog.LevelError, keepaliveFailed) == 0 {
			t.Errorf("TestKeepaliveClose(%s): no %q line at Error level", test.name, keepaliveFailed)
		}
		// The session's error names why it ended (const.go documents ErrKeepAliveTimeout as the keepalive's close
		// error); a keepalive that closed a session already closed by Close would not change it, but must not log.
		_, err := p.sess.OpenStream(t.Context())
		if !errors.Is(err, test.wantErr) {
			t.Errorf("TestKeepaliveClose(%s): OpenStream after the close: got err == %v, want it to wrap %v", test.name, err, test.wantErr)
		}
		if !classified(err) {
			t.Errorf("TestKeepaliveClose(%s): OpenStream after the close: got err == %v, want an errors.Error with a known Category and Type", test.name, err)
		}
	}
}

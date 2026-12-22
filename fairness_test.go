package yamux

import (
	"io"
	"net"
	"runtime"
	"sync/atomic"
	"testing"
	"time"

	gsync "github.com/gostdlib/base/concurrency/sync"
	"github.com/gostdlib/base/context"
)

// magicLen is the length of the header-only window update that TestCtrlUnderFlood sends and tokConn looks for.
const magicLen = 0x7777

// tokConn is a slow link with no clock: each Write or WriteBuffers call (one send-loop batch) waits for one token that
// the test hands out, then parses the yamux frames it carries. It credits DATA bytes to their stream, records the
// session DATA byte count at each message completion of a stream, and records the batch that carried each magic window
// update. Close ends every wait, so a failed test never strands the send loop.
type tokConn struct {
	net.Conn
	tokens chan struct{}
	done   chan struct{}
	stop   chan struct{}
	once   gsync.Once
	msg    int64

	mu      gsync.Mutex
	hdr     []byte
	left    int
	cur     uint32
	total   int64
	batches int64
	bytes   map[uint32]int64
	events  []fairEvent
	magic   []int64
}

// fairEvent is a stream completing a message: at is the session DATA bytes delivered at that point.
type fairEvent struct {
	stream uint32
	at     int64
}

func newTokConn(conn net.Conn, msg int64) *tokConn {
	return &tokConn{Conn: conn, tokens: make(chan struct{}), done: make(chan struct{}), stop: make(chan struct{}), msg: msg, bytes: map[uint32]int64{}}
}

// feed parses p, the next bytes on the wire. Called with c.mu held.
func (c *tokConn) feed(p []byte) {
	for len(p) > 0 {
		if c.left == 0 {
			k := min(headerSize-len(c.hdr), len(p))
			c.hdr = append(c.hdr, p[:k]...)
			p = p[k:]
			if len(c.hdr) < headerSize {
				return
			}
			h := header(c.hdr)
			c.hdr = c.hdr[:0]
			switch {
			case h.MsgType() == typeData:
				c.left = int(h.Length())
				c.cur = h.StreamID()
			case h.MsgType() == typeWindowUpdate && h.Length() == magicLen:
				c.magic = append(c.magic, c.batches)
			}
			continue
		}
		k := min(c.left, len(p))
		c.left -= k
		p = p[k:]
		before := c.bytes[c.cur]
		c.bytes[c.cur] = before + int64(k)
		c.total += int64(k)
		if (before+int64(k))/c.msg > before/c.msg {
			c.events = append(c.events, fairEvent{stream: c.cur, at: c.total})
		}
	}
}

// gate waits for a token; false means the conn closed.
func (c *tokConn) gate() bool {
	select {
	case <-c.tokens:
		return true
	case <-c.stop:
		return false
	}
}

// finish reports one batch written.
func (c *tokConn) finish() {
	select {
	case c.done <- struct{}{}:
	case <-c.stop:
	}
}

// Write implements net.Conn.
func (c *tokConn) Write(p []byte) (int, error) {
	if !c.gate() {
		return 0, net.ErrClosed
	}
	c.mu.Lock()
	c.feed(p)
	c.batches++
	c.mu.Unlock()
	n, err := c.Conn.Write(p)
	c.finish()
	return n, err
}

// WriteBuffers implements vectorWriter, so the session uses its vectored send loop.
func (c *tokConn) WriteBuffers(bufs *net.Buffers) (int64, error) {
	if !c.gate() {
		return 0, net.ErrClosed
	}
	c.mu.Lock()
	for _, b := range *bufs {
		c.feed(b)
	}
	c.batches++
	c.mu.Unlock()
	var n int64
	for _, b := range *bufs {
		m, err := c.Conn.Write(b)
		n += int64(m)
		if err != nil {
			c.finish()
			return n, err
		}
	}
	*bufs = nil
	c.finish()
	return n, nil
}

// Close implements net.Conn.
func (c *tokConn) Close() error {
	c.once.Do(func() { close(c.stop) })
	return c.Conn.Close()
}

// reset forgets everything recorded so far.
func (c *tokConn) reset() {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.total, c.batches = 0, 0
	c.bytes = map[uint32]int64{}
	c.events, c.magic = nil, nil
}

// floodRig is a client session over a tokConn with streams streams, each flooding 64 KiB WriteVec messages once
// started, and a server that discards what it reads.
type floodRig struct {
	tc      *tokConn
	client  *Session
	streams []*Stream
	stop    atomic.Bool
	limit   <-chan time.Time
}

// flood64 is the payload of every flood message.
const flood64 = 64 * 1024

// newFloodRig sets up the rig with free tokens, then takes the tokens back: from here the test hands out every batch.
// limit bounds every wait on the send loop, so a build whose senders never get the queue fails rather than hangs.
func newFloodRig(t *testing.T, name string, streams int, limit time.Duration) *floodRig {
	t.Helper()

	ctx := t.Context()
	c1, c2 := net.Pipe()
	r := &floodRig{tc: newTokConn(c1, int64(rpcHead+flood64+rpcPad(flood64))), limit: time.After(limit)}
	stopFree := make(chan struct{})
	freeDone := make(chan struct{})
	context.Pool(ctx).Submit(ctx, func() {
		defer close(freeDone)
		for {
			select {
			case r.tc.tokens <- struct{}{}:
				<-r.tc.done
			case <-stopFree:
				return
			}
		}
	})
	client, err := Client(t.Context(), r.tc, quietConfig(), nil)
	if err != nil {
		t.Fatalf("%s: Client: %s", name, err)
	}
	server, err := Server(t.Context(), c2, quietConfig(), nil)
	if err != nil {
		t.Fatalf("%s: Server: %s", name, err)
	}
	r.client = client
	t.Cleanup(func() {
		r.stop.Store(true)
		r.tc.Close()
		client.Close()
		server.Close()
		c2.Close()
	})
	for range streams {
		s, err := client.OpenStream(ctx)
		if err != nil {
			t.Fatalf("%s: OpenStream: %s", name, err)
		}
		p, err := server.AcceptStream()
		if err != nil {
			t.Fatalf("%s: AcceptStream: %s", name, err)
		}
		context.Pool(ctx).Submit(ctx, func() { _, _ = io.Copy(io.Discard, p) })
		r.streams = append(r.streams, s)
	}
	waitFor(t, name+": rtt", func() bool { return client.RTT() != 0 && server.RTT() != 0 })
	close(stopFree)
	<-freeDone
	r.tc.reset()
	return r
}

// start starts the floods.
func (r *floodRig) start(ctx context.Context) {
	for i, s := range r.streams {
		context.Pool(ctx).Submit(ctx, func() {
			for !r.stop.Load() {
				v, _ := ownedVec(ctx, rpcHead, flood64, byte(i))
				if err := s.WriteVec(v); err != nil {
					return
				}
			}
		})
	}
}

// quiet waits until the data queue is full again and every writer the last take woke has run and parked again: each
// stream has a writer parked in the data wait list, or is short of window. Full means a flood frame would park
// (dataParks): with 64 KiB frames the lane fills by its byte budget, at about 8 frames, never by its item cap. A full
// lane alone proves nothing: take hands freed room to parked writers under the queue's lock, so the lane is full again
// before any woken writer runs. It
// fails the test, naming a stream that is neither parked nor short of window, once the rig's limit passed (limit
// delivers once, so returning instead would leave step waiting on it forever).
func (r *floodRig) quiet(t *testing.T, name string) {
	t.Helper()

	for {
		if r.client.queue.dataParks(headerSize + flood64) {
			sid, ok := r.parked()
			if ok {
				return
			}
			select {
			case <-r.limit:
				t.Fatalf("%s: stream %d neither parked in the data wait list nor short of window within the test's limit", name, sid)
			default:
			}
		}
		select {
		case <-r.limit:
			t.Fatalf("%s: the data queue did not fill again within the test's limit", name)
		default:
		}
		runtime.Gosched()
	}
}

// parked reports whether every stream of the rig has a writer parked in the data wait list or is short of window, and
// if not, the first stream that has neither.
//
// Short of window is a proxy (nothing flags a writer waiting in waitWindow): sendWindow <= frontReserve+rpcHead is
// below what every flood write waits for, reserveFor(rpcHead) for a WriteVec head frame and reserveFor(1) for a cut
// chunk or a Write. It is required, not optional: take dequeues a batch before the send loop's write waits for its
// token, so a stream whose whole window is in the batch in flight has nothing queued and no waiter until the next
// step. A writer between claimWindow and its enqueue can read as short of window for one step.
func (r *floodRig) parked() (uint32, bool) {
	q := r.client.queue
	q.mu.Lock()
	defer q.mu.Unlock()

	waiting := make(map[*flow]bool, len(q.dataWait))
	for _, w := range q.dataWait {
		waiting[w.it.flow] = true
	}
	for _, s := range r.streams {
		if waiting[&s.flow] || atomic.LoadUint32(&s.sendWindow) <= frontReserve+rpcHead {
			continue
		}
		return s.id, false
	}
	return 0, true
}

// step lets the send loop write one batch. It fails the test once the rig's limit passed.
func (r *floodRig) step(t *testing.T, name string) {
	t.Helper()

	select {
	case r.tc.tokens <- struct{}{}:
	case <-r.limit:
		t.Fatalf("%s: the send loop did not take a batch within the test's limit", name)
	}
	select {
	case <-r.tc.done:
	case <-r.limit:
		t.Fatalf("%s: the send loop did not finish a batch within the test's limit", name)
	}
}

// TestSendFairness floods 24 streams of one session with 64 KiB WriteVec messages over a link that moves one send-loop
// batch per token, handed out only once the send queue is full again, so the link is always the bottleneck (as behind
// a 100 KB/s proxy). No stream may wait more than 4 fair shares (24 messages each) between two of its messages.
func TestSendFairness(t *testing.T) {
	// Not parallel: it sets GOMAXPROCS (global), and it measures who wins the queue, which other tests' load skews.
	defer runtime.GOMAXPROCS(runtime.GOMAXPROCS(1))

	const (
		streams = 24
		steps   = 600
		bound   = 4.0
	)
	r := newFloodRig(t, "TestSendFairness", streams, 60*time.Second)
	r.start(t.Context())
	for range steps {
		r.quiet(t, "TestSendFairness")
		r.step(t, "TestSendFairness")
	}
	r.stop.Store(true)

	r.tc.mu.Lock()
	events := append([]fairEvent(nil), r.tc.events...)
	total := r.tc.total
	r.tc.mu.Unlock()
	last := map[uint32]int64{}
	gap := map[uint32]int64{}
	count := map[uint32]int{}
	for _, e := range events {
		gap[e.stream] = max(gap[e.stream], e.at-last[e.stream])
		last[e.stream] = e.at
		count[e.stream]++
	}
	fair := float64(int64(streams) * r.tc.msg)
	worst := 0.0
	for _, s := range r.streams {
		// The open gap at the end counts too: a stream that never delivered has the whole run as its gap.
		g := float64(max(gap[s.id], total-last[s.id])) / fair
		worst = max(worst, g)
		if g > bound {
			t.Errorf("TestSendFairness: stream %d: largest gap between messages %.2f fair shares (%d messages in %.1f shares), want <= %.0f", s.id, g, count[s.id], float64(total)/fair, bound)
		}
	}
	t.Logf("TestSendFairness: GOMAXPROCS=1, %d streams, %.1f fair shares delivered, largest gap %.2f fair shares", streams, float64(total)/fair, worst)
}

// TestCtrlUnderFlood sends a header-only window update through sendMsg, as a Read or the receive loop does, while 24
// streams flood the session and its data queue is full. The frame must reach the wire within two batches of the send:
// the batch already taken, then the next. That is the control lane: behind the data queue it waits about four batches
// (64 queued items, 16 per batch), and longer behind parked writers.
func TestCtrlUnderFlood(t *testing.T) {
	// Not parallel: it sets GOMAXPROCS (global), as TestSendFairness does, so the floods keep the queue full.
	defer runtime.GOMAXPROCS(runtime.GOMAXPROCS(1))

	const (
		streams = 24
		samples = 10
		every   = 40
		bound   = 2
	)
	r := newFloodRig(t, "TestCtrlUnderFlood", streams, 60*time.Second)
	r.start(t.Context())
	var sent []int64
	for step := 0; step < every*(samples+2); step++ {
		r.quiet(t, "TestCtrlUnderFlood")
		if step >= every && step%every == 0 && len(sent) < samples {
			r.tc.mu.Lock()
			sent = append(sent, r.tc.batches)
			r.tc.mu.Unlock()
			returned := make(chan struct{})
			context.Pool(t.Context()).Submit(t.Context(), func() {
				defer close(returned)
				_ = r.client.sendMsg(encode(typeWindowUpdate, 0, 0, magicLen), nil, nil, true)
			})
			// Let the send queue it (or park it): no batch moves meanwhile, so nothing here decides the delay.
		spin:
			for i := 0; i < 1000; i++ {
				select {
				case <-returned:
					break spin
				default:
					runtime.Gosched()
				}
			}
		}
		r.step(t, "TestCtrlUnderFlood")
	}
	r.stop.Store(true)

	r.tc.mu.Lock()
	magic := append([]int64(nil), r.tc.magic...)
	r.tc.mu.Unlock()
	t.Logf("TestCtrlUnderFlood: batch of each send %v, batch that carried it %v", sent, magic)
	for i, s := range sent {
		if i >= len(magic) {
			t.Errorf("TestCtrlUnderFlood: sample %d: the window update never reached the wire", i)
			continue
		}
		// magic[i] counts the batches before the one that carried it, so the batch already in flight is delay 0.
		if d := magic[i] - s; d >= bound {
			t.Errorf("TestCtrlUnderFlood: sample %d: the window update reached the wire %d batches after the send, want < %d", i, d, bound)
		}
	}
}

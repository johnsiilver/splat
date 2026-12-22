package yamux

import (
	"fmt"
	"io"
	"math"
	"net"
	"slices"
	"strconv"
	"sync/atomic"
	"testing"
	"time"

	gsync "github.com/gostdlib/base/concurrency/sync"
	"github.com/gostdlib/base/context"
	"github.com/gostdlib/base/values/sizes"
)

// mbit is one decimal megabit per second in bytes per second. Link rates are decimal (a 10 Mbps link moves
// 10,000,000 bits a second), so the binary sizes.Mbps would be 4.9% off.
const mbit = 1_000_000 / 8

// floodFrame is the payload of one flood Write: with the header it is one full default-size frame (64 KiB on the wire).
const floodFrame = 64*sizes.KiB - headerSize

// TestUpdate drives the rate estimator's update with batch writes of known bytes and busy time: windows close only on
// enough busy time, samples are clamped to what the budget can express and smoothed, and degenerate inputs neither
// divide by zero nor produce NaN.
func TestUpdate(t *testing.T) {
	t.Parallel()

	type step struct {
		bytes  int
		busy   time.Duration
		budget int
		ok     bool
	}
	const floor, ceil = 4 * sizes.KiB, sendQueueBytes
	// 32 KiB in one 25 ms window is 1,310,720 B/s: a 131,072-byte budget at the 100 ms target.
	const slowBytes, slowBudget = 32 * sizes.KiB, 128 * sizes.KiB
	tests := []struct {
		name        string
		floor, ceil int
		steps       []step
		// want is budget() after the last step.
		want int
	}{
		{
			name:  "Success: no sample comes before the window holds sendRateWindow of busy time, and the budget stays at the ceiling",
			floor: floor, ceil: ceil,
			steps: []step{{bytes: sizes.MiB, busy: 10 * time.Millisecond}, {bytes: sizes.MiB, busy: sendRateWindow - 10*time.Millisecond - time.Nanosecond}},
			want:  ceil,
		},
		{
			name:  "Success: a window of fast writes maps to the maximum budget",
			floor: floor, ceil: ceil,
			steps: []step{{bytes: 64 * sizes.MiB, busy: sendRateWindow, budget: ceil, ok: true}},
			want:  ceil,
		},
		{
			name:  "Success: a window at a known slow rate yields rate x sendQueueDelay",
			floor: floor, ceil: ceil,
			steps: []step{{bytes: slowBytes, busy: sendRateWindow, budget: slowBudget, ok: true}},
			want:  slowBudget,
		},
		{
			name:  "Success: a window spans several batches and closes on the batch that reaches the busy time",
			floor: floor, ceil: ceil,
			steps: []step{{bytes: slowBytes / 2, busy: sendRateWindow / 2}, {bytes: slowBytes / 2, busy: sendRateWindow / 2, budget: slowBudget, ok: true}},
			want:  slowBudget,
		},
		{
			name:  "Success: a window slower than the floor's rate clamps to the floor",
			floor: 64 * sizes.KiB, ceil: ceil,
			steps: []step{{bytes: headerSize, busy: 50 * time.Millisecond, budget: 64 * sizes.KiB, ok: true}},
			want:  64 * sizes.KiB,
		},
		{
			name:  "Success: a floor above the ceiling is lowered to the ceiling",
			floor: sizes.MiB, ceil: ceil,
			steps: []step{{bytes: headerSize, busy: sendRateWindow, budget: ceil, ok: true}},
			want:  ceil,
		},
		{
			name:  "Success: the second window moves the smoothed rate by sendRateWeight toward its sample",
			floor: floor, ceil: ceil,
			// 1,310,720 B/s, then 655,360 B/s: the rate goes half way, to 983,040 B/s, a 98,304-byte budget.
			steps: []step{{bytes: slowBytes, busy: sendRateWindow, budget: slowBudget, ok: true}, {bytes: slowBytes / 2, busy: sendRateWindow, budget: 96 * sizes.KiB, ok: true}},
			want:  96 * sizes.KiB,
		},
		{
			name:  "Success: samples are clamped before smoothing, so a fast window after a slow one moves the budget half way to the ceiling, not to it",
			floor: floor, ceil: ceil,
			steps: []step{
				{bytes: headerSize, busy: sendRateWindow, budget: floor, ok: true},
				{bytes: sizes.GiB, busy: sendRateWindow, budget: (floor + ceil) / 2, ok: true},
				{bytes: sizes.GiB, busy: sendRateWindow, budget: ((floor+ceil)/2 + ceil) / 2, ok: true},
			},
			want: ((floor+ceil)/2 + ceil) / 2,
		},
		{
			name:  "Success: a new window starts empty after one closes",
			floor: floor, ceil: ceil,
			steps: []step{{bytes: slowBytes, busy: sendRateWindow, budget: slowBudget, ok: true}, {bytes: sizes.GiB, busy: sendRateWindow - time.Nanosecond}},
			want:  slowBudget,
		},
		{
			name:  "Success: zero bytes and zero or negative durations neither divide by zero nor produce NaN, and a window of zero bytes clamps to the floor",
			floor: floor, ceil: ceil,
			steps: []step{{}, {busy: -5 * time.Millisecond}, {bytes: -100, busy: -time.Second}, {busy: sendRateWindow, budget: floor, ok: true}},
			want:  floor,
		},
	}
	for _, test := range tests {
		r := newSendRate(test.floor, test.ceil)
		for i, s := range test.steps {
			budget, ok := r.update(s.bytes, s.busy)
			if budget != s.budget || ok != s.ok {
				t.Errorf("TestUpdate(%s): step %d: got (%d, %t), want (%d, %t)", test.name, i, budget, ok, s.budget, s.ok)
			}
		}
		if math.IsNaN(r.rate) || math.IsInf(r.rate, 0) || r.busy < 0 || r.bytes < 0 {
			t.Errorf("TestUpdate(%s): estimator state rate=%v bytes=%d busy=%v, want a finite rate and no negative totals", test.name, r.rate, r.bytes, r.busy)
		}
		if got := r.budget(); got != test.want {
			t.Errorf("TestUpdate(%s): budget() = %d, want %d", test.name, got, test.want)
		}
	}
}

// rateConn is a link that moves bytes at a set rate with no hidden buffer: a Write sleeps until each chunk's slot at
// the rate has passed, then hands the chunk to the connection beneath (an end of net.Pipe, which returns only once the
// peer read every byte). A rate of 0 is unlimited, and the rate may change at any time. It has no WriteBuffers, so a
// session over it takes the staging path; rateVecConn adds one.
type rateConn struct {
	net.Conn
	bps atomic.Int64

	mu gsync.Mutex
	// next is when the bytes paced so far have left the link.
	next time.Time
}

// rateVecConn is a rateConn with a WriteBuffers method, so a session over it takes the vectored path.
type rateVecConn struct {
	*rateConn
}

// WriteBuffers writes bufs through the rateConn's pacing, consuming bufs as net.Buffers.WriteTo does.
func (c rateVecConn) WriteBuffers(bufs *net.Buffers) (int64, error) {
	return bufs.WriteTo(c.rateConn)
}

// rateSlack is how far behind the clock the pacing may fall and still catch up (a sleep that overshoots): further
// behind, the link was idle, and idle time is not credit.
const rateSlack = 2 * time.Millisecond

func (c *rateConn) Write(p []byte) (int, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	n := 0
	for n < len(p) {
		k := len(p) - n
		if bps := c.bps.Load(); bps > 0 {
			// 5 ms slots, at least 512 bytes and at most 64 KiB: smooth pacing without a sleep per byte.
			k = min(k, min(64*sizes.KiB, max(512, int(bps/200))))
			c.pace(k, bps)
		}
		m, err := c.Conn.Write(p[n : n+k])
		n += m
		if err != nil {
			return n, err
		}
	}
	return n, nil
}

// pace sleeps until k more bytes have left the link at bps bytes per second. Called with c.mu held.
func (c *rateConn) pace(k int, bps int64) {
	now := time.Now()
	if c.next.Before(now.Add(-rateSlack)) {
		c.next = now
	}
	c.next = c.next.Add(time.Duration(int64(k) * int64(time.Second) / bps))
	if d := c.next.Sub(now); d > 0 {
		time.Sleep(d)
	}
}

// rateRig is a client session over a rateConn (net.Pipe beneath) flooding streams with full 64 KiB frames, a server
// that discards and counts what it reads, and one idle stream whose peer reads whole messages and reports when each
// one arrived.
type rateRig struct {
	conn    *rateConn
	client  *Session
	server  *Session
	streams []*Stream
	idle    *Stream
	// got delivers the time the idle stream's peer read the last byte of a message of msg bytes.
	got  chan time.Time
	msg  int
	read atomic.Int64
	stop atomic.Bool
}

// countWriter counts the bytes written to it into n.
type countWriter struct {
	n *atomic.Int64
}

func (w countWriter) Write(p []byte) (int, error) {
	w.n.Add(int64(len(p)))
	return len(p), nil
}

// newRateRig builds a rateRig at bps bytes per second (0: unlimited) with streams flooding streams, on the vectored
// path when vec, and idle messages of msg bytes. Everything closes in tb.Cleanup.
func newRateRig(tb testing.TB, bps int64, vec bool, streams, msg int) *rateRig {
	tb.Helper()

	ctx := tb.Context()
	c1, c2 := net.Pipe()
	r := &rateRig{conn: &rateConn{Conn: c1}, got: make(chan time.Time, 1), msg: msg}
	r.conn.bps.Store(bps)
	var conn net.Conn = r.conn
	if vec {
		conn = rateVecConn{r.conn}
	}
	var err error
	if r.client, err = Client(sessionCtx(tb), conn, quietConfig(), nil); err != nil {
		tb.Fatalf("%s: newRateRig: Client: %s", tb.Name(), err)
	}
	if r.server, err = Server(sessionCtx(tb), c2, quietConfig(), nil); err != nil {
		tb.Fatalf("%s: newRateRig: Server: %s", tb.Name(), err)
	}
	// The server, the receiving side, closes first: closing the flooding client first cuts a frame in flight, and the
	// server's receive loop then rightly reports a truncated frame (an unexpected EOF mid-frame).
	tb.Cleanup(func() {
		r.stop.Store(true)
		r.server.Close()
		r.client.Close()
		c1.Close()
		c2.Close()
	})
	for i := 0; i <= streams; i++ {
		s, err := r.client.OpenStream(ctx)
		if err != nil {
			tb.Fatalf("%s: newRateRig: OpenStream: %s", tb.Name(), err)
		}
		p, err := r.server.AcceptStream()
		if err != nil {
			tb.Fatalf("%s: newRateRig: AcceptStream: %s", tb.Name(), err)
		}
		if i == streams {
			r.idle = s
			if !context.Pool(ctx).Default().Submit(ctx, func() { r.readIdle(p) }) {
				tb.Fatalf("%s: newRateRig: Submit refused the work", tb.Name())
			}
			continue
		}
		r.streams = append(r.streams, s)
		if !context.Pool(ctx).Default().Submit(ctx, func() { _, _ = io.Copy(countWriter{n: &r.read}, p) }) {
			tb.Fatalf("%s: newRateRig: Submit refused the work", tb.Name())
		}
	}
	return r
}

// readIdle reads whole messages from the idle stream's peer p and reports the time each one completed.
func (r *rateRig) readIdle(p *Stream) {
	buf := make([]byte, r.msg)
	for {
		if _, err := io.ReadFull(p, buf); err != nil {
			return
		}
		r.got <- time.Now()
	}
}

// flood starts every flood stream writing full frames until the rig stops.
func (r *rateRig) flood(tb testing.TB) {
	tb.Helper()

	ctx := tb.Context()
	for _, s := range r.streams {
		if !context.Pool(ctx).Default().Submit(ctx, func() {
			frame := make([]byte, floodFrame)
			for !r.stop.Load() {
				if _, err := s.Write(frame); err != nil {
					return
				}
			}
		}) {
			tb.Fatalf("%s: rateRig.flood: Submit refused the work", tb.Name())
		}
	}
}

// sample writes one message on the idle stream and returns the time from the Write call until its peer read the last
// byte.
func (r *rateRig) sample(tb testing.TB) time.Duration {
	tb.Helper()

	msg := make([]byte, r.msg)
	start := time.Now()
	if _, err := r.idle.Write(msg); err != nil {
		tb.Fatalf("%s: rateRig.sample: Write: %s", tb.Name(), err)
	}
	select {
	case at := <-r.got:
		return at.Sub(start)
	case <-time.After(2 * time.Minute):
		tb.Fatalf("%s: rateRig.sample: the message did not arrive within 2 minutes", tb.Name())
	}
	return 0
}

// awaitBudget polls the client's data lane budget every millisecond until cond holds or within passes, and returns the
// last budget read and whether cond held.
func (r *rateRig) awaitBudget(within time.Duration, cond func(budget int) bool) (int, bool) {
	deadline := time.Now().Add(within)
	for {
		b := r.client.queue.budget()
		if cond(b) {
			return b, true
		}
		if time.Now().After(deadline) {
			return b, false
		}
		time.Sleep(time.Millisecond)
	}
}

// TestSendBudget floods a session and watches the data lane's byte budget: on an unlimited connection it stays at its
// maximum; over a rate-limited one it converges to about rate x sendQueueDelay and holds there, rises back to the
// maximum when the limit is lifted mid-run and drops again when it is imposed, on both write paths. The bounds are wide:
// the link's real rate is what the estimator sees, and pacing sleeps overshoot under load, which only lowers it.
func TestSendBudget(t *testing.T) {
	// Not parallel: it asserts on a rate measured from wall-clock write times, which parallel load distorts.

	const bps = 2_000_000 // 16 Mbps: a 256 KiB batch is 0.13 s, the budget about 200 KB.
	want := int(bps * sendQueueDelay.Seconds())
	tests := []struct {
		name    string
		bps     int64
		vec     bool
		limited bool
	}{
		{name: "Success: on an unlimited connection the budget stays at its maximum under a flood", vec: true},
		{name: "Success: over a rate-limited writev connection the budget converges below its maximum, recovers when the limit is lifted and drops when it is imposed", bps: bps, vec: true, limited: true},
		{name: "Success: over a rate-limited connection without writev the budget converges below its maximum, recovers when the limit is lifted and drops when it is imposed", bps: bps, limited: true},
	}
	for _, test := range tests {
		r := newRateRig(t, test.bps, test.vec, 8, 32*sizes.KiB)
		r.flood(t)
		if !test.limited {
			time.Sleep(300 * time.Millisecond)
			if b := r.client.queue.budget(); b != sendQueueBytes {
				t.Errorf("TestSendBudget(%s): budget after 300 ms of flood = %d, want %d", test.name, b, sendQueueBytes)
			}
			r.stop.Store(true)
			continue
		}
		b, ok := r.awaitBudget(time.Second, func(b int) bool { return b <= want*3/2 })
		if !ok {
			t.Errorf("TestSendBudget(%s): budget = %d one second into the flood, want <= %d (rate x delay = %d)", test.name, b, want*3/2, want)
			r.stop.Store(true)
			continue
		}
		// Hold: over the next 300 ms the budget stays within a factor of two and above the floor.
		lo, hi := b, b
		for end := time.Now().Add(300 * time.Millisecond); time.Now().Before(end); time.Sleep(5 * time.Millisecond) {
			b = r.client.queue.budget()
			lo, hi = min(lo, b), max(hi, b)
		}
		if lo < int(quietConfig().MaxMessageSize) || hi > 2*lo {
			t.Errorf("TestSendBudget(%s): budget ranged %d..%d over 300 ms at a steady rate, want >= %d and within a factor of 2", test.name, lo, hi, quietConfig().MaxMessageSize)
		}
		r.conn.bps.Store(0)
		if b, ok := r.awaitBudget(time.Second, func(b int) bool { return b >= sendQueueBytes*9/10 }); !ok {
			t.Errorf("TestSendBudget(%s): budget = %d one second after the limit was lifted, want >= %d", test.name, b, sendQueueBytes*9/10)
		}
		r.conn.bps.Store(test.bps)
		if b, ok := r.awaitBudget(1500*time.Millisecond, func(b int) bool { return b <= sendQueueBytes/2 }); !ok {
			t.Errorf("TestSendBudget(%s): budget = %d 1.5 s after the limit was imposed again, want <= %d", test.name, b, sendQueueBytes/2)
		}
		r.stop.Store(true)
	}
}

// pinBudget sets pinSendBudget while a fixed-budget sub-benchmark builds its sessions and clears it in Cleanup.
// Benchmarks run one at a time, after every test, so nothing else reads the hook meanwhile.
func pinBudget(b *testing.B, fixed bool) {
	if !fixed {
		return
	}
	pinSendBudget.Store(true)
	b.Cleanup(func() { pinSendBudget.Store(false) })
}

// latencyRates are the link rates the latency and throughput benchmarks run at, in bytes per second (0: unlimited).
var latencyRates = []struct {
	name string
	bps  int64
}{
	{"1Mbps", 1 * mbit},
	{"10Mbps", 10 * mbit},
	{"100Mbps", 100 * mbit},
	{"unlimited", 0},
}

// BenchmarkIdleLatency: 8 streams flood full 64 KiB frames over a rate-limited link with no hidden buffer; once the
// lane is in steady state, an idle stream writes one 32 KiB message (too large for the sparse lane) and each iteration
// measures the time from its Write until the peer read its last byte. It runs at each rate with the adaptive budget
// and with the budget pinned at sendQueueBytes (as before it adapted), over writev and the staging path. It reports
// the median, min and max wait of the run in ms, and the data lane's budget at the end. Use -benchtime=Nx: one
// iteration is seconds at 1 Mbps.
func BenchmarkIdleLatency(b *testing.B) {
	for _, rate := range latencyRates {
		for _, fixed := range []bool{false, true} {
			for _, vec := range []bool{true, false} {
				name := fmt.Sprintf("rate=%s/budget=%s/conn=%s", rate.name, map[bool]string{false: "adaptive", true: "fixed"}[fixed], map[bool]string{true: "writev", false: "staged"}[vec])
				b.Run(name, func(b *testing.B) {
					pinBudget(b, fixed)
					r := newRateRig(b, rate.bps, vec, 8, 32*sizes.KiB)
					r.flood(b)
					time.Sleep(warmup(rate.bps))
					var waits []float64
					for b.Loop() {
						waits = append(waits, float64(r.sample(b))/float64(time.Millisecond))
						time.Sleep(20 * time.Millisecond)
					}
					slices.Sort(waits)
					b.ReportMetric(0, "ns/op")
					b.ReportMetric(waits[len(waits)/2], "ms-median")
					b.ReportMetric(waits[0], "ms-min")
					b.ReportMetric(waits[len(waits)-1], "ms-max")
					b.ReportMetric(float64(r.client.queue.budget())/sizes.KiB, "KiB-budget")
				})
			}
		}
	}
}

// warmup is how long a flood at bps runs before measuring: long enough for the first batches to be written, the
// budget to settle and the lane to drain from the initial budget to the settled one (1.5 x a full lane and batch at
// the rate, plus 300 ms).
func warmup(bps int64) time.Duration {
	d := 300 * time.Millisecond
	if bps > 0 {
		d += time.Duration(float64(sendQueueBytes+maxBatchBytes) * 1.5 / float64(bps) * float64(time.Second))
	}
	return d
}

// BenchmarkFloodThroughput: 8 streams flood full 64 KiB frames over a rate-limited in-memory link (10 Mbps), an
// unlimited one, and TCP loopback, with the adaptive budget and with it pinned at sendQueueBytes. Each iteration waits
// until the peer read another 8 frames' worth, so MB/s is the delivered rate in steady state: a smaller lane parks
// senders more often, and this checks that costs no throughput.
func BenchmarkFloodThroughput(b *testing.B) {
	conns := []struct {
		name string
		bps  int64
		tcp  bool
	}{
		{name: "rate10Mbps", bps: 10 * mbit},
		{name: "pipe"},
		{name: "loopback", tcp: true},
	}
	for _, c := range conns {
		for _, fixed := range []bool{false, true} {
			b.Run("conn="+c.name+"/budget="+map[bool]string{false: "adaptive", true: "fixed"}[fixed], func(b *testing.B) {
				pinBudget(b, fixed)
				read, client := floodSession(b, c.bps, c.tcp)
				const per = 8 * floodFrame
				b.SetBytes(per)
				for b.Loop() {
					target := read.Load() + per
					for read.Load() < target {
						time.Sleep(100 * time.Microsecond)
					}
				}
				b.ReportMetric(float64(client.queue.budget())/sizes.KiB, "KiB-budget")
			})
		}
	}
}

// floodSession starts 8 streams flooding full frames over a rate-limited pipe (bps, 0: unlimited) or TCP loopback
// (tcp), waits out the warmup, and returns the peer's read counter and the client session.
func floodSession(b *testing.B, bps int64, tcp bool) (*atomic.Int64, *Session) {
	if !tcp {
		r := newRateRig(b, bps, true, 8, 32*sizes.KiB)
		r.flood(b)
		time.Sleep(warmup(bps))
		return &r.read, r.client
	}
	ctx := b.Context()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		b.Fatalf("%s: floodSession: %s", b.Name(), err)
	}
	defer ln.Close()
	accepted := make(chan net.Conn, 1)
	if !context.Pool(ctx).Default().Submit(ctx, func() {
		c, _ := ln.Accept()
		accepted <- c
	}) {
		b.Fatalf("%s: floodSession: Submit refused the work", b.Name())
	}
	c1, err := net.Dial("tcp", ln.Addr().String())
	if err != nil {
		b.Fatalf("%s: floodSession: %s", b.Name(), err)
	}
	c2 := <-accepted
	client, err := Client(quietCtx, c1, quietConfig(), nil)
	if err != nil {
		b.Fatalf("%s: floodSession: %s", b.Name(), err)
	}
	server, err := Server(quietCtx, c2, quietConfig(), nil)
	if err != nil {
		b.Fatalf("%s: floodSession: %s", b.Name(), err)
	}
	var stop atomic.Bool
	read := &atomic.Int64{}
	// The receiving server closes first, as in newRateRig.
	b.Cleanup(func() {
		stop.Store(true)
		server.Close()
		client.Close()
	})
	for i := 0; i < 8; i++ {
		s, err := client.OpenStream(ctx)
		if err != nil {
			b.Fatalf("%s: floodSession: %s", b.Name(), err)
		}
		p, err := server.AcceptStream()
		if err != nil {
			b.Fatalf("%s: floodSession: %s", b.Name(), err)
		}
		if !context.Pool(ctx).Default().Submit(ctx, func() { _, _ = io.Copy(countWriter{n: read}, p) }) {
			b.Fatalf("%s: floodSession: Submit refused the work", b.Name())
		}
		if !context.Pool(ctx).Default().Submit(ctx, func() {
			frame := make([]byte, floodFrame)
			for !stop.Load() {
				if _, err := s.Write(frame); err != nil {
					return
				}
			}
		}) {
			b.Fatalf("%s: floodSession: Submit refused the work", b.Name())
		}
	}
	time.Sleep(warmup(0))
	return read, client
}

// TestBudgetSeries logs the data lane's budget every 50 ms over a 10 Mbps flood, then with the limit lifted, then with
// it imposed again: the convergence series. It asserts nothing the other tests do not; run it with -v to read it.
func TestBudgetSeries(t *testing.T) {
	// Not parallel: it reports budgets measured from wall-clock write times, which parallel load distorts.
	if testing.Short() {
		t.Skip("TestBudgetSeries: a 4.5 s log, skipped with -short")
	}
	r := newRateRig(t, 10*mbit, true, 8, 32*sizes.KiB)
	r.flood(t)
	var line []string
	phase := func(name string, d time.Duration) {
		line = line[:0]
		for end := time.Now().Add(d); time.Now().Before(end); time.Sleep(50 * time.Millisecond) {
			line = append(line, strconv.Itoa(r.client.queue.budget()/sizes.KiB))
		}
		t.Logf("TestBudgetSeries: %s (KiB every 50 ms): %v", name, line)
	}
	phase("10 Mbps from the start", 2*time.Second)
	r.conn.bps.Store(0)
	phase("limit lifted", 500*time.Millisecond)
	r.conn.bps.Store(10 * mbit)
	phase("10 Mbps imposed again", 2*time.Second)
	if b := r.client.queue.budget(); b >= sendQueueBytes {
		t.Errorf("TestBudgetSeries: budget at the end of a 10 Mbps flood = %d, want < %d", b, sendQueueBytes)
	}
	r.stop.Store(true)
}

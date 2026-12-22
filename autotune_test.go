package yamux

import (
	"io"
	"net"
	"sync/atomic"
	"testing"
	"time"

	"github.com/gostdlib/base/concurrency/sync"
	"github.com/gostdlib/base/context"
	"github.com/gostdlib/base/values/sizes"

	"github.com/johnsiilver/splat/errors"
)

// budgetMemory is a MemoryManager that records the high-water mark of the bytes reserved through it and, with limit
// set, bounds total reservations to limit bytes, mirroring memory.Limiter: stream-open reservations (priority 255) are
// always admitted, window-growth reservations are rejected once the budget is exhausted. The forked yamux reserves the
// initial window when a stream opens and an additional delta every time it grows the receive window, so the peak
// reservation tracks the largest receive window the stream reached.
type budgetMemory struct {
	// limit is the budget in bytes; 0 admits every reservation.
	limit int64
	used  atomic.Int64
	peak  atomic.Int64
}

var _ MemoryManager = (*budgetMemory)(nil)

func (m *budgetMemory) ReserveMemory(size int, prio uint8) error {
	n := m.used.Add(int64(size))
	if m.limit > 0 && prio != 255 && n > m.limit {
		m.used.Add(-int64(size))
		return errTestBudget
	}
	for {
		p := m.peak.Load()
		if n <= p || m.peak.CompareAndSwap(p, n) {
			return nil
		}
	}
}

func (m *budgetMemory) ReleaseMemory(size int) { m.used.Add(-int64(size)) }

func (m *budgetMemory) Done() {}

// errTestBudget is returned by budgetMemory when a growth reservation would exceed its budget.
var errTestBudget = errors.New("test memory budget exhausted")

// TestReceiveWindow verifies the bandwidth-delay-product auto-tuning that claw forked go-yamux for: on a high-latency
// connection the receiver grows its per-stream receive window past the initial 256 KiB as the application drains data
// (without growth a single stream would be capped at initialStreamWindow / RTT), and the MemoryManager caps that growth
// at its budget without stalling the stream.
func TestReceiveWindow(t *testing.T) {
	// Not parallel: window growth depends on draining a window within 4 measured RTTs of wall-clock time.

	tests := []struct {
		name string
		// limit is the MemoryManager's budget in bytes; 0 is uncapped.
		limit int64
		// wantPeak is the exact peak reservation; 0 only requires the window to grow past initialStreamWindow.
		wantPeak int64
	}{
		{
			name: "Success: an uncapped window grows past the initial window under latency",
		},
		{
			// 1 MiB is exactly four initial windows, so growth lands on it precisely (256 KiB -> 512 KiB -> 1 MiB) and
			// the next doubling is refused.
			name:     "Success: a 1 MiB budget caps growth exactly at the budget and the transfer still completes",
			limit:    1 * sizes.MiB,
			wantPeak: 1 * sizes.MiB,
		},
	}

	for _, test := range tests {
		clientConn, serverConn := newLatencyPipe(t, 20*time.Millisecond)

		cfg := DefaultConfig()
		cfg.MeasureRTTInterval = 50 * time.Millisecond

		mem := &budgetMemory{limit: test.limit}
		server, err := Server(t.Context(), serverConn, cfg, func() (MemoryManager, error) { return mem, nil })
		if err != nil {
			t.Fatalf("TestReceiveWindow(%s): Server: got err == %s, want err == nil", test.name, err)
		}
		client, err := Client(t.Context(), clientConn, cfg, nil)
		if err != nil {
			t.Fatalf("TestReceiveWindow(%s): Client: got err == %s, want err == nil", test.name, err)
		}
		t.Cleanup(func() {
			client.Close()
			server.Close()
		})

		// Auto-tuning only scales the window once an RTT has been measured.
		deadline := time.Now().Add(3 * time.Second)
		for server.RTT() == 0 {
			if time.Now().After(deadline) {
				t.Fatalf("TestReceiveWindow(%s): server never measured an RTT", test.name)
			}
			time.Sleep(5 * time.Millisecond)
		}

		const payload = 4 * sizes.MiB // several window doublings worth, far more than the budget allows in flight.

		readErr := make(chan error, 1)
		// Parks on the session's I/O until the peer side finishes: the package's default pool, never a Limited one.
		if !context.Pool(t.Context()).Default().Submit(t.Context(), func() {
			stream, err := server.AcceptStream()
			if err != nil {
				readErr <- err
				return
			}
			_, err = io.CopyN(io.Discard, stream, payload)
			readErr <- err
		}) {
			t.Fatalf("TestReceiveWindow(%s): Submit refused the work", test.name)
		}

		stream, err := client.OpenStream(t.Context())
		if err != nil {
			t.Fatalf("TestReceiveWindow(%s): OpenStream: got err == %s, want err == nil", test.name, err)
		}
		writeErr := make(chan error, 1)
		// Parks on the session's I/O until the peer side finishes: the package's default pool, never a Limited one.
		if !context.Pool(t.Context()).Default().Submit(t.Context(), func() {
			_, err := stream.Write(make([]byte, payload))
			writeErr <- err
		}) {
			t.Fatalf("TestReceiveWindow(%s): Submit refused the work", test.name)
		}

		select {
		case err := <-readErr:
			if err != nil {
				t.Fatalf("TestReceiveWindow(%s): server read: got err == %s, want err == nil", test.name, err)
			}
		case <-time.After(20 * time.Second):
			t.Fatalf("TestReceiveWindow(%s): timed out transferring the payload", test.name)
		}

		// Read the high-water mark before closing the stream, since Done releases it.
		peak := mem.peak.Load()
		t.Logf("TestReceiveWindow(%s): receive window grew to %d bytes (initial %d)", test.name, peak, initialStreamWindow)
		switch {
		case test.wantPeak == 0 && peak <= initialStreamWindow:
			t.Errorf("TestReceiveWindow(%s): peak reserved window = %d, want > %d (initial)", test.name, peak, initialStreamWindow)
		case test.wantPeak != 0 && peak != test.wantPeak:
			t.Errorf("TestReceiveWindow(%s): peak reserved window = %d, want exactly %d (grow to the cap, then stop)", test.name, peak, test.wantPeak)
		}

		if err := <-writeErr; err != nil {
			t.Errorf("TestReceiveWindow(%s): client write: got err == %s, want err == nil", test.name, err)
		}
	}
}

// newLatencyPipe returns two connected net.Conns where bytes written to one arrive at the other after delay, in order,
// without throttling bandwidth: modelling a high-latency, high-bandwidth link (the case auto-tuning targets).
func newLatencyPipe(t *testing.T, delay time.Duration) (net.Conn, net.Conn) {
	t.Helper()

	a2b, ok := newDelayLine(t.Context(), delay)
	if !ok {
		t.Fatalf("%s: newLatencyPipe: Submit refused the delay line", t.Name())
	}
	b2a, ok := newDelayLine(t.Context(), delay)
	if !ok {
		t.Fatalf("%s: newLatencyPipe: Submit refused the delay line", t.Name())
	}
	return &halfConn{r: b2a, w: a2b}, &halfConn{r: a2b, w: b2a}
}

type halfConn struct {
	r *delayLine
	w *delayLine
}

func (c *halfConn) Read(p []byte) (int, error)       { return c.r.Read(p) }
func (c *halfConn) Write(p []byte) (int, error)      { return c.w.Write(p) }
func (c *halfConn) Close() error                     { c.r.Close(); c.w.Close(); return nil }
func (c *halfConn) LocalAddr() net.Addr              { return pipeAddr{} }
func (c *halfConn) RemoteAddr() net.Addr             { return pipeAddr{} }
func (c *halfConn) SetDeadline(time.Time) error      { return nil }
func (c *halfConn) SetReadDeadline(time.Time) error  { return nil }
func (c *halfConn) SetWriteDeadline(time.Time) error { return nil }

type pipeAddr struct{}

func (pipeAddr) Network() string { return "delaypipe" }
func (pipeAddr) String() string  { return "delaypipe" }

// delayLine is a one-directional byte stream that delivers each write to the
// reader after a fixed delay, preserving order.
type delayLine struct {
	delay time.Duration
	in    chan timedChunk
	pr    *io.PipeReader
	pw    *io.PipeWriter
	done  chan struct{}
	once  sync.Once
}

type timedChunk struct {
	at time.Time
	b  []byte
}

// newDelayLine returns a delayLine whose delivery loop runs on ctx's default pool; ok is false when the pool refused it.
func newDelayLine(ctx context.Context, delay time.Duration) (d *delayLine, ok bool) {
	pr, pw := io.Pipe()
	d = &delayLine{
		delay: delay,
		in:    make(chan timedChunk, 4096),
		pr:    pr,
		pw:    pw,
		done:  make(chan struct{}),
	}
	// Parks until Close: the package's default pool, never a Limited one.
	return d, context.Pool(ctx).Default().Submit(ctx, d.run)
}

func (d *delayLine) run() {
	defer d.pw.Close()
	for {
		select {
		case <-d.done:
			return
		case it := <-d.in:
			if wait := time.Until(it.at); wait > 0 {
				select {
				case <-time.After(wait):
				case <-d.done:
					return
				}
			}
			if _, err := d.pw.Write(it.b); err != nil {
				return
			}
		}
	}
}

func (d *delayLine) Read(p []byte) (int, error) { return d.pr.Read(p) }

func (d *delayLine) Write(p []byte) (int, error) {
	b := make([]byte, len(p))
	copy(b, p)
	select {
	case d.in <- timedChunk{at: time.Now().Add(d.delay), b: b}:
		return len(p), nil
	case <-d.done:
		return 0, io.ErrClosedPipe
	}
}

func (d *delayLine) Close() error {
	d.once.Do(func() { close(d.done) })
	return nil
}

package yamux

import (
	"io"
	"net"
	"slices"
	"strconv"
	"sync/atomic"
	"testing"
	"time"

	gsync "github.com/gostdlib/base/concurrency/sync"
	"github.com/gostdlib/base/context"
	"github.com/gostdlib/base/values/sizes"
	"github.com/kylelemons/godebug/pretty"

	"github.com/johnsiilver/splat/buffers"
	"github.com/johnsiilver/splat/transport"
)

// The rows of P1 (an RPC ping or pong goes to the front of its stream's send queue once the connection's framing is
// settled): the queue's front path (putFront, the hold for an open unit, markEnd, dropFront), TryWriteFront, and the
// send-window claim with frontReserve that keeps window free for a front.

// front queues stream sid's front item (a pong of n bytes) through putFront, as TryWriteFront does.
func (r *sparseRig) front(sid uint32, n int) bool {
	return r.q.putFront(r.item(dataHdr(sid, n), n))
}

// piece queues a DATA frame of sid; end marks the last frame of its unit (a WriteVec's head frame or a cut chunk that
// is not the last has end false).
func (r *sparseRig) piece(sid uint32, n int, end bool) {
	it := r.item(dataHdr(sid, n), n)
	it.small, it.end = false, end
	r.q.put(r.ctx, it, false)
}

// whole queues a whole message of sid (end set), as WriteVec's small path does.
func (r *sparseRig) whole(sid uint32, n int) {
	it := r.item(dataHdr(sid, n), n)
	it.end = true
	r.q.put(r.ctx, it, false)
}

// oldRig is a rig (on ctx) whose bulk streams have been taken from for 3 batches, so a stream that was never taken from is the
// idle stream the sparse lane serves.
func oldRig(ctx context.Context, bulk int) *sparseRig {
	r := newSparseRig(ctx)
	r.fillBulk(bulk)
	for k := 0; k < 3; k++ {
		r.requeueBulk(r.take())
	}
	return r
}

// seqOf returns the DATA lengths of stream sid's items in batch, in order.
func seqOf(batch []sendItem, sid uint32) []int {
	var got []int
	for _, it := range batch {
		if it.hdr.StreamID() == sid {
			got = append(got, int(it.hdr.Length()))
		}
	}
	return got
}

// frontVec is a 44-byte RPC-shaped frame (a pong's size class), under frontReserve.
func frontVec(ctx context.Context) transport.Vec {
	v, _ := ownedVec(ctx, 16, 24, 9)
	return v
}

// tryFront offers a front Vec to s and releases it when s refuses it.
func tryFront(ctx context.Context, s *Stream) bool {
	v, ok := s.TryWriteFront(frontVec(ctx))
	if !ok {
		v.Release(ctx)
	}
	return ok
}

// fronts returns the front items s's flow has queued or held.
func fronts(s *Stream) int32 {
	s.session.queue.mu.Lock()
	defer s.session.queue.mu.Unlock()
	return s.flow.fronts
}

// TestPutFrontAdmit: putFront admits one front per stream, and none once the stream's FIN or RST was marked or the
// stream left the session (dropFront).
func TestPutFrontAdmit(t *testing.T) {
	t.Parallel()

	const s = 4001
	tests := []struct {
		name  string
		setup func(r *sparseRig)
		want  bool
	}{
		{
			name:  "Success: a front on an open stream is admitted",
			setup: func(r *sparseRig) { r.whole(s, 100) },
			want:  true,
		},
		{
			name: "Error: a second front while the first is queued is refused",
			setup: func(r *sparseRig) {
				r.front(s, 52)
			},
		},
		{
			name: "Success: a front after the first was taken is admitted",
			setup: func(r *sparseRig) {
				r.front(s, 52)
				r.take()
			},
			want: true,
		},
		{
			name: "Error: a front after the stream's FIN was marked and taken is refused",
			setup: func(r *sparseRig) {
				r.whole(s, 100)
				r.take()
				r.q.markEnd(r.flows[s], false)
				r.put(encode(typeWindowUpdate, flagFIN, s, 0), 0)
				r.take()
			},
		},
		{
			name: "Error: a front after the stream's RST was marked is refused",
			setup: func(r *sparseRig) {
				r.whole(s, 100)
				r.take()
				r.q.markEnd(r.flows[s], true)
			},
		},
		{
			name: "Error: a front after the stream left the session is refused",
			setup: func(r *sparseRig) {
				r.whole(s, 100)
				r.take()
				r.q.dropFront(r.flows[s])
			},
		},
	}
	for _, test := range tests {
		r := newSparseRig(t.Context())
		test.setup(r)
		if got := r.front(s, 52); got != test.want {
			t.Errorf("TestPutFrontAdmit(%s): putFront = %v, want %v", test.name, got, test.want)
		}
	}
}

// TestPutFrontAfterTaken: a pong taken in batch k does not make the reply queued right after it look old (a front does
// not set flow.last), and a pong queued while the reply is in the batch in flight (gap 0) still rides the next batch.
func TestPutFrontAfterTaken(t *testing.T) {
	t.Parallel()

	const s = 4001
	tests := []struct {
		name string
		gap  int
	}{
		{name: "Success: a pong queued right after its reply's batch rides the next batch", gap: 0},
		{name: "Success: a pong queued one batch after its reply's batch rides the next batch", gap: 1},
	}
	for _, test := range tests {
		r := oldRig(t.Context(), 80)
		r.front(s, 52)
		b := r.take()
		if !has(b, s) {
			t.Errorf("TestPutFrontAfterTaken(%s): the first pong is not in its batch", test.name)
			continue
		}
		r.requeueBulk(b)
		r.whole(s, 152)
		if b = r.take(); !has(b, s) {
			t.Errorf("TestPutFrontAfterTaken(%s): the reply queued after the pong was taken is not in the next batch", test.name)
		}
		r.requeueBulk(b)
		for i := 0; i < test.gap; i++ {
			r.requeueBulk(r.take())
		}
		r.front(s, 52)
		if b = r.take(); !has(b, s) {
			t.Errorf("TestPutFrontAfterTaken(%s): the second pong is not in the next batch", test.name)
		}
	}
}

// TestPutFrontNeverInsideUnit: a pong queued after the head frame of a unit was taken and before its body frame was
// follows the body on the wire, whether the body is queued already or only queued later (its WriteVec waited for
// window): it never splits a unit.
func TestPutFrontNeverInsideUnit(t *testing.T) {
	t.Parallel()

	const s = 4001
	tests := []struct {
		name   string
		bodyIn bool
	}{
		{name: "Success: with the body queued, the pong follows it", bodyIn: true},
		{name: "Success: with the body queued after the pong, the pong still follows it", bodyIn: false},
	}
	for _, test := range tests {
		r := newSparseRig(t.Context())
		r.piece(s, 40, false)
		// 8 x 64 KiB: the head and 3 bulk frames fill one batch; the body waits behind. The head took 52 of the data
		// lane's 512 KiB (sendQueueBytes), so the 8th bulk frame parks, and a body queued now parks behind it.
		r.fillBulk(8)
		if test.bodyIn {
			r.piece(s, 20000, true)
		}
		wire := seqOf(r.take(), s)
		r.front(s, 52)
		if !test.bodyIn {
			r.piece(s, 20000, true)
		}
		for i := 0; i < 8 && len(wire) < 3; i++ {
			wire = append(wire, seqOf(r.take(), s)...)
		}
		if diff := pretty.Compare([]int{40, 20000, 52}, wire); diff != "" {
			t.Errorf("TestPutFrontNeverInsideUnit(%s): stream wire order -want +got:\n%s", test.name, diff)
		}
	}
}

// TestPutFrontNoStarve: a stream sends 5-frame units back to back, so with 4 frames per batch every batch boundary falls
// inside a unit. Its held pong still reaches the wire within 2 batches (the batch stops at the unit's end).
func TestPutFrontNoStarve(t *testing.T) {
	t.Parallel()

	r := newSparseRig(t.Context())
	const s = 4001
	for i := 0; i < 12; i++ {
		for k := 0; k < 5; k++ {
			r.piece(s, bulkLen, k == 4)
		}
	}
	r.take()
	r.front(s, 52)
	for k := 0; k < 2; k++ {
		if slices.Contains(seqOf(r.take(), s), 52) {
			return
		}
	}
	t.Errorf("TestPutFrontNoStarve: the pong is not on the wire within 2 batches")
}

// TestPutFrontDrain: a held front item is released exactly once by the shutdown drain.
func TestPutFrontDrain(t *testing.T) {
	t.Parallel()

	r := newSparseRig(t.Context())
	const s = 4001
	r.piece(s, 40, false)
	r.take()
	var n int
	it := r.item(dataHdr(s, 52), 52)
	it.rel = transport.XXXWithReleaseHook(transport.Vec{}, func() { n++ })
	if !r.q.putFront(it) {
		t.Fatalf("TestPutFrontDrain: putFront refused")
	}
	r.q.drainAll(t.Context())
	if n != 1 {
		t.Errorf("TestPutFrontDrain: released %d times, want 1", n)
	}
}

// holding returns how many flows of p's client hold a front item.
func (p *pair) holding() int {
	p.client.queue.mu.Lock()
	defer p.client.queue.mu.Unlock()
	return len(p.client.queue.holding)
}

// open reports whether p's stream has a unit open (flow.open): the queue took a DATA frame of it without end, so a
// front queued now is held. Read under the queue's lock, where take sets it and putFront reads it.
func (p *pair) open() bool {
	p.client.queue.mu.Lock()
	defer p.client.queue.mu.Unlock()
	return p.stream.flow.open
}

// TestDropFrontOnFailure: a write fails mid-unit (its write deadline passes while the rest of the unit waits for
// window) with a front held for that open unit. The failure resets the stream, and its leaving the session releases
// the held front once and takes its flow out of the queue, rather than keeping both until the session drains. The
// release runs with neither the session's streamLock nor the stream's sendMu held: the front Vec's completion may
// re-enter the session (Session.deleteStream, WriteVec's fail).
func TestDropFrontOnFailure(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name string
		// start sets the window and starts the write; it returns when the bytes taken stop inside the unit.
		start func(t *testing.T, p *pair) <-chan error
	}{
		{
			name: "Success: a WriteVec that fails mid-unit resets the stream and releases the held front once",
			start: func(t *testing.T, p *pair) <-chan error {
				// The head (rpcHead) and one 1128-byte chunk (the window left minus frontReserve) fit; the rest of the unit
				// waits for window.
				atomic.StoreUint32(&p.stream.sendWindow, rpcHead+2*frontReserve+1000)
				v, _ := ownedVec(t.Context(), rpcHead, 3*65524, 4)
				done := background(t.Context(), func() error { return p.stream.WriteVec(v) })
				// open as well: between claimWindow and the enqueue, the window and the empty lane already read as
				// taken, but no unit is open, so a front would not be held.
				waitFor(t, "the head and the first chunk taken", func() bool {
					return atomic.LoadUint32(&p.stream.sendWindow) == frontReserve && p.client.queue.length() == 0 && p.open()
				})
				return done
			},
		},
		{
			name: "Success: a Write that fails after its first chunk resets the stream and releases the held front once",
			start: func(t *testing.T, p *pair) <-chan error {
				// The first chunk (maxData) fits and leaves frontReserve; the last chunk waits for window.
				maxData := p.client.config.MaxMessageSize - headerSize
				atomic.StoreUint32(&p.stream.sendWindow, maxData+frontReserve)
				done := background(t.Context(), func() error { _, err := p.stream.Write(make([]byte, maxData+100)); return err })
				// open as well: between claimWindow and the enqueue, the window and the empty lane already read as
				// taken, but no unit is open, so a front would not be held.
				waitFor(t, "the first chunk taken", func() bool {
					return atomic.LoadUint32(&p.stream.sendWindow) == frontReserve && p.client.queue.length() == 0 && p.open()
				})
				return done
			},
		},
	}
	for _, test := range tests {
		ctx := t.Context()
		p := newPair(t, false, false)
		done := test.start(t, p)

		var n atomic.Int32
		var underLock atomic.Bool
		// The completion re-enters the session (streamLock) and the stream (sendMu) from another goroutine; it gives up
		// after 2s, so a release under either lock fails the row rather than hanging it.
		hook := func() {
			got := make(chan struct{})
			context.Pool(ctx).Submit(ctx, func() {
				p.client.NumStreams()
				p.stream.sendMu.Lock()
				p.stream.sendMu.Unlock()
				close(got)
			})
			select {
			case <-got:
			case <-time.After(2 * time.Second):
				underLock.Store(true)
			}
			n.Add(1)
		}
		if rv, ok := p.stream.TryWriteFront(transport.XXXWithReleaseHook(frontVec(ctx), hook)); !ok {
			rv.Release(ctx)
			t.Errorf("TestDropFrontOnFailure(%s): TryWriteFront refused (window %d)", test.name, atomic.LoadUint32(&p.stream.sendWindow))
			continue
		}
		if held := p.holding(); held != 1 {
			t.Errorf("TestDropFrontOnFailure(%s): %d flows hold a front, want 1 (the unit is open)", test.name, held)
			continue
		}
		p.stream.SetWriteDeadline(time.Now())
		if err, ok := waitErr(done); !ok || err == nil {
			t.Errorf("TestDropFrontOnFailure(%s): write: got (%v, returned %v), want a timeout", test.name, err, ok)
			continue
		}
		deadline := time.Now().Add(5 * time.Second)
		for n.Load() == 0 && time.Now().Before(deadline) {
			time.Sleep(time.Millisecond)
		}
		time.Sleep(10 * time.Millisecond)
		if got, held := n.Load(), p.holding(); got != 1 || held != 0 || underLock.Load() {
			t.Errorf("TestDropFrontOnFailure(%s): released %d times with %d flows holding, under a lock %v; want 1, 0, false", test.name, got, held, underLock.Load())
		}
	}
}

// TestWriteFailBeforeQueue: a Write that fails before it queued any of its bytes leaves the stream open (only a Write
// cut inside a unit resets it), so the next Write goes through.
func TestWriteFailBeforeQueue(t *testing.T) {
	t.Parallel()

	p := newPair(t, false, false)
	p.stream.SetWriteDeadline(time.Now())
	if n, err := p.stream.Write(make([]byte, 100)); n != 0 || err == nil {
		t.Fatalf("TestWriteFailBeforeQueue: Write past its deadline: got (%d, %v), want (0, an error)", n, err)
	}
	p.stream.stateLock.Lock()
	state := p.stream.writeState
	p.stream.stateLock.Unlock()
	if state != halfOpen {
		t.Fatalf("TestWriteFailBeforeQueue: write state %d after a Write that queued nothing, want halfOpen", state)
	}
	p.stream.SetWriteDeadline(time.Time{})
	if n, err := p.stream.Write(make([]byte, 100)); n != 100 || err != nil {
		t.Errorf("TestWriteFailBeforeQueue: Write after the deadline was cleared: got (%d, %v), want (100, nil)", n, err)
	}
}

// TestReserveFor: a write waits for its need plus frontReserve while need plus 2 x frontReserve (the second covers a
// held front) is at most half the initial window, and for its need alone above that.
func TestReserveFor(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name string
		need uint32
		want uint32
	}{
		{name: "Success: a small write waits for the reserve too", need: 1000, want: 1000 + frontReserve},
		{
			name: "Success: a write whose need plus 2 x frontReserve is half the initial window still waits for the reserve",
			need: initialStreamWindow/2 - 2*frontReserve,
			want: initialStreamWindow/2 - frontReserve,
		},
		{
			name: "Success: a write in the band past half the initial window minus 2 x frontReserve waits for its need alone",
			need: initialStreamWindow/2 - 2*frontReserve + 1,
			want: initialStreamWindow/2 - 2*frontReserve + 1,
		},
	}
	for _, test := range tests {
		if got := reserveFor(test.need); got != test.want {
			t.Errorf("TestReserveFor(%s): reserveFor(%d) = %d, want %d", test.name, test.need, got, test.want)
		}
	}
}

// TestTryWriteFrontClose: a front admitted before CloseWrite goes out ahead of the FIN, and a CloseWrite that lands
// between TryWriteFront's state check and its queueing (here in sendHook) refuses the front, which gives its window
// back: the FIN's mark is the fence (sendClose's markEnd under the queue's lock).
func TestTryWriteFrontClose(t *testing.T) {
	t.Parallel()

	frontLen := 16 + 24 + rpcPad(24)
	tests := []struct {
		name string
		// closeInHook closes the write half from sendHook when it sees the front's header, before putFront.
		closeInHook bool
		wantOK      bool
		// spent is the send window the row leaves spent.
		spent uint32
		want  []string
	}{
		{
			name:   "Success: a front admitted before CloseWrite goes out ahead of the FIN",
			wantOK: true,
			spent:  uint32(frontLen),
			want:   []string{"data " + strconv.Itoa(frontLen), "fin"},
		},
		{
			name:        "Success: a CloseWrite between TryWriteFront's state check and its queueing refuses the front",
			closeInHook: true,
			want:        []string{"fin"},
		},
	}
	for _, test := range tests {
		ctx := t.Context()
		p := newPair(t, false, false)
		if test.closeInHook {
			var armed atomic.Bool
			armed.Store(true)
			stream := p.stream
			p.client.sendHook = func(h header) {
				if h.MsgType() == typeData && h.Flags() == 0 && int(h.Length()) == frontLen && armed.CompareAndSwap(true, false) {
					_ = stream.CloseWrite()
				}
			}
		}
		before := atomic.LoadUint32(&p.stream.sendWindow)
		ok := tryFront(ctx, p.stream)
		if !test.closeInHook {
			_ = p.stream.CloseWrite()
		}
		var got []string
		deadline := time.Now().Add(2 * time.Second)
		for {
			got = streamFrames(p.conn.logged(), p.stream.id)
			if slices.Contains(got, "fin") || time.Now().After(deadline) {
				break
			}
			time.Sleep(time.Millisecond)
		}
		time.Sleep(10 * time.Millisecond)
		got = streamFrames(p.conn.logged(), p.stream.id)
		if ok != test.wantOK {
			t.Errorf("TestTryWriteFrontClose(%s): TryWriteFront = %v, want %v", test.name, ok, test.wantOK)
		}
		if w := atomic.LoadUint32(&p.stream.sendWindow); w != before-test.spent {
			t.Errorf("TestTryWriteFrontClose(%s): send window %d, want %d", test.name, w, before-test.spent)
		}
		if diff := pretty.Compare(test.want, got); diff != "" {
			t.Errorf("TestTryWriteFrontClose(%s): stream frames on the wire -want +got:\n%s", test.name, diff)
		}
	}
}

// TestTryWriteFrontState: TryWriteFront admits a front only on an Established (or SYNSent) stream, and never takes the
// stream's SYN/ACK flags, which would let it pass the frame that has to carry them.
func TestTryWriteFrontState(t *testing.T) {
	t.Parallel()

	ctx := t.Context()
	p := newPair(t, false, false)
	tests := []struct {
		name  string
		state streamState
		want  bool
	}{
		{name: "Success: an established stream takes a front", state: streamEstablished, want: true},
		{name: "Error: a stream whose ACK is not sent refuses a front", state: streamSYNReceived},
		{name: "Error: a stream whose SYN is not sent refuses a front", state: streamInit},
	}
	for _, test := range tests {
		p.stream.stateLock.Lock()
		p.stream.state = test.state
		p.stream.stateLock.Unlock()
		got := tryFront(ctx, p.stream)
		p.stream.stateLock.Lock()
		after := p.stream.state
		p.stream.stateLock.Unlock()
		if got != test.want || after != test.state {
			t.Errorf("TestTryWriteFrontState(%s): got %v (state %d -> %d), want %v (state unchanged)", test.name, got, test.state, after, test.want)
		}
		waitFor(t, "the front taken", func() bool { return fronts(p.stream) == 0 })
	}
}

// TestTryWriteFrontWindow: the peer reads nothing, so an ordinary write spends the send window; a front still finds
// window (frontReserve).
func TestTryWriteFrontWindow(t *testing.T) {
	t.Parallel()

	ctx := t.Context()
	p := newPairWindow(t, false, false, initialStreamWindow)
	// One unit larger than the window: the cut path spends the window down to what it may use, then waits.
	v, _ := ownedVec(ctx, 16, 300000, 1)
	done := background(ctx, func() error { return p.stream.WriteVec(v) })
	waitFor(t, "the window spent", func() bool { return atomic.LoadUint32(&p.stream.sendWindow) <= frontReserve })
	time.Sleep(50 * time.Millisecond)
	if !tryFront(ctx, p.stream) {
		t.Errorf("TestTryWriteFrontWindow: front refused with the window spent by ordinary writes (window %d)", atomic.LoadUint32(&p.stream.sendWindow))
	}
	p.stream.SetWriteDeadline(time.Now())
	waitErr(done)
}

// TestTryWriteFrontRefund: a front that putFront refuses (the stream's FIN is marked) gives back the window it claimed.
func TestTryWriteFrontRefund(t *testing.T) {
	t.Parallel()

	ctx := t.Context()
	p := newPair(t, false, false)
	before := atomic.LoadUint32(&p.stream.sendWindow)
	p.client.queue.markEnd(&p.stream.flow, false)
	if tryFront(ctx, p.stream) {
		t.Fatalf("TestTryWriteFrontRefund: front admitted after the FIN mark")
	}
	if after := atomic.LoadUint32(&p.stream.sendWindow); after != before {
		t.Errorf("TestTryWriteFrontRefund: window %d after a refused front, want %d", after, before)
	}
}

// TestTryWriteFrontWindowRace: a whole-unit WriteVec passed its window wait and is parked before it queues (here in
// sendHook; in production in enqueue's park behind a flood). Its window is claimed before it parks, so fronts taken
// meanwhile cannot take the window below zero: the third front is refused, and neither session dies of a window
// overrun. With the window subtracted after the enqueue, it wrapped to about 4 GiB.
func TestTryWriteFrontWindowRace(t *testing.T) {
	t.Parallel()

	ctx := t.Context()
	p := newPair(t, false, false)
	v1, _ := ownedVec(ctx, 16, initialStreamWindow-16-3000-4, 1) // the head, 3000 B of slack and the pad
	if err := p.stream.WriteVec(v1); err != nil {
		t.Fatalf("TestTryWriteFrontWindowRace: WriteVec(v1): %v", err)
	}
	waitFor(t, "v1 taken", func() bool { return p.client.queue.length() == 0 })
	w1 := atomic.LoadUint32(&p.stream.sendWindow)
	b2 := int(w1) - frontReserve - 16
	b2 -= rpcPad(b2)
	for 16+b2+rpcPad(b2) < int(w1)-frontReserve {
		b2++
	}
	var armed atomic.Bool
	armed.Store(true)
	entered, gate := make(chan struct{}), make(chan struct{})
	p.client.sendHook = func(h header) {
		if h.MsgType() == typeData && h.Length() > 1000 && armed.CompareAndSwap(true, false) {
			close(entered)
			<-gate
		}
	}
	v2, _ := ownedVec(ctx, 16, b2, 2)
	done := background(ctx, func() error { return p.stream.WriteVec(v2) })
	select {
	case <-entered:
	case <-time.After(5 * time.Second):
		t.Fatalf("TestTryWriteFrontWindowRace: v2 never parked (window %d)", atomic.LoadUint32(&p.stream.sendWindow))
	}
	var admitted int
	for k := 0; k < 3; k++ {
		if !tryFront(ctx, p.stream) {
			continue
		}
		admitted++
		waitFor(t, "the front taken", func() bool { return fronts(p.stream) == 0 })
	}
	close(gate)
	if err, ok := waitErr(done); !ok || err != nil {
		t.Errorf("TestTryWriteFrontWindowRace: WriteVec(v2): got (%v, returned %v), want nil", err, ok)
	}
	time.Sleep(100 * time.Millisecond)
	w := atomic.LoadUint32(&p.stream.sendWindow)
	if admitted != 2 || w > initialStreamWindow || p.server.IsClosed() || p.client.IsClosed() {
		t.Errorf("TestTryWriteFrontWindowRace: %d fronts admitted, window %d, sessions closed %v/%v, want 2 admitted, a window <= %d, both open", admitted, w, p.client.IsClosed(), p.server.IsClosed(), initialStreamWindow)
	}
}

// drainedPair is a client stream whose peer reads everything, over sessions with MaxMessageSize maxMsg (0 keeps the
// default), with the client's send window at the initial window. The client's conn is a *recConn, so a test can read
// the bytes the client wrote from stream.session.conn.
func drainedPair(t *testing.T, maxMsg uint32) *Stream {
	t.Helper()
	c1, c2 := net.Pipe()
	ccfg, scfg := quietConfig(), quietConfig()
	if maxMsg > 0 {
		ccfg.MaxMessageSize, scfg.MaxMessageSize = maxMsg, maxMsg
	}
	client, err := Client(t.Context(), &recConn{Conn: c1}, ccfg, nil)
	if err != nil {
		t.Fatalf("%s: drainedPair: Client: %s", t.Name(), err)
	}
	server, err := Server(t.Context(), c2, scfg, nil)
	if err != nil {
		t.Fatalf("%s: drainedPair: Server: %s", t.Name(), err)
	}
	t.Cleanup(func() { client.Close(); server.Close() })
	stream, err := client.OpenStream(t.Context())
	if err != nil {
		t.Fatalf("%s: drainedPair: OpenStream: %s", t.Name(), err)
	}
	peer, err := server.AcceptStream()
	if err != nil {
		t.Fatalf("%s: drainedPair: AcceptStream: %s", t.Name(), err)
	}
	context.Pool(t.Context()).Submit(t.Context(), func() { _, _ = io.Copy(io.Discard, peer) })
	waitFor(t, "the window grant", func() bool { return atomic.LoadUint32(&stream.sendWindow) >= initialStreamWindow })
	return stream
}

// TestWriteVecReserveStall: with MaxMessageSize above half the window, a whole frame that fits the window but not the
// window plus frontReserve does not wait for frontReserve: the receiver, its pending credit under half its window,
// grants nothing, so that wait would last until the deadline (reserveFor).
func TestWriteVecReserveStall(t *testing.T) {
	t.Parallel()

	ctx := t.Context()
	stream := drainedPair(t, 200*sizes.KiB)
	// A: 56 KiB, read by the peer: its credit stays under half the window, so no update comes back.
	v, _ := ownedVec(ctx, 16, 56*sizes.KiB, 1)
	if err := stream.WriteVec(v); err != nil {
		t.Fatalf("TestWriteVecReserveStall: WriteVec(A): %v", err)
	}
	waitFor(t, "A taken", func() bool { return atomic.LoadUint32(&stream.sendWindow) <= initialStreamWindow-56*sizes.KiB })
	time.Sleep(100 * time.Millisecond)
	w := atomic.LoadUint32(&stream.sendWindow)
	// B: one whole frame of (window - 100) bytes.
	n := int(w) - 100
	pad := rpcPad(n)
	v, _ = ownedVec(ctx, 16, n-pad, 2)
	stream.SetWriteDeadline(time.Now().Add(3 * time.Second))
	done := background(ctx, func() error { return stream.WriteVec(v) })
	if err, ok := waitErr(done); !ok || err != nil {
		t.Errorf("TestWriteVecReserveStall: WriteVec of %d bytes with window %d: got (%v, returned %v), want nil", n+pad+16, w, err, ok)
	}
}

// TestWriteClaimUnderSendMu: a Write takes sendMu before it claims window. A WriteVec holding sendMu (its head frame
// parked in sendHook) then waits for its payload's window; two Writes waiting for sendMu must not hold window they do
// not send, or the payload waits for good: the receiver's credit stays under half its window and no grant comes.
func TestWriteClaimUnderSendMu(t *testing.T) {
	t.Parallel()

	ctx := t.Context()
	stream := drainedPair(t, 0)
	for i := 0; i < 2; i++ {
		v, _ := ownedVec(ctx, 16, 60*sizes.KiB, byte(i))
		if err := stream.WriteVec(v); err != nil {
			t.Fatalf("TestWriteClaimUnderSendMu: WriteVec(A%d): %v", i, err)
		}
	}
	waitFor(t, "A taken", func() bool { return atomic.LoadUint32(&stream.sendWindow) <= initialStreamWindow-120*sizes.KiB })
	time.Sleep(100 * time.Millisecond)

	entered, gate := make(chan struct{}), make(chan struct{})
	var armed atomic.Bool
	armed.Store(true)
	stream.session.sendHook = func(h header) {
		if h.MsgType() == typeData && h.Length() == 1000 && armed.CompareAndSwap(true, false) {
			close(entered)
			<-gate
		}
	}
	stream.SetWriteDeadline(time.Now().Add(3 * time.Second))
	v, _ := ownedVec(ctx, 1000, 60*sizes.KiB, 9)
	done := background(ctx, func() error { return stream.WriteVec(v) })
	select {
	case <-entered:
	case err := <-done:
		t.Fatalf("TestWriteClaimUnderSendMu: WriteVec returned (%v) before its head frame parked", err)
	case <-time.After(5 * time.Second):
		t.Fatalf("TestWriteClaimUnderSendMu: the head frame never parked in sendHook")
	}
	for i := 0; i < 2; i++ {
		background(ctx, func() error { _, err := stream.Write(make([]byte, 64*sizes.KiB)); return err })
	}
	time.Sleep(200 * time.Millisecond)
	close(gate)
	if err, ok := waitErr(done); !ok || err != nil {
		t.Errorf("TestWriteClaimUnderSendMu: WriteVec: got (%v, returned %v), want nil (window %d)", err, ok, atomic.LoadUint32(&stream.sendWindow))
	}
}

// TestWriteEnd: a Write of two chunks marks end on its last chunk, so a front after it goes at once rather than being
// held until the stream's next unit ends: the stream's wire order is [chunk 1, chunk 2, pong].
func TestWriteEnd(t *testing.T) {
	t.Parallel()

	ctx := t.Context()
	p := newPair(t, false, true)
	maxData := int(p.client.config.MaxMessageSize - headerSize)
	if _, err := p.stream.Write(make([]byte, maxData+100)); err != nil {
		t.Fatalf("TestWriteEnd: Write: %v", err)
	}
	waitFor(t, "the Write taken", func() bool { return p.client.queue.length() == 0 })
	if !tryFront(ctx, p.stream) {
		t.Fatalf("TestWriteEnd: front refused (window %d)", atomic.LoadUint32(&p.stream.sendWindow))
	}
	want := []int{maxData, 100, 16 + 24 + rpcPad(24)}
	deadline := time.Now().Add(2 * time.Second)
	for {
		got, _ := dataLengths(p.conn.logged(), p.stream.id)
		if slices.Equal(got, want) {
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("TestWriteEnd: stream DATA lengths on the wire = %v, want %v (the Write's last chunk did not end its unit)", got, want)
		}
		time.Sleep(time.Millisecond)
	}
}

// TestTakeOpen: take moves flow.open only for a DATA frame with a body (open without end, closed with end). A copied
// frame of another type with a flow and a body, which take tells apart by its hdr (set on every item, see sendItem),
// leaves it as it was.
func TestTakeOpen(t *testing.T) {
	t.Parallel()

	const sid = 4001
	tests := []struct {
		name string
		// hdr is the item's header; copied builds it as a copied frame (frame holds header and body), else as a
		// WriteVec item.
		hdr    header
		copied bool
		end    bool
		open   bool
		want   bool
	}{
		{name: "Success: a DATA frame without end opens its stream's unit", hdr: dataHdr(sid, 8), want: true},
		{name: "Success: a DATA frame with end ends its stream's open unit", hdr: dataHdr(sid, 8), end: true, open: true},
		{name: "Success: a copied DATA frame without end opens its stream's unit", hdr: dataHdr(sid, 8), copied: true, want: true},
		{name: "Success: a copied window update with a body leaves an open unit open", hdr: encode(typeWindowUpdate, 0, sid, 8), copied: true, open: true, want: true},
		{name: "Success: a copied window update with a body leaves a closed unit closed", hdr: encode(typeWindowUpdate, 0, sid, 8), copied: true},
	}
	for _, test := range tests {
		ctx := t.Context()
		r := newSparseRig(ctx)
		it := r.item(test.hdr, 8)
		it.small, it.end = false, test.end
		if test.copied {
			buf := buffers.Get(ctx, gsync.NextOwner(), headerSize+8)
			copy(buf.Bytes(), test.hdr[:])
			it.body, it.frame = nil, buf
		}
		r.flows[sid].open = test.open
		if res, _ := r.q.put(ctx, it, false); res != putQueued {
			t.Errorf("TestTakeOpen(%s): put = %v, want putQueued", test.name, res)
			continue
		}
		batch := r.take()
		r.q.mu.Lock()
		got := r.flows[sid].open
		r.q.mu.Unlock()
		for i := range batch {
			batch[i].release(ctx)
		}
		if got != test.want {
			t.Errorf("TestTakeOpen(%s): flow.open after take = %v, want %v", test.name, got, test.want)
		}
	}
}

// TestQueuedHdr: every producer of a copied frame sets the item's hdr to the frame's header, so take reads the frame's
// type from hdr (see sendItem) and never takes a non-DATA frame for DATA.
func TestQueuedHdr(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name string
		// produce queues (or, for a ping, returns) one copied frame of stream sid with header hdr and returns its item.
		produce func(sess *Session, f *flow, hdr header) sendItem
		hdr     header
	}{
		{
			name: "Success: sendFrame sets hdr on a window update with a body",
			produce: func(sess *Session, f *flow, hdr header) sendItem {
				if err := sess.sendFrame(f, hdr, make([]byte, 8), false, false, nil, true); err != nil {
					return sendItem{}
				}
				return lastQueued(sess)
			},
			hdr: encode(typeWindowUpdate, 0, 7, 8),
		},
		{
			name: "Success: tryQueue sets hdr on a FIN",
			produce: func(sess *Session, f *flow, hdr header) sendItem {
				if !sess.tryQueue(f, hdr) {
					return sendItem{}
				}
				return lastQueued(sess)
			},
			hdr: encode(typeWindowUpdate, flagFIN, 7, 0),
		},
		{
			name: "Success: controlItem sets hdr on a ping",
			produce: func(sess *Session, _ *flow, hdr header) sendItem {
				return sess.controlItem(sess.ctx, hdr.MsgType(), hdr.Flags(), hdr.Length())
			},
			hdr: encode(typePing, flagSYN, 0, 9),
		},
	}
	for _, test := range tests {
		sess, _ := stalledSession(t)
		// The send loop parks on its first write, the startup ping, so what a row queues stays in the queue.
		waitFor(t, "the send loop parked", sess.conn.(*stallConn).parked(0))
		f := &flow{}
		it := test.produce(sess, f, test.hdr)
		if it.frame.IsZero() {
			t.Errorf("TestQueuedHdr(%s): no copied frame produced", test.name)
			continue
		}
		if it.hdr != test.hdr || header(it.frame.Bytes()[:headerSize]) != test.hdr {
			t.Errorf("TestQueuedHdr(%s): item hdr %v, frame header %v, want both %v", test.name, it.hdr, header(it.frame.Bytes()[:headerSize]), test.hdr)
		}
	}
}

// lastQueued returns a copy of the item sess's send queue holds last in its sparse or data lane (the lanes a copied
// stream frame that is not control rides).
func lastQueued(sess *Session) sendItem {
	sess.queue.mu.Lock()
	defer sess.queue.mu.Unlock()
	switch {
	case len(sess.queue.items) > 0:
		return sess.queue.items[len(sess.queue.items)-1]
	case len(sess.queue.sparse) > 0:
		return sess.queue.sparse[len(sess.queue.sparse)-1]
	}
	return sendItem{}
}

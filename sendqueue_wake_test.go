package yamux

import (
	"fmt"
	"math/rand"
	"runtime"
	"sync/atomic"
	"testing"
	"time"

	"github.com/gostdlib/base/context"

	"github.com/johnsiilver/splat/transport"
)

// wakeDeadline is how long TestSendQueueWake waits for a queued item to be taken. A lost wake-up leaves the item queued
// with the consumer asleep for good, so it shows as this deadline passing, not as a hang of the package.
const wakeDeadline = 5 * time.Second

// wakeProducers is the most producers a wakeRig counts for.
const wakeProducers = 8

// wakeCount counts the items of one producer (or the markers, which carry no stream): put before each put, taken by
// the consumer.
type wakeCount struct {
	put, taken atomic.Int64
}

// wakeRig is one TestSendQueueWake row: a consumer that takes as the send loop does (take; when it returns 0, block on
// notify) and producers that put single items at random moments around the consumer's empty take. Producer id tags
// every item it puts with stream 2*id+1, so the consumer counts each producer's items apart; markers are counted
// together.
type wakeRig struct {
	q       *sendQueue
	own     [wakeProducers]wakeCount
	markers wakeCount
	stop    chan struct{}
}

// consume is the send loop's take/sleep shape: take, and block on notify only after a take that returned 0.
func (r *wakeRig) consume() {
	dst := make([]sendItem, maxCoalesce)
	for {
		n := r.q.take(dst)
		for i := range n {
			switch {
			case dst[i].marker:
				r.markers.taken.Add(1)
			default:
				r.own[(dst[i].hdr.StreamID()-1)/2].taken.Add(1)
			}
		}
		clear(dst[:n])
		if n > 0 {
			continue
		}
		select {
		case <-r.q.notify:
		case <-r.stop:
			return
		}
	}
}

// waitTaken waits until the consumer took every item producer id put and every marker put so far, or wakeDeadline
// passed. A producer's count is exact: it is counted before its put, so taken >= put means all of them were queued
// and taken. The marker count can also be met by another producer's later markers, which only weakens the wait.
func (r *wakeRig) waitTaken(id int) error {
	end := time.Now().Add(wakeDeadline)
	c := &r.own[id]
	n, m := c.put.Load(), r.markers.put.Load()
	for c.taken.Load() < n || r.markers.taken.Load() < m {
		if time.Now().After(end) {
			return fmt.Errorf("producer %d: %d items queued, %d taken; %d markers queued, %d taken; after %s: lost wake-up (the consumer sleeps with work queued)", id, n, c.taken.Load(), m, r.markers.taken.Load(), wakeDeadline)
		}
		runtime.Gosched()
	}
	return nil
}

// jitter spins for a random short while, so the next put lands anywhere in the consumer's way from its last take to
// its blocking select.
func jitter(rng *rand.Rand) {
	for i, n := 0, rng.Intn(2000); i < n; i++ {
		if i%256 == 255 {
			runtime.Gosched()
		}
	}
}

// produce puts iters items one at a time, each right after the consumer took everything it put before, through every
// path that queues an item: tryPut on the data and control lanes, put, putFront to the sparse lane, putRelease, and a
// front held behind its stream's open unit that the unit's last frame releases.
func (r *wakeRig) produce(ctx context.Context, id int, iters int) error {
	rng := rand.New(rand.NewSource(int64(id)))
	f := &flow{}
	sid := uint32(2*id + 1)
	c := &r.own[id]
	frame := func(end bool) sendItem {
		return sendItem{hdr: encode(typeData, 0, sid, 1), wire: headerSize + 1, flow: f, end: end}
	}
	for i := 0; i < iters; i++ {
		if err := r.waitTaken(id); err != nil {
			return fmt.Errorf("iteration %d: %w", i, err)
		}
		jitter(rng)
		var res putResult
		switch rng.Intn(6) {
		case 0:
			c.put.Add(1)
			res = r.q.tryPut(sendItem{hdr: encode(typeData, 0, sid, 0)}, false)
		case 1:
			c.put.Add(1)
			res = r.q.tryPut(sendItem{hdr: encode(typeWindowUpdate, 0, sid, 0)}, true)
		case 2:
			c.put.Add(1)
			res, _ = r.q.put(ctx, sendItem{hdr: encode(typeData, 0, sid, 0)}, false)
		case 3:
			c.put.Add(1)
			res = frontResult(r.q.putFront(frame(true)))
		case 4:
			r.markers.put.Add(1)
			r.q.putRelease(ctx, transport.Vec{})
			res = putQueued
		default:
			// Open a unit of the stream and wait for it to be taken, so the front is held behind it, then end the unit:
			// the end frame's put must wake the consumer, and the take that moves the front to the sparse lane must not
			// leave it asleep.
			c.put.Add(1)
			if res = r.q.tryPut(frame(false), false); res != putQueued {
				break
			}
			if err := r.waitTaken(id); err != nil {
				return fmt.Errorf("iteration %d (unit start): %w", i, err)
			}
			c.put.Add(1)
			if res = frontResult(r.q.putFront(frame(true))); res != putQueued {
				break
			}
			jitter(rng)
			c.put.Add(1)
			res = r.q.tryPut(frame(true), false)
		}
		// Each producer has at most two items queued or held, so no lane is ever full, and the queue is never closed.
		if res != putQueued {
			return fmt.Errorf("producer %d iteration %d: item not queued (result %d)", id, i, res)
		}
	}
	return r.waitTaken(id)
}

// frontResult is putFront's report as a putResult.
func frontResult(ok bool) putResult {
	if ok {
		return putQueued
	}
	return putFull
}

// TestSendQueueWake hammers the send loop's sleep/wake transition: a consumer that takes as the send loop does drains
// the queue to empty and blocks on notify, while producers put single items at random moments around its empty take,
// through every path that queues an item. Every item must be taken within wakeDeadline: a put that lands between the
// consumer's last empty take and its blocking select and does not wake it leaves the item queued for good.
func TestSendQueueWake(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name      string
		producers int
		iters     int
	}{
		{name: "Success: one producer, so no other put can rescue a lost wake-up", producers: 1, iters: 10000},
		{name: "Success: four producers racing each other and the consumer", producers: 4, iters: 4000},
	}

	for _, test := range tests {
		r := &wakeRig{q: newSendQueue(), stop: make(chan struct{})}
		ctx := t.Context()
		pool := context.Pool(ctx)
		consumed := make(chan struct{})
		if !pool.Submit(ctx, func() {
			defer close(consumed)
			r.consume()
		}) {
			t.Fatalf("TestSendQueueWake(%s): the pool refused the consumer", test.name)
		}
		g := pool.Group()
		for p := 0; p < test.producers; p++ {
			g.Go(ctx, func(ctx context.Context) error { return r.produce(ctx, p, test.iters) })
		}
		err := g.Wait(ctx)
		close(r.stop)
		<-consumed
		if err != nil {
			t.Errorf("TestSendQueueWake(%s): %s", test.name, err)
		}
	}
}

// parkOnce is Session.park's hand-shake with a random deadline: wait for w's token or the deadline, then cancel and,
// when the queue already decided, wait for the token cancel promises. It reports whether the item was queued, or an
// error when a token arrived while w.res still said putUnknown (a token sent to a waiter it did not belong to).
func parkOnce(q *sendQueue, w *waiter, d time.Duration) (bool, error) {
	t := time.NewTimer(d)
	defer t.Stop()
	select {
	case <-w.ready:
		if w.res == putUnknown {
			return false, fmt.Errorf("token received with res putUnknown")
		}
		return w.res == putQueued, nil
	case <-t.C:
	}
	switch q.cancel(w) {
	case putQueued:
		<-w.ready
		return true, nil
	case putClosed:
		<-w.ready
		return false, nil
	}
	return false, nil
}

// TestSendQueueGrantCancel hammers take's hand-off, whose tokens go out after it released the queue's lock, against
// parked senders whose deadline fires at random moments around it. Senders recycle their waiters through waiters as
// enqueue does, so a token sent to a waiter after its sender returned would reach a later park of it: that shows as a
// token with no result, and a token lost under a race shows as a sender that never returns (the row's deadline). Every
// item a sender saw queued must be taken.
func TestSendQueueGrantCancel(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name    string
		senders int
		iters   int
	}{
		{name: "Success: two senders park and cancel around every hand-off", senders: 2, iters: 2000},
		{name: "Success: eight senders park and cancel around every hand-off", senders: 8, iters: 800},
	}

	for _, test := range tests {
		ctx := t.Context()
		q := newSendQueue()
		// A full data lane before the senders start, and small batches, keep them parking.
		for i := 0; i < sendQueueCap; i++ {
			q.tryPut(qItem("d", i), false)
		}
		var queued, taken, parked atomic.Int64
		var draining atomic.Bool
		queued.Store(sendQueueCap)
		stop := make(chan struct{})
		consumed := make(chan struct{})
		pool := context.Pool(ctx)
		if !pool.Submit(ctx, func() {
			defer close(consumed)
			dst := make([]sendItem, 2)
			for {
				select {
				case <-stop:
					return
				default:
				}
				// Take only while a sender waits, so every take hands off, until the senders are done.
				q.mu.Lock()
				waiting := len(q.dataWait) > 0
				q.mu.Unlock()
				if !waiting && !draining.Load() {
					runtime.Gosched()
					continue
				}
				n := q.take(dst)
				clear(dst[:n])
				taken.Add(int64(n))
				if n == 0 {
					runtime.Gosched()
				}
			}
		}) {
			t.Fatalf("TestSendQueueGrantCancel(%s): the pool refused the consumer", test.name)
		}
		g := pool.Group()
		for s := 0; s < test.senders; s++ {
			g.Go(ctx, func(ctx context.Context) error {
				rng := rand.New(rand.NewSource(int64(s)))
				for i := 0; i < test.iters; i++ {
					// 0-byte items, so only the item cap binds: a small cap keeps senders parking.
					res, w := q.put(ctx, qItem("d", i), false)
					switch res {
					case putQueued:
						queued.Add(1)
						continue
					case putClosed:
						return fmt.Errorf("sender %d: queue closed", s)
					}
					parked.Add(1)
					ok, err := parkOnce(q, w, time.Duration(rng.Intn(50))*time.Microsecond)
					waiters.Put(ctx, w)
					if err != nil {
						return fmt.Errorf("sender %d iteration %d: %w", s, i, err)
					}
					if ok {
						queued.Add(1)
					}
				}
				return nil
			})
		}
		done := make(chan error, 1)
		if !pool.Submit(ctx, func() { done <- g.Wait(ctx) }) {
			t.Fatalf("TestSendQueueGrantCancel(%s): the pool refused the waiter", test.name)
		}
		var err error
		select {
		case err = <-done:
		case <-time.After(wakeDeadline * 4):
			err = fmt.Errorf("senders did not finish within %s: a parked sender never got its token", wakeDeadline*4)
		}
		draining.Store(true)
		if err == nil {
			end := time.Now().Add(wakeDeadline)
			for taken.Load() < queued.Load() && time.Now().Before(end) {
				runtime.Gosched()
			}
			if q, tk := queued.Load(), taken.Load(); q != tk {
				err = fmt.Errorf("%d items queued, %d taken", q, tk)
			}
		}
		// Most puts find the lane full; a run where none parked tested nothing.
		if err == nil && parked.Load() < int64(test.senders*test.iters/2) {
			err = fmt.Errorf("only %d of %d puts parked", parked.Load(), test.senders*test.iters)
		}
		close(stop)
		<-consumed
		if err != nil {
			t.Errorf("TestSendQueueGrantCancel(%s): %s", test.name, err)
		}
	}
}

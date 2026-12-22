package yamux

import (
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/gostdlib/base/context"
	"github.com/gostdlib/base/values/sizes"
	"github.com/kylelemons/godebug/pretty"

	"github.com/johnsiilver/splat/transport"
)

// qItem is a queue item tagged by kind and number: kind "c" is a control frame (a window update header), "d" data. Its
// wire is 0, so the data lane's byte budget never binds it: only the item cap does.
func qItem(kind string, n int) sendItem {
	return qSized(kind, n, 0)
}

// qSized is qItem with wire bytes on the wire.
func qSized(kind string, n, wire int) sendItem {
	typ := typeData
	if kind == "c" {
		typ = typeWindowUpdate
	}
	return sendItem{hdr: encode(typ, 0, uint32(n), 0), wire: wire}
}

// qTag is the tag qItem gave it.
func qTag(it sendItem) string {
	kind := "d"
	if it.hdr.MsgType() == typeWindowUpdate {
		kind = "c"
	}
	return kind + strconv.Itoa(int(it.hdr.StreamID()))
}

// qTrace records what a TestSendQueue row observes.
type qTrace struct {
	ctx context.Context
	q   *sendQueue
	out []string
}

// fill queues n items of kind, numbered from 0, with tryPut; every one must be queued.
func (r *qTrace) fill(kind string, n int) {
	r.fillSized(kind, n, 0)
}

// fillSized is fill with items of wire bytes.
func (r *qTrace) fillSized(kind string, n, wire int) {
	for i := 0; i < n; i++ {
		if res := r.q.tryPut(qSized(kind, i, wire), kind == "c"); res != putQueued {
			r.out = append(r.out, "fill "+kind+strconv.Itoa(i)+": not queued")
		}
	}
}

// try queues a data item of wire bytes with tryPut and records whether it was queued.
func (r *qTrace) try(n, wire int) {
	res := map[putResult]string{putQueued: "queued", putFull: "full", putClosed: "closed"}[r.q.tryPut(qSized("d", n, wire), false)]
	r.out = append(r.out, "try d"+strconv.Itoa(n)+" "+res)
}

// park puts an item that must find its lane full and returns its waiter.
func (r *qTrace) park(kind string, n int) *waiter {
	return r.parkSized(kind, n, 0)
}

// parkSized is park with an item of wire bytes.
func (r *qTrace) parkSized(kind string, n, wire int) *waiter {
	res, w := r.q.put(r.ctx, qSized(kind, n, wire), kind == "c")
	if res != putFull {
		r.out = append(r.out, "park "+kind+strconv.Itoa(n)+": not parked")
		return &waiter{ready: make(chan struct{}, 1)}
	}
	return w
}

// take takes up to n items and records them.
func (r *qTrace) take(n int) {
	dst := make([]sendItem, n)
	got := r.q.take(dst)
	tags := make([]string, got)
	for i := range got {
		tags[i] = qTag(dst[i])
	}
	r.out = append(r.out, "took "+strings.Join(tags, " "))
}

// takeAll takes batches of maxCoalesce until the queue is empty and records every item taken, in order, on one line.
func (r *qTrace) takeAll() {
	var tags []string
	dst := make([]sendItem, maxCoalesce)
	for got := r.q.take(dst); got > 0; got = r.q.take(dst) {
		for i := range got {
			tags = append(tags, qTag(dst[i]))
		}
	}
	r.out = append(r.out, "took all "+strings.Join(tags, " "))
}

// bytes records the data lane's byte count.
func (r *qTrace) bytes() {
	r.q.mu.Lock()
	defer r.q.mu.Unlock()
	r.out = append(r.out, "bytes "+strconv.Itoa(r.q.bytes))
}

// limit sets the data lane's byte budget and records it.
func (r *qTrace) limit(n int) {
	r.q.setLimit(n)
	r.out = append(r.out, "limit "+strconv.Itoa(r.q.budget()))
}

// lens records how many items each lane holds and how many senders each wait list holds.
func (r *qTrace) lens() {
	r.q.mu.Lock()
	defer r.q.mu.Unlock()
	r.out = append(r.out, lensLine(len(r.q.items), len(r.q.ctrl), len(r.q.dataWait), len(r.q.ctrlWait)))
}

// lensLine is the line qTrace.lens records for these lane lengths and wait-list lengths.
func lensLine(data, ctrl, dataWait, ctrlWait int) string {
	return "data " + strconv.Itoa(data) + " ctrl " + strconv.Itoa(ctrl) + " waiting " + strconv.Itoa(dataWait) + "/" + strconv.Itoa(ctrlWait)
}

// state records a waiter's result, its pending tokens and whether it still holds an item.
func (r *qTrace) state(name string, w *waiter) {
	r.q.mu.Lock()
	defer r.q.mu.Unlock()
	res := map[putResult]string{putUnknown: "waiting", putQueued: "queued", putClosed: "closed"}[w.res]
	r.out = append(r.out, name+" "+res+" tokens "+strconv.Itoa(len(w.ready))+" holds "+strconv.FormatBool(w.it.hdr != header{}))
}

// cancel cancels w and records the result.
func (r *qTrace) cancel(name string, w *waiter) {
	res := map[putResult]string{putUnknown: "unknown", putQueued: "queued", putClosed: "closed"}[r.q.cancel(w)]
	r.out = append(r.out, "cancel "+name+" "+res)
}

// seq is the tags kind+from .. kind+to.
func seq(kind string, from, to int) string {
	tags := make([]string, 0, to-from+1)
	for i := from; i <= to; i++ {
		tags = append(tags, kind+strconv.Itoa(i))
	}
	return strings.Join(tags, " ")
}

// TestSendQueue drives a sendQueue directly: the hand-off of freed slots to parked senders in arrival order, the data
// lane's item cap and byte budget (fixed, and moved up and down as the send loop does with setLimit), no barging past
// a parked sender, the control lane and its share of a batch, cancel before and after a hand-off, and close. Each row runs under a bound,
// so a take that blocks under the queue's lock (a waiter with no room for its token) fails the row rather than hanging.
func TestSendQueue(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name string
		run  func(r *qTrace)
		want []string
	}{
		{
			name: "Success: parked data senders get freed slots in arrival order, and the hand-off never takes the data lane past its item cap, which binds 0-byte items the byte budget never would",
			run: func(r *qTrace) {
				r.fill("d", sendQueueCap)
				w1, w2, w3 := r.park("d", 100), r.park("d", 101), r.park("d", 102)
				r.take(2)
				r.state("d100", w1)
				r.state("d101", w2)
				r.state("d102", w3)
				r.lens()
				r.take(sendQueueCap)
			},
			want: []string{
				"took d0 d1",
				"d100 queued tokens 1 holds false",
				"d101 queued tokens 1 holds false",
				"d102 waiting tokens 0 holds true",
				lensLine(sendQueueCap, 0, 1, 0),
				"took " + seq("d", 2, 63) + " d100 d101",
			},
		},
		{
			name: "Success: the data lane takes 64 KiB items up to its byte budget and refuses the next one, though far below its item cap",
			run: func(r *qTrace) {
				r.fillSized("d", sendQueueBytes/(64*sizes.KiB), 64*sizes.KiB)
				r.bytes()
				r.try(100, 64*sizes.KiB)
				r.try(101, 1)
				r.lens()
			},
			want: []string{
				"bytes " + strconv.Itoa(sendQueueBytes),
				"try d100 full",
				"try d101 full",
				lensLine(sendQueueBytes/(64*sizes.KiB), 0, 0, 0),
			},
		},
		{
			name: "Success: an item larger than the whole byte budget enters an empty data lane alone, and nothing but a marker joins it",
			run: func(r *qTrace) {
				r.try(100, sendQueueBytes+1)
				r.try(101, 1)
				r.q.putRelease(r.ctx, transport.Vec{})
				r.bytes()
				r.lens()
			},
			want: []string{
				"try d100 queued",
				"try d101 full",
				"bytes " + strconv.Itoa(sendQueueBytes+1),
				lensLine(2, 0, 0, 0),
			},
		},
		{
			name: "Success: an item larger than the whole byte budget finds no room in a non-empty data lane",
			run: func(r *qTrace) {
				r.try(100, 1)
				r.try(101, sendQueueBytes+1)
				r.lens()
			},
			want: []string{
				"try d100 queued",
				"try d101 full",
				lensLine(1, 0, 0, 0),
			},
		},
		{
			name: "Success: a small data item that would fit by bytes parks behind a parked large one, and take hands them room in arrival order",
			run: func(r *qTrace) {
				r.fillSized("d", 7, 64*sizes.KiB)
				wBig := r.parkSized("d", 100, 64*sizes.KiB+1)
				r.try(101, headerSize)
				wSmall := r.parkSized("d", 102, headerSize)
				r.lens()
				r.take(1)
				r.state("d100", wBig)
				r.state("d102", wSmall)
				r.bytes()
				r.takeAll()
			},
			want: []string{
				"try d101 full",
				lensLine(7, 0, 2, 0),
				"took d0",
				"d100 queued tokens 1 holds false",
				"d102 queued tokens 1 holds false",
				"bytes " + strconv.Itoa(7*64*sizes.KiB+1+headerSize),
				"took all " + seq("d", 1, 6) + " d100 d102",
			},
		},
		{
			name: "Success: the hand-off stops at a head waiter that does not fit and never serves the smaller waiter behind it",
			run: func(r *qTrace) {
				r.fillSized("d", 8, 64*sizes.KiB)
				wBig := r.parkSized("d", 100, 128*sizes.KiB)
				wSmall := r.parkSized("d", 101, headerSize)
				r.take(1)
				r.state("d100", wBig)
				r.state("d101", wSmall)
				r.take(1)
				r.state("d100", wBig)
				r.state("d101", wSmall)
				r.bytes()
				r.lens()
			},
			want: []string{
				"took d0",
				"d100 waiting tokens 0 holds true",
				"d101 waiting tokens 0 holds true",
				"took d1",
				"d100 queued tokens 1 holds false",
				"d101 waiting tokens 0 holds true",
				"bytes " + strconv.Itoa(sendQueueBytes),
				lensLine(7, 0, 1, 0),
			},
		},
		{
			name: "Success: under a reduced byte budget the data lane admits items up to it and parks the next, and the hand-off at take stays within it",
			run: func(r *qTrace) {
				r.limit(96 * sizes.KiB)
				r.fillSized("d", 6, 16*sizes.KiB)
				r.try(100, 1)
				w := r.parkSized("d", 101, 16*sizes.KiB)
				w2 := r.parkSized("d", 102, 16*sizes.KiB)
				r.take(1)
				r.state("d101", w)
				r.state("d102", w2)
				r.bytes()
				r.lens()
			},
			want: []string{
				"limit " + strconv.Itoa(96*sizes.KiB),
				"try d100 full",
				"took d0",
				"d101 queued tokens 1 holds false",
				"d102 waiting tokens 0 holds true",
				"bytes " + strconv.Itoa(96*sizes.KiB),
				lensLine(6, 0, 1, 0),
			},
		},
		{
			name: "Success: shrinking the byte budget below the data lane's contents evicts nothing, and admission resumes only once the lane drained below it (a take carries at most maxBatchBytes)",
			run: func(r *qTrace) {
				r.fillSized("d", 8, 64*sizes.KiB)
				r.limit(128 * sizes.KiB)
				r.bytes()
				r.lens()
				r.try(100, 1)
				r.take(4)
				r.take(2)
				r.try(101, 1)
				r.take(1)
				r.try(102, 64*sizes.KiB)
				r.try(103, 1)
				r.bytes()
			},
			want: []string{
				"limit " + strconv.Itoa(128*sizes.KiB),
				"bytes " + strconv.Itoa(sendQueueBytes),
				lensLine(8, 0, 0, 0),
				"try d100 full",
				"took " + seq("d", 0, 3),
				"took d4 d5",
				"try d101 full",
				"took d6",
				"try d102 queued",
				"try d103 full",
				"bytes " + strconv.Itoa(128*sizes.KiB),
			},
		},
		{
			name: "Success: growing the byte budget lets the parked senders in at the next take in arrival order, and a later sender does not barge in before that take",
			run: func(r *qTrace) {
				r.limit(128 * sizes.KiB)
				r.fillSized("d", 2, 64*sizes.KiB)
				w1, w2, w3 := r.parkSized("d", 100, 64*sizes.KiB), r.parkSized("d", 101, 64*sizes.KiB), r.parkSized("d", 102, 64*sizes.KiB)
				r.limit(sendQueueBytes)
				r.state("d100", w1)
				r.try(103, 1)
				r.take(1)
				r.state("d100", w1)
				r.state("d101", w2)
				r.state("d102", w3)
				r.try(104, 1)
				r.bytes()
				r.takeAll()
			},
			want: []string{
				"limit " + strconv.Itoa(128*sizes.KiB),
				"limit " + strconv.Itoa(sendQueueBytes),
				"d100 waiting tokens 0 holds true",
				"try d103 full",
				"took d0",
				"d100 queued tokens 1 holds false",
				"d101 queued tokens 1 holds false",
				"d102 queued tokens 1 holds false",
				"try d104 queued",
				"bytes " + strconv.Itoa(4*64*sizes.KiB+1),
				"took all d1 d100 d101 d102 d104",
			},
		},
		{
			name: "Success: an item larger than the smallest byte budget still enters an empty data lane alone",
			run: func(r *qTrace) {
				r.limit(64 * sizes.KiB)
				r.try(100, 300*sizes.KiB)
				r.try(101, 1)
				r.bytes()
				r.lens()
			},
			want: []string{
				"limit " + strconv.Itoa(64*sizes.KiB),
				"try d100 queued",
				"try d101 full",
				"bytes " + strconv.Itoa(300*sizes.KiB),
				lensLine(1, 0, 0, 0),
			},
		},
		{
			name: "Success: a control frame skips a full data lane and leads the next batch",
			run: func(r *qTrace) {
				r.fill("d", sendQueueCap)
				r.fill("c", 1)
				r.take(maxCoalesce)
			},
			want: []string{"took c0 " + seq("d", 0, maxCoalesce-2)},
		},
		{
			name: "Success: control frames take at most half a batch while data is queued, and the whole batch when none is",
			run: func(r *qTrace) {
				r.fill("c", ctrlQueueCap)
				r.fill("d", 30)
				r.take(maxCoalesce)
				r.take(maxCoalesce)
				r.take(maxCoalesce)
				r.fill("c", ctrlQueueCap)
				r.take(maxCoalesce)
			},
			want: []string{
				"took " + seq("c", 0, maxCoalesce/2-1) + " " + seq("d", 0, maxCoalesce/2-1),
				"took " + seq("c", maxCoalesce/2, ctrlQueueCap-1) + " " + seq("d", maxCoalesce/2, 29),
				"took ",
				"took " + seq("c", 0, ctrlQueueCap-1),
			},
		},
		{
			name: "Success: a control sender parks on a full control lane, not behind data, and take hands it a control slot",
			run: func(r *qTrace) {
				r.fill("d", sendQueueCap)
				r.fill("c", ctrlQueueCap)
				w := r.park("c", 99)
				r.lens()
				r.take(maxCoalesce)
				r.state("c99", w)
				r.lens()
			},
			want: []string{
				lensLine(sendQueueCap, ctrlQueueCap, 0, 1),
				"took " + seq("c", 0, maxCoalesce/2-1) + " " + seq("d", 0, maxCoalesce/2-1),
				"c99 queued tokens 1 holds false",
				lensLine(sendQueueCap-maxCoalesce/2, ctrlQueueCap-maxCoalesce/2+1, 0, 0),
			},
		},
		{
			name: "Success: cancel before the hand-off takes the sender off its list with no token, clears its item and reports putUnknown",
			run: func(r *qTrace) {
				r.fill("d", sendQueueCap)
				w1, w2 := r.park("d", 100), r.park("d", 101)
				r.cancel("d100", w1)
				r.state("d100", w1)
				r.take(1)
				r.state("d101", w2)
				r.lens()
			},
			want: []string{
				"cancel d100 unknown",
				"d100 waiting tokens 0 holds false",
				"took d0",
				"d101 queued tokens 1 holds false",
				lensLine(sendQueueCap, 0, 0, 0),
			},
		},
		{
			name: "Success: cancel after the hand-off reports putQueued with the hand-off's token pending",
			run: func(r *qTrace) {
				r.fill("d", sendQueueCap)
				w := r.park("d", 100)
				r.take(1)
				r.cancel("d100", w)
				r.state("d100", w)
			},
			want: []string{
				"took d0",
				"cancel d100 queued",
				"d100 queued tokens 1 holds false",
			},
		},
		{
			name: "Success: close refuses every parked sender of both lanes with putClosed and a token, clears their items, and refuses later puts",
			run: func(r *qTrace) {
				r.fill("d", sendQueueCap)
				r.fill("c", ctrlQueueCap)
				wd, wc := r.park("d", 100), r.park("c", 100)
				r.q.close()
				r.state("d100", wd)
				r.state("c100", wc)
				r.cancel("d100", wd)
				r.lens()
				res, w := r.q.put(r.ctx, qItem("d", 200), false)
				r.out = append(r.out, "put after close: closed "+strconv.FormatBool(res == putClosed && w == nil))
			},
			want: []string{
				"d100 closed tokens 1 holds false",
				"c100 closed tokens 1 holds false",
				"cancel d100 closed",
				lensLine(sendQueueCap, ctrlQueueCap, 0, 0),
				"put after close: closed true",
			},
		},
		{
			name: "Success: drainAll empties both lanes, zeroes the data lane's bytes and refuses parked senders",
			run: func(r *qTrace) {
				r.fillSized("d", sendQueueCap, 1)
				r.fill("c", 3)
				w := r.park("d", 100)
				r.q.drainAll(r.ctx)
				r.state("d100", w)
				r.lens()
				r.bytes()
			},
			want: []string{
				"d100 closed tokens 1 holds false",
				lensLine(0, 0, 0, 0),
				"bytes 0",
			},
		},
	}

	for _, test := range tests {
		r := &qTrace{ctx: t.Context(), q: newSendQueue()}
		done := make(chan struct{})
		context.Pool(t.Context()).Submit(t.Context(), func() {
			defer close(done)
			test.run(r)
		})
		select {
		case <-done:
		case <-time.After(5 * time.Second):
			t.Errorf("TestSendQueue(%s): the row did not finish within 5s (take or close blocked under the queue's lock)", test.name)
			continue
		}
		if diff := pretty.Compare(test.want, r.out); diff != "" {
			t.Errorf("TestSendQueue(%s): trace -want +got:\n%s", test.name, diff)
		}
	}
}

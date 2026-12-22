package yamux

import (
	"fmt"
	"math"
	"math/rand"
	"slices"
	"testing"

	"github.com/gostdlib/base/values/sizes"
	"github.com/kylelemons/godebug/pretty"

	"github.com/johnsiilver/splat/transport"
)

// The rows of F1 (a per-stream quantum in the send queue): a stream's small message rides the sparse lane while the
// stream has nothing charged outside it and its run holds fewer than flowQuantum items, so the OpenAck (or a reply)
// of a quiet stream and the pong behind it both leave in the next batch, not behind a flood. sparseCap counts streams
// (V1), so one stream's run never costs another stream its slot.

// takeFor takes k batches and returns stream sid's DATA lengths in wire order, re-queuing the bulk.
func (r *sparseRig) takeFor(sid uint32, k int) []int {
	var got []int
	for i := 0; i < k; i++ {
		b := r.take()
		got = append(got, seqOf(b, sid)...)
		r.requeueBulk(b)
	}
	return got
}

// takeUntil takes batches until one carries stream sid's DATA frame of n bytes (at most k batches), re-queuing the
// bulk.
func (r *sparseRig) takeUntil(sid uint32, n, k int) bool {
	for i := 0; i < k; i++ {
		b := r.take()
		r.requeueBulk(b)
		if slices.Contains(seqOf(b, sid), n) {
			return true
		}
	}
	return false
}

// TestSparseQuantum: which of a quiet stream's items ride the next batch behind a flood.
func TestSparseQuantum(t *testing.T) {
	t.Parallel()

	const s = 4001
	tests := []struct {
		name  string
		bulk  int
		setup func(t *testing.T, r *sparseRig)
		want  []int
	}{
		{
			name:  "Success: an idle stream's OpenAck and the ordinary-path pong queued behind it both ride the next batch",
			bulk:  80,
			setup: func(t *testing.T, r *sparseRig) { r.whole(s, 152); r.whole(s, 104) },
			want:  []int{152, 104},
		},
		{
			name:  "Success: a reply queued while its stream's pong front waits in the sparse lane rides the same batch, behind it",
			bulk:  80,
			setup: func(t *testing.T, r *sparseRig) { r.front(s, 52); r.whole(s, 152) },
			want:  []int{52, 152},
		},
		{
			name: "Success: a reply queued in the batch right after its stream's ordinary-path pong was taken rides the next batch",
			bulk: 80,
			setup: func(t *testing.T, r *sparseRig) {
				r.whole(s, 104)
				r.requeueBulk(r.take())
				r.whole(s, 152)
			},
			want: []int{152},
		},
		{
			name: "Success: a small DATA frame queued behind its stream's queued SYN rides the next batch, behind the SYN",
			bulk: 80,
			setup: func(t *testing.T, r *sparseRig) {
				r.put(encode(typeWindowUpdate, flagSYN, s, 0), 0)
				r.whole(s, 100)
				r.whole(s, 104)
			},
			want: []int{0, 100, 104},
		},
		{
			name:  "Success: a third small message of one run goes to the data lane",
			bulk:  80,
			setup: func(t *testing.T, r *sparseRig) { r.whole(s, 100); r.whole(s, 104); r.whole(s, 108) },
			want:  []int{100, 104},
		},
		{
			name: "Success: a small message right after a unit whose frames waited in the data wait list goes to the data lane",
			bulk: 80,
			setup: func(t *testing.T, r *sparseRig) {
				r.piece(s, 40, false)
				r.piece(s, 20000, true)
				r.takeUntil(s, 20000, 200)
				r.whole(s, 100)
			},
			want: nil,
		},
		{
			name: "Success: a small message right after a unit whose frames were queued in the data lane goes to the data lane",
			bulk: 4,
			setup: func(t *testing.T, r *sparseRig) {
				r.piece(s, 40, false)
				r.piece(s, 20000, true)
				r.takeUntil(s, 20000, 200)
				r.whole(s, 100)
			},
			want: nil,
		},
		{
			name: "Success: a stream whose run is full rides the sparse lane again once idle for two batches",
			bulk: 80,
			setup: func(t *testing.T, r *sparseRig) {
				r.whole(s, 100)
				r.whole(s, 104)
				r.takeFor(s, 3)
				r.whole(s, 108)
			},
			want: []int{108},
		},
		{
			name: "Success: after a full run and two idle batches the stream has a whole new run: two ride, the third does not",
			bulk: 80,
			setup: func(t *testing.T, r *sparseRig) {
				r.whole(s, 100)
				r.whole(s, 104)
				r.takeFor(s, 3)
				r.whole(s, 108)
				r.whole(s, 112)
				r.whole(s, 116)
			},
			want: []int{108, 112},
		},
		{
			name: "Success: a message charged while the stream's data item waited more than two batches starts no new run",
			bulk: 80,
			setup: func(t *testing.T, r *sparseRig) {
				r.whole(s, 100)
				r.whole(s, 104)
				r.whole(s, 108)
				r.takeFor(s, 3)
				r.whole(s, 112)
				if !r.takeUntil(s, 112, 400) {
					t.Fatalf("TestSparseQuantum: 112 never taken")
				}
				r.whole(s, 116)
			},
			want: nil,
		},
		{
			name: "Success: a stream whose unit went through the data lane rides the sparse lane again once idle",
			bulk: 4,
			setup: func(t *testing.T, r *sparseRig) {
				r.piece(s, 20000, true)
				if !r.takeUntil(s, 20000, 400) {
					t.Fatalf("TestSparseQuantum: 20000 never taken")
				}
				r.takeFor(s, 3)
				r.whole(s, 100)
			},
			want: []int{100},
		},
		{
			name: "Success: a stream whose parked frame was cancelled rides the sparse lane again",
			bulk: 80,
			setup: func(t *testing.T, r *sparseRig) {
				it := r.item(dataHdr(s, 20000), 20000)
				it.small, it.end = false, true
				res, w := r.q.put(r.ctx, it, false)
				if res != putFull || r.q.cancel(w) != putUnknown {
					t.Fatalf("TestSparseQuantum: the frame did not park and cancel (res %v)", res)
				}
				r.whole(s, 100)
			},
			want: []int{100},
		},
		{
			name: "Success: a parked frame that was cancelled does not count toward its stream's run",
			bulk: 80,
			setup: func(t *testing.T, r *sparseRig) {
				// The pong is taken: the stream is busy for two batches with one item in its run.
				r.whole(s, 104)
				r.requeueBulk(r.take())
				it := r.item(dataHdr(s, 20000), 20000)
				it.small, it.end = false, true
				res, w := r.q.put(r.ctx, it, false)
				if res != putFull || r.q.cancel(w) != putUnknown {
					t.Fatalf("TestSparseQuantum: the frame did not park and cancel (res %v)", res)
				}
				// The run holds the pong alone, so the reply is the run's second item and rides the sparse lane.
				r.whole(s, 152)
			},
			want: []int{152},
		},
		{
			name: "Success: an idle stream's OpenAck rides the next batch while two other streams each have two small messages queued",
			bulk: 80,
			setup: func(t *testing.T, r *sparseRig) {
				r.whole(5001, 100)
				r.whole(5001, 104)
				r.whole(5003, 100)
				r.whole(5003, 104)
				r.whole(s, 152)
			},
			want: []int{152},
		},
		{
			name: "Success: an idle stream's OpenAck and pong ride the next batch while two other streams each have two small messages queued",
			bulk: 80,
			setup: func(t *testing.T, r *sparseRig) {
				r.whole(5001, 100)
				r.whole(5001, 104)
				r.whole(5003, 100)
				r.whole(5003, 104)
				r.whole(s, 152)
				r.whole(s, 104)
			},
			want: []int{152, 104},
		},
		{
			name: "Success: an idle stream's OpenAck and pong ride the next batch behind three other streams' small messages",
			bulk: 80,
			setup: func(t *testing.T, r *sparseRig) {
				for i := uint32(0); i < 3; i++ {
					r.whole(5001+2*i, 100)
				}
				r.whole(s, 152)
				r.whole(s, 104)
			},
			want: []int{152, 104},
		},
		{
			name: "Success: an idle stream's OpenAck goes to the data lane when four other streams have small messages in the sparse lane",
			bulk: 80,
			setup: func(t *testing.T, r *sparseRig) {
				for i := uint32(0); i < 4; i++ {
					r.whole(5001+2*i, 100)
				}
				r.whole(s, 152)
			},
			want: nil,
		},
		{
			name: "Success: the streams a batch took from the sparse lane free their slots for the next batch",
			bulk: 80,
			setup: func(t *testing.T, r *sparseRig) {
				for i := uint32(0); i < 4; i++ {
					r.whole(5001+2*i, 100)
				}
				r.requeueBulk(r.take())
				r.whole(s, 152)
			},
			want: []int{152},
		},
		{
			name:  "Success: an idle stream's queued OpenAck and its pong front both ride the next batch",
			bulk:  80,
			setup: func(t *testing.T, r *sparseRig) { r.whole(s, 104); r.mustFront(t, s, 52) },
			want:  []int{104, 52},
		},
		{
			name: "Success: a pong front rides the next batch with the sparse lane full of other idle streams",
			bulk: 80,
			setup: func(t *testing.T, r *sparseRig) {
				for i := 0; i < sparseCap; i++ {
					r.whole(uint32(5001+2*i), 100)
				}
				r.mustFront(t, s, 52)
			},
			want: []int{52},
		},
		{
			name: "Success: a pong front queued behind a reply larger than sparseMax (in the data lane) rides the next batch",
			bulk: 80,
			setup: func(t *testing.T, r *sparseRig) {
				r.piece(s, 40, false)
				r.piece(s, 20000, true)
				r.mustFront(t, s, 52)
			},
			want: []int{52},
		},
		{
			name: "Success: a pong front never passes its stream's queued SYN",
			bulk: 80,
			setup: func(t *testing.T, r *sparseRig) {
				r.put(encode(typeWindowUpdate, flagSYN, s, 0), 0)
				r.mustFront(t, s, 52)
			},
			want: []int{0, 52},
		},
	}
	for _, test := range tests {
		r := oldRig(t.Context(), test.bulk)
		test.setup(t, r)
		b := r.take()
		if diff := pretty.Compare(test.want, seqOf(b, s)); diff != "" {
			t.Errorf("TestSparseQuantum(%s): stream items in the next batch -want +got:\n%s", test.name, diff)
		}
	}
}

// mustFront queues sid's front item of n bytes and fails the test when putFront refuses it.
func (r *sparseRig) mustFront(t *testing.T, sid uint32, n int) {
	t.Helper()
	if !r.front(sid, n) {
		t.Fatalf("%s: putFront(%d, %d) refused", t.Name(), sid, n)
	}
}

// TestSparseQuantumOrder: a stream's items leave in the order it queued them, whichever lane each rides, also when
// its run still has room for a sparse ride.
func TestSparseQuantumOrder(t *testing.T) {
	t.Parallel()

	const s = 4001
	tests := []struct {
		name  string
		setup func(r *sparseRig)
		want  []int
	}{
		{
			name: "Success: two sparse rides, then a unit and a small message in the data lane keep their order",
			setup: func(r *sparseRig) {
				r.whole(s, 100)
				r.whole(s, 104)
				r.piece(s, 20000, true)
				r.whole(s, 60)
			},
			want: []int{100, 104, 20000, 60},
		},
		{
			name: "Success: a small message behind its stream's unit in the data lane never passes it, with room in its run",
			setup: func(r *sparseRig) {
				r.piece(s, 20000, true)
				r.whole(s, 60)
			},
			want: []int{20000, 60},
		},
	}
	for _, test := range tests {
		r := oldRig(t.Context(), 40)
		test.setup(r)
		if diff := pretty.Compare(test.want, r.takeFor(s, 200)); diff != "" {
			t.Errorf("TestSparseQuantumOrder(%s): stream %d frame order -want +got:\n%s", test.name, s, diff)
		}
	}
}

// TestSparseQuantumPaced: n streams each send burst small messages every third batch behind a flood, and every round
// a fresh stream queues its OpenAck and the ordinary-path pong behind it (after the paced streams, in the same batch).
// Counts the rounds in which both ride the next batch (fable's saturation shapes).
func TestSparseQuantumPaced(t *testing.T) {
	t.Parallel()

	const rounds = 300
	tests := []struct {
		name  string
		burst int
		n     int
	}{
		{name: "Success: beside 6 streams sending 2 small messages every third batch, the OpenAck and pong ride the next batch", burst: 2, n: 6},
		{name: "Success: beside 9 streams sending 2 small messages every third batch, the OpenAck and pong ride the next batch", burst: 2, n: 9},
		{name: "Success: beside 9 streams sending 1 small message every third batch, the OpenAck and pong ride the next batch", burst: 1, n: 9},
	}
	for _, test := range tests {
		r := oldRig(t.Context(), 80)
		pairs := 0
		for k := 0; k < rounds; k++ {
			for i := 0; i < test.n; i++ {
				if (k+i)%3 == 0 {
					for b := 0; b < test.burst; b++ {
						r.whole(uint32(50001+2*i), 200+b)
					}
				}
			}
			v := uint32(70001 + 2*k)
			r.whole(v, 152)
			r.whole(v, 104)
			b := r.take()
			if slices.Equal(seqOf(b, v), []int{152, 104}) {
				pairs++
			}
			r.requeueBulk(b)
		}
		if pairs != rounds {
			t.Errorf("TestSparseQuantumPaced(%s): OpenAck and pong in the next batch in %d of %d rounds, want all", test.name, pairs, rounds)
		}
	}
}

// TestChargeSaturates: a stream's run stops counting at math.MaxInt32, so a stream that never idles cannot wrap it.
func TestChargeSaturates(t *testing.T) {
	t.Parallel()

	q := newSendQueue()
	q.seq = 10
	f := &flow{queued: 1, last: 10, run: math.MaxInt32}
	q.charge(f)
	if f.run != math.MaxInt32 {
		t.Errorf("TestChargeSaturates: run = %d, want %d", f.run, math.MaxInt32)
	}
}

// TestTakePartialSparse: a take that does not fit the whole sparse lane (a SYN burst) keeps nsparse the number of
// streams still in the lane. Stream z leaves whole in the partial take (its slot is freed), stream a is split by it (it
// keeps one slot), stream b stays whole. After it exactly two more streams ride, and a's third message goes to the data
// lane.
func TestTakePartialSparse(t *testing.T) {
	t.Parallel()

	r := oldRig(t.Context(), 80)
	// syns fill the batch but for two slots, so the take ends after z's message and a's first one.
	const syns = maxCoalesce - 2
	for i := uint32(0); i < syns; i++ {
		r.put(encode(typeWindowUpdate, flagSYN, 6001+2*i, 0), 0)
	}
	const z, a, b, c, d, e = 70001, 70003, 70005, 70007, 70009, 70011
	r.whole(z, 100)
	r.whole(a, 100)
	r.whole(a, 104)
	r.whole(b, 100)
	r.whole(b, 104)
	first := r.take()
	type firstBatch struct {
		N    int
		Z, A []int
		Bulk bool
	}
	gotFirst := firstBatch{N: len(first), Z: seqOf(first, z), A: seqOf(first, a), Bulk: has(first, 1)}
	if diff := pretty.Compare(firstBatch{N: maxCoalesce, Z: []int{100}, A: []int{100}}, gotFirst); diff != "" {
		t.Fatalf("TestTakePartialSparse: first batch -want +got:\n%s", diff)
	}
	if ns := r.nsparse(); ns != 2 {
		t.Errorf("TestTakePartialSparse: nsparse after the partial take = %d, want 2 (streams a and b)", ns)
	}
	r.whole(c, 100)
	r.whole(d, 100)
	r.whole(e, 100)
	r.whole(a, 108)
	next := r.take()
	want := []struct {
		sid  uint32
		seqs []int
	}{{a, []int{104}}, {b, []int{100, 104}}, {c, []int{100}}, {d, []int{100}}, {e, nil}}
	for _, w := range want {
		if diff := pretty.Compare(w.seqs, seqOf(next, w.sid)); diff != "" {
			t.Errorf("TestTakePartialSparse: stream %d in the batch after the partial take -want +got:\n%s", w.sid, diff)
		}
	}
	if ns := r.nsparse(); ns != 0 {
		t.Errorf("TestTakePartialSparse: nsparse after the lane drained = %d, want 0", ns)
	}
}

// nsparse reads the queue's nsparse under its lock.
func (r *sparseRig) nsparse() int {
	r.q.mu.Lock()
	defer r.q.mu.Unlock()
	return r.q.nsparse
}

// TestTakeDataShare: a full control share and a full non-exempt sparse lane leave the data lane as many frames as a
// 16-slot batch left beside a 4-item lane, so bulk loses at most sparseCap x flowQuantum x sparseMax per batch. pong
// is the slot the send loop fills with a ping or pong before it calls take.
func TestTakeDataShare(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name          string
		ctrl, streams int
		fronts        int
		pong          bool
		want          int
	}{
		{name: "Success: 8 control frames and 4 streams with 2 small messages each leave bulk its 3 frames", ctrl: 8, streams: 4, want: 3},
		{name: "Success: 8 control frames and 4 streams with 2 small messages each behind the send loop's pong slot leave bulk its 3 frames", ctrl: 8, streams: 4, pong: true, want: 3},
		{name: "Success: a full control lane and a full sparse lane behind the pong slot leave bulk its 3 frames", ctrl: ctrlQueueCap, streams: 4, pong: true, want: 3},
		{name: "Success: a front on top of a full control lane and a full sparse lane leaves bulk its 3 frames", ctrl: ctrlQueueCap, streams: 4, fronts: 1, want: 3},
	}
	for _, test := range tests {
		r := oldRig(t.Context(), 80)
		for i := 0; i < test.ctrl; i++ {
			r.put(encode(typeWindowUpdate, 0, uint32(9001+2*i), 1000), 0)
		}
		for c := 0; c < test.streams; c++ {
			r.whole(uint32(6001+2*c), 64)
			r.whole(uint32(6001+2*c), 68)
		}
		for i := 0; i < test.fronts; i++ {
			r.front(uint32(7001+2*i), 44)
		}
		size := maxCoalesce
		if test.pong {
			size--
		}
		dst := make([]sendItem, size)
		got := 0
		for _, it := range dst[:r.q.take(dst)] {
			if it.hdr.MsgType() == typeData && it.hdr.Length() == bulkLen {
				got++
			}
		}
		if got != test.want {
			t.Errorf("TestTakeDataShare(%s): got %d bulk frames in the batch, want %d", test.name, got, test.want)
		}
	}
}

// TestSparseAccounting drives the queue with random small writes, fronts, SYNs, parked and cancelled data frames of
// sizes up to the data lane's whole byte budget, release-only markers, takes of random size (so many takes leave part
// of the sparse lane) and moves of the data lane's byte budget up and down (setLimit, as the send loop does when its
// rate estimate changes), ends with the shutdown drain, and after every step recounts the accounting from the lanes
// (see checkAccounting).
func TestSparseAccounting(t *testing.T) {
	t.Parallel()

	limits := [...]int{sizes.KiB, 64 * sizes.KiB, 128*sizes.KiB + 7, 300 * sizes.KiB, sendQueueBytes}
	for seed := int64(0); seed < 400; seed++ {
		rng := rand.New(rand.NewSource(seed))
		r := newSparseRig(t.Context())
		r.fillBulk(1 + rng.Intn(40))
		var parked []*waiter
		// The fill went in under the full budget, so the check before the first op needs no previous state.
		prev, bad := r.checkAccounting(laneState{}, false)
		if bad != "" {
			t.Fatalf("TestSparseAccounting: seed %d after the fill: %s", seed, bad)
		}
		for op := 0; op < 400; op++ {
			sid := uint32(1001 + 2*rng.Intn(24))
			took := false
			switch k := rng.Intn(11); {
			case k < 4:
				r.whole(sid, 1+rng.Intn(200))
			case k == 4:
				r.front(sid, 44)
			case k == 5:
				if f := r.flows[sid]; f == nil || f.last == 0 {
					r.put(encode(typeWindowUpdate, flagSYN, sid, 0), 0)
				}
			case k == 6:
				n := [...]int{64, 64, bulkLen, 300 * 1024, sendQueueBytes}[rng.Intn(5)]
				it := r.item(dataHdr(sid, n), n)
				it.end = true
				if res, w := r.q.put(r.ctx, it, false); res == putFull {
					parked = append(parked, w)
				}
			case k == 7 && rng.Intn(4) == 0:
				r.q.putRelease(t.Context(), transport.Vec{})
			case k == 7:
				if len(parked) > 0 {
					i := rng.Intn(len(parked))
					r.q.cancel(parked[i])
					parked = append(parked[:i], parked[i+1:]...)
				}
			case k == 10:
				r.q.setLimit(limits[rng.Intn(len(limits))])
			default:
				dst := make([]sendItem, 1+rng.Intn(maxCoalesce))
				r.requeueBulk(dst[:r.q.take(dst)])
				took = true
			}
			if prev, bad = r.checkAccounting(prev, took); bad != "" {
				t.Fatalf("TestSparseAccounting: seed %d op %d: %s", seed, op, bad)
			}
		}
		// The drain leaves flows as they were (the session is gone), so only the lanes are recounted after it.
		r.q.drainAll(t.Context())
		r.q.mu.Lock()
		items, bytes := len(r.q.items), r.q.bytes
		r.q.mu.Unlock()
		if items != 0 || bytes != 0 {
			t.Fatalf("TestSparseAccounting: seed %d: after drainAll the data lane holds %d items and %d bytes, want 0 and 0", seed, items, bytes)
		}
	}
}

// laneState is what checkAccounting saw of the data lane after the previous step: its bytes and how many frames (items
// other than markers) it held.
type laneState struct {
	bytes, frames int
}

// checkAccounting recounts the queue's flow accounting from its lanes and wait list and describes the first mismatch,
// or returns "". prev is what the previous step returned (the zero laneState before the first), took reports whether
// this step was a take. It checks that nsparse is the number of streams with a non-exempt sparse item, that each
// flow.sparse and flow.queued match their items, that the sparse lane stays within sparseCap streams and sparseCap x
// flowQuantum items, that the data lane's bytes are the sum of its items' wire, and the data lane's caps under a
// budget that moves:
//   - it holds at most sendQueueCap frames (markers never wait and may pass it);
//   - with more than one frame it holds at most sendQueueBytes, the most any budget is;
//   - with more than one frame it holds more than its current budget only while it drains after a shrink: an item
//     enters a non-empty lane only within the budget then in force, and setLimit evicts nothing, so a lane over its
//     budget had more than one frame at the previous step and has not grown since (a constant budget makes this the
//     plain "bytes <= budget");
//   - the data wait list is non-empty only while the lane is (the empty-lane rule ignores the budget), and after a
//     take its head does not fit (take hands off under the budget in force, so no waiter is left that fits; one that
//     fits only because the budget grew since waits for the next take, which the non-empty lane guarantees).
//
// It returns the lane's state for the next step.
func (r *sparseRig) checkAccounting(prev laneState, took bool) (laneState, string) {
	q := r.q
	q.mu.Lock()
	defer q.mu.Unlock()
	sparse, queued := map[*flow]int32{}, map[*flow]int32{}
	items := 0
	for _, it := range q.sparse {
		if it.flow != nil && !it.exempt {
			sparse[it.flow]++
			queued[it.flow]++
			items++
		}
	}
	bytes, frames := 0, 0
	for _, it := range q.items {
		bytes += it.wire
		if !it.marker {
			frames++
		}
		if it.flow != nil {
			queued[it.flow]++
		}
	}
	cur := laneState{bytes: bytes, frames: frames}
	if q.bytes != bytes {
		return cur, fmt.Sprintf("data lane bytes = %d, sum of its items' wire = %d", q.bytes, bytes)
	}
	// Markers never wait and may pass both caps; a frame larger than the budget enters only an empty lane, alone.
	if frames > sendQueueCap || (bytes > sendQueueBytes && frames > 1) {
		return cur, fmt.Sprintf("data lane over its caps: %d frames, %d bytes", frames, bytes)
	}
	if frames > 1 && bytes > q.limit && (prev.frames <= 1 || bytes > prev.bytes) {
		return cur, fmt.Sprintf("data lane over its budget %d and not draining: %d frames, %d bytes, after %d frames, %d bytes", q.limit, frames, bytes, prev.frames, prev.bytes)
	}
	if len(q.dataWait) > 0 && len(q.items) == 0 {
		return cur, fmt.Sprintf("%d data senders wait on an empty data lane", len(q.dataWait))
	}
	if took && len(q.dataWait) > 0 && q.dataFits(q.dataWait[0].it.wire) {
		return cur, fmt.Sprintf("after a take the head data waiter (%d bytes) fits the lane (%d items, %d bytes, budget %d)", q.dataWait[0].it.wire, len(q.items), q.bytes, q.limit)
	}
	for _, w := range q.dataWait {
		if w.it.flow != nil {
			queued[w.it.flow]++
		}
	}
	if q.nsparse != len(sparse) {
		return cur, fmt.Sprintf("nsparse = %d, streams with a non-exempt sparse item = %d", q.nsparse, len(sparse))
	}
	if len(sparse) > sparseCap || items > sparseCap*flowQuantum {
		return cur, fmt.Sprintf("sparse lane over its cap: %d streams, %d non-exempt items", len(sparse), items)
	}
	for sid, f := range r.flows {
		if f.sparse != sparse[f] || f.queued != queued[f] {
			return cur, fmt.Sprintf("stream %d: flow sparse=%d queued=%d, recount sparse=%d queued=%d", sid, f.sparse, f.queued, sparse[f], queued[f])
		}
	}
	return cur, ""
}

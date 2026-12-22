package yamux

import (
	"slices"
	"testing"

	"github.com/gostdlib/base/context"
)

// sparseRig drives a sendQueue directly, as the session would: each stream id has its flow state, and every item gets
// the wire length, small mark and SYN mark its producer would set.
type sparseRig struct {
	ctx   context.Context
	q     *sendQueue
	flows map[uint32]*flow
}

func newSparseRig(ctx context.Context) *sparseRig {
	return &sparseRig{ctx: ctx, q: newSendQueue(), flows: map[uint32]*flow{}}
}

// item builds stream sid's frame hdr carrying n body bytes as a whole message (small when it fits directMin).
func (r *sparseRig) item(hdr header, n int) sendItem {
	var f *flow
	if sid := hdr.StreamID(); sid != 0 {
		if f = r.flows[sid]; f == nil {
			f = &flow{}
			r.flows[sid] = f
		}
	}
	return sendItem{hdr: hdr, body: make([]byte, n), wire: headerSize + n, flow: f, small: n <= directMin, syn: isSYN(f, hdr, n)}
}

// put queues hdr's item, parking it when its lane is full; control is decided from the header, as the session does.
func (r *sparseRig) put(hdr header, n int) (putResult, *waiter) {
	return r.q.put(r.ctx, r.item(hdr, n), n == 0 && isCtrl(hdr))
}

// take takes one batch.
func (r *sparseRig) take() []sendItem {
	batch, _, _ := r.takeLanes()
	return batch
}

// takeLanes takes one batch and reports how many of its items came from the sparse lane and from the data lane (take
// drains the sparse lane, so the sparse items are the ones it held).
func (r *sparseRig) takeLanes() (batch []sendItem, sparse, data int) {
	r.q.mu.Lock()
	sparse, ctrl := len(r.q.sparse), len(r.q.ctrl)
	r.q.mu.Unlock()
	dst := make([]sendItem, maxCoalesce)
	batch = dst[:r.q.take(dst)]
	ctrl = min(ctrl, len(batch)-sparse)
	return batch, sparse, len(batch) - ctrl - sparse
}

// fillBulk queues one 64 KiB frame for each of streams bulk streams (odd ids from 1); the ones that find the data lane
// full park.
func (r *sparseRig) fillBulk(streams int) {
	for i := 0; i < streams; i++ {
		r.put(dataHdr(uint32(1+2*i), bulkLen), bulkLen)
	}
}

// requeueBulk queues the next 64 KiB frame of every bulk stream in batch, so the bulk never runs dry.
func (r *sparseRig) requeueBulk(batch []sendItem) {
	for _, it := range batch {
		if it.hdr.MsgType() == typeData && it.hdr.Length() == bulkLen {
			r.put(dataHdr(it.hdr.StreamID(), bulkLen), bulkLen)
		}
	}
}

// bulkLen is a bulk DATA frame's payload: with its header it is one 64 KiB frame on the wire, as MaxMessageSize cuts.
const bulkLen = flood64 - headerSize

func dataHdr(sid uint32, n int) header { return encode(typeData, 0, sid, uint32(n)) }

// has reports whether batch carries an item of stream sid.
func has(batch []sendItem, sid uint32) bool {
	for _, it := range batch {
		if it.hdr.StreamID() == sid {
			return true
		}
	}
	return false
}

// TestSparseSYNOrder: a new stream's SYN and its first DATA frame, queued behind a busy control lane: the DATA must
// never reach the wire before the SYN (the peer drops DATA for a stream it does not know: silent data loss).
func TestSparseSYNOrder(t *testing.T) {
	t.Parallel()

	r := newSparseRig(t.Context())
	for i := 0; i < ctrlQueueCap-1; i++ {
		r.put(encode(typeWindowUpdate, 0, uint32(101+2*i), 1000), 0)
	}
	r.put(encode(typeWindowUpdate, flagSYN, 9, 0), 0)
	r.put(dataHdr(9, 16), 16)
	var seen []string
	for k := 0; k < 4; k++ {
		for _, it := range r.take() {
			switch {
			case it.hdr.StreamID() != 9:
			case it.hdr.MsgType() == typeData:
				seen = append(seen, "data")
			default:
				seen = append(seen, "syn")
			}
		}
	}
	if len(seen) != 2 || seen[0] != "syn" {
		t.Errorf("TestSparseSYNOrder: stream 9 wire order %v, want [syn data]", seen)
	}
}

// TestResetAfterOpenOrder: an RST queued right after OpenStream returned (its SYN queued, not yet written) must never
// reach the wire before that SYN: the peer drops an RST for a stream it does not know, then the SYN opens a stream
// nobody will ever close. Both with an idle queue and with a busy control lane and a full data lane.
func TestResetAfterOpenOrder(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name string
		busy bool
	}{
		{name: "Success: on an idle queue the SYN goes before the RST"},
		{name: "Success: behind a busy control lane and a full data lane the SYN goes before the RST", busy: true},
	}
	// opened is a stream id no bulk or window-update stream of the rows uses.
	const opened = 9999
	for _, test := range tests {
		r := newSparseRig(t.Context())
		if test.busy {
			r.fillBulk(80)
			for i := 0; i < ctrlQueueCap-1; i++ {
				r.put(encode(typeWindowUpdate, 0, uint32(1001+2*i), 1000), 0)
			}
		}
		r.put(encode(typeWindowUpdate, flagSYN, opened, 0), 0)
		r.put(encode(typeWindowUpdate, flagRST, opened, 1), 0)
		var seen []string
		for k := 0; k < 40 && len(seen) < 2; k++ {
			for _, it := range r.take() {
				switch {
				case it.hdr.StreamID() != opened:
				case it.hdr.Flags()&flagSYN != 0:
					seen = append(seen, "syn")
				default:
					seen = append(seen, "rst")
				}
			}
		}
		if len(seen) != 2 || seen[0] != "syn" {
			t.Errorf("TestResetAfterOpenOrder(%s): stream %d wire order %v, want [syn rst]", test.name, opened, seen)
		}
	}
}

// TestSparseBound: 256 streams flood (64 items in the data lane, 192 parked senders); a small frame from an idle
// stream must be in the next batch, not behind the parked senders.
func TestSparseBound(t *testing.T) {
	t.Parallel()

	r := newSparseRig(t.Context())
	r.fillBulk(256)
	r.put(dataHdr(2000, 16), 16)
	if !has(r.take(), 2000) {
		t.Errorf("TestSparseBound: the idle stream's 16-byte frame is not in the next batch")
	}
}

// TestSparseOrder: one stream's frames leave the queue in the order it queued them, whichever lane each rides.
func TestSparseOrder(t *testing.T) {
	t.Parallel()

	r := newSparseRig(t.Context())
	r.fillBulk(40)
	const s = 3001
	r.put(dataHdr(s, 16), 16)           // sparse: nothing of the stream queued
	r.put(dataHdr(s, bulkLen), bulkLen) // data lane
	r.put(dataHdr(s, 32), 32)           // data lane: the stream has frames queued
	var got []uint32
	for k := 0; k < 200; k++ {
		batch := r.take()
		if len(batch) == 0 {
			break
		}
		for _, it := range batch {
			if it.hdr.StreamID() == s {
				got = append(got, it.hdr.Length())
			}
		}
	}
	if len(got) != 3 || got[0] != 16 || got[1] != bulkLen || got[2] != 32 {
		t.Errorf("TestSparseOrder: stream %d frame order %v, want [16 %d 32]", s, got, bulkLen)
	}
}

// TestSparseShare: 200 chatty streams re-queue one small frame as soon as their last one left, beside 128 bulk
// streams. Every batch carries at least one data-lane item (bulk always progresses) and at most sparseCap sparse
// items (the sparse lane's share).
func TestSparseShare(t *testing.T) {
	t.Parallel()

	const chatty = 200
	r := newSparseRig(t.Context())
	r.fillBulk(128)
	pending := map[uint32]bool{}
	for round := 0; round < 100; round++ {
		for c := 0; c < chatty; c++ {
			if sid := uint32(5000 + 2*c); !pending[sid] {
				r.put(dataHdr(sid, 64), 64)
				pending[sid] = true
			}
		}
		batch, sparse, data := r.takeLanes()
		for _, it := range batch {
			if it.hdr.Length() == 64 {
				pending[it.hdr.StreamID()] = false
			}
		}
		r.requeueBulk(batch)
		if data < 1 || sparse > sparseCap {
			t.Fatalf("TestSparseShare: round %d: %d data-lane items and %d sparse items in the batch, want >= 1 and <= %d", round, data, sparse, sparseCap)
		}
	}
}

// TestSparseFlooders: 100 streams flood small messages (each re-queues the moment its last one left) beside 64 bulk
// streams; they keep the queue busy, so they are not new flows. A small frame from a stream idle until now must be in
// the next batch every time.
func TestSparseFlooders(t *testing.T) {
	t.Parallel()

	const (
		flooders = 100
		warm     = 30
	)
	r := newSparseRig(t.Context())
	r.fillBulk(64)
	for c := 0; c < flooders; c++ {
		r.put(dataHdr(uint32(7000+2*c), 64), 64)
	}
	for round := 0; round < warm+30; round++ {
		idle := uint32(20001 + 2*round)
		if round >= warm {
			r.put(dataHdr(idle, 16), 16)
		}
		batch := r.take()
		for _, it := range batch {
			if sid := it.hdr.StreamID(); it.hdr.Length() == 64 {
				r.put(dataHdr(sid, 64), 64)
			}
		}
		r.requeueBulk(batch)
		if round >= warm && !has(batch, idle) {
			t.Fatalf("TestSparseFlooders: round %d: the idle stream's frame is not in the next batch", round)
		}
	}
}

// TestSparseChatter: C streams each queue one 64-byte reply at once beside B bulk streams. The replies the sparse lane
// has no room for go to the data lane, where they would go without the lane, so the bytes written before the last
// reply stay within a bound near what the queue writes without a sparse lane (a frame that parked for the sparse lane
// instead waited 4 replies per batch: 9.65 MB for 200 replies).
func TestSparseChatter(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name   string
		bulk   int
		chatty int
		bound  int
	}{
		{name: "Success: 200 replies beside 4 bulk streams leave within 512 KiB", bulk: 4, chatty: 200, bound: 512 * 1024},
		{name: "Success: 50 replies beside 4 bulk streams leave within 512 KiB", bulk: 4, chatty: 50, bound: 512 * 1024},
		{name: "Success: 200 replies beside 24 bulk streams leave within 2 MiB", bulk: 24, chatty: 200, bound: 2 << 20},
	}
	for _, test := range tests {
		r := newSparseRig(t.Context())
		r.fillBulk(test.bulk)
		// Make the bulk streams old.
		for k := 0; k < 3; k++ {
			r.requeueBulk(r.take())
		}
		for c := 0; c < test.chatty; c++ {
			r.put(dataHdr(uint32(10001+2*c), 64), 64)
		}
		left, bytes := test.chatty, 0
		for batches := 0; left > 0 && batches < 10000; batches++ {
			batch := r.take()
			for _, it := range batch {
				if it.hdr.StreamID() >= 10001 {
					left--
				}
				if left > 0 {
					bytes += it.wire
				}
			}
			r.requeueBulk(batch)
		}
		if left > 0 || bytes > test.bound {
			t.Errorf("TestSparseChatter(%s): %d replies left, %d bytes written before the last reply, want 0 left and <= %d bytes", test.name, left, bytes, test.bound)
		}
	}
}

// TestSparsePaced: 200 streams each send one small message, then the next two batches after it was taken, beside 64
// bulk streams: they qualify for the sparse lane every time and contend for it. Every batch carries at least one
// data-lane item and at most sparseCap sparse items, and no small message waits longer than the data queue would hold
// it (what the queue does without a sparse lane): one batch per bulk frame queued ahead of it. The data lane holds 8 of
// the 64 KiB bulk frames (sendQueueBytes) and the data wait list the other 56, in arrival order, so 64 frames are
// ahead of a message that falls into the data lane, as when the lane held all 64 by its item cap; every batch takes at
// least one of them. (It waits 28 batches at most in practice.)
func TestSparsePaced(t *testing.T) {
	t.Parallel()

	const (
		paced = 200
		bulk  = 64
		bound = bulk
	)
	r := newSparseRig(t.Context())
	r.fillBulk(bulk)
	queuedAt := map[uint32]int{}
	takenAt := map[uint32]int{}
	for c := 0; c < paced; c++ {
		sid := uint32(30001 + 2*c)
		r.put(dataHdr(sid, 64), 64)
		queuedAt[sid] = 0
	}
	for round := 1; round <= 300; round++ {
		for sid, at := range takenAt {
			if round-at >= 3 {
				delete(takenAt, sid)
				r.put(dataHdr(sid, 64), 64)
				queuedAt[sid] = round
			}
		}
		batch, sparse, data := r.takeLanes()
		for _, it := range batch {
			if it.hdr.Length() != 64 {
				continue
			}
			sid := it.hdr.StreamID()
			if wait := round - queuedAt[sid]; wait > bound {
				t.Fatalf("TestSparsePaced: round %d: stream %d waited %d batches, want <= %d", round, sid, wait, bound)
			}
			takenAt[sid] = round
		}
		r.requeueBulk(batch)
		if data < 1 || sparse > sparseCap {
			t.Fatalf("TestSparsePaced: round %d: %d data-lane items and %d sparse items, want >= 1 and <= %d", round, data, sparse, sparseCap)
		}
	}
}

// TestSparseIdle pins the run rule: a stream's small message rides the sparse lane while its run holds fewer than
// flowQuantum items, and a run ends once the stream had nothing queued and nothing taken for two batches. A stream
// whose run is full stays in the data lane, behind the bulk, until then.
func TestSparseIdle(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name string
		// gap is how many batches pass between the take of the stream's first messages and the queuing of the next.
		gap int
		// first is how many small messages the stream queues at once before the gap (its run).
		first    int
		wantNext bool
	}{
		{name: "Success: a stream with one item in its run, taken in the last batch, still rides the sparse lane", gap: 0, first: 1, wantNext: true},
		{name: "Success: a stream with a full run, taken in the last batch, is not idle", gap: 0, first: 2},
		{name: "Success: a stream with a full run, taken in the batch before the last, is not idle", gap: 1, first: 2},
		{name: "Success: a stream with a full run and nothing taken in the last two batches is idle", gap: 2, first: 2, wantNext: true},
		{name: "Success: a stream with a full run and nothing taken in the last three batches is idle", gap: 3, first: 2, wantNext: true},
	}
	for _, test := range tests {
		r := newSparseRig(t.Context())
		r.fillBulk(80)
		const s = 4001
		// Never taken: a new stream is idle from the queue's first batch.
		for i := 0; i < test.first; i++ {
			r.put(dataHdr(s, 16+i), 16+i)
		}
		first := r.take()
		r.requeueBulk(first)
		if got := len(seqOf(first, s)); got != test.first {
			t.Fatalf("TestSparseIdle(%s): %d of the stream's first %d messages in the first batch, want all", test.name, got, test.first)
		}
		for k := 0; k < test.gap; k++ {
			r.requeueBulk(r.take())
		}
		r.put(dataHdr(s, 16), 16)
		if got := has(r.take(), s); got != test.wantNext {
			t.Errorf("TestSparseIdle(%s): next message in the next batch %v, want %v", test.name, got, test.wantNext)
		}
	}
}

// TestTakeByteCap: take stops adding data items once the next would pass maxBatchBytes, counting control and sparse
// items, but the first data item always goes, so a frame larger than the cap goes out alone.
func TestTakeByteCap(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name string
		// lens are the payloads of the data frames queued, one stream each; ctrl is how many window updates are queued.
		lens []int
		ctrl int
		want int
	}{
		{name: "Success: four 64 KiB frames fill a batch exactly", lens: []int{bulkLen, bulkLen, bulkLen, bulkLen, bulkLen, bulkLen}, want: 4},
		{name: "Success: a control frame counts toward the cap", lens: []int{bulkLen, bulkLen, bulkLen, bulkLen, bulkLen}, ctrl: 1, want: 4},
		{name: "Success: a frame larger than the cap goes alone", lens: []int{300 * 1024, bulkLen}, want: 1},
		{name: "Success: small frames fill the batch's slots", lens: slices.Repeat([]int{5000}, maxCoalesce+1), want: maxCoalesce},
	}
	for _, test := range tests {
		r := newSparseRig(t.Context())
		for i := 0; i < test.ctrl; i++ {
			r.put(encode(typeWindowUpdate, 0, uint32(901+2*i), 100), 0)
		}
		for i, n := range test.lens {
			r.put(dataHdr(uint32(1+2*i), n), n)
		}
		data := 0
		for _, it := range r.take() {
			if it.hdr.MsgType() == typeData {
				data++
			}
		}
		if want := test.want - test.ctrl; data != want {
			t.Errorf("TestTakeByteCap(%s): %d data items in the batch, want %d", test.name, data, want)
		}
	}
}

// TestSparseSYNBurst: a burst of opens while the data lane is full and the sparse lane busy: every SYN rides the sparse
// lane exempt from its cap, so all of them reach the next batch rather than waiting behind the data lane.
func TestSparseSYNBurst(t *testing.T) {
	t.Parallel()

	const syns = 8
	r := newSparseRig(t.Context())
	r.fillBulk(80)
	for c := 0; c < sparseCap; c++ {
		r.put(dataHdr(uint32(6001+2*c), 64), 64)
	}
	for i := 0; i < syns; i++ {
		r.put(encode(typeWindowUpdate, flagSYN, uint32(8001+2*i), 0), 0)
	}
	got := 0
	for _, it := range r.take() {
		if it.hdr.Flags()&flagSYN != 0 {
			got++
		}
	}
	if got != syns {
		t.Errorf("TestSparseSYNBurst: %d of %d SYNs in the next batch, want all", got, syns)
	}
}

// TestSparseOnlySmall: only a whole small message rides the sparse lane: a frame that is a piece of a larger message
// (a big WriteVec's head frame, a chunk) does not, however short, and neither does a whole message over sparseMax.
func TestSparseOnlySmall(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name       string
		n          int
		small      bool
		wantSparse bool
	}{
		{name: "Success: a whole small message from an idle stream rides the sparse lane", n: 16, small: true, wantSparse: true},
		{name: "Success: a whole message of exactly sparseMax wire bytes rides the sparse lane", n: sparseMax - headerSize, small: true, wantSparse: true},
		{name: "Success: a short piece of a larger message rides the data lane", n: 152},
		{name: "Success: a whole message over sparseMax rides the data lane", n: sparseMax - headerSize + 1, small: true},
	}
	for _, test := range tests {
		r := newSparseRig(t.Context())
		r.fillBulk(80)
		it := r.item(dataHdr(5555, test.n), test.n)
		it.small = test.small
		r.q.put(r.ctx, it, false)
		r.q.mu.Lock()
		got := len(r.q.sparse) == 1
		r.q.mu.Unlock()
		if got != test.wantSparse {
			t.Errorf("TestSparseOnlySmall(%s): in the sparse lane %v, want %v", test.name, got, test.wantSparse)
		}
	}
}

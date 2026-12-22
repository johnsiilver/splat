package yamux

import (
	"math"
	"net"
	"slices"

	gsync "github.com/gostdlib/base/concurrency/sync"
	gcontext "github.com/gostdlib/base/context"
	"github.com/gostdlib/base/values/sizes"

	"github.com/johnsiilver/splat/buffers"
	"github.com/johnsiilver/splat/transport"
)

const (
	// directMin is the smallest payload+pad that WriteVec sends in a DATA frame of its own, after a DATA frame that
	// carries only the RPC frame head (plan R1-09, C-5). A smaller frame goes as one DATA frame: head, payload and pad.
	// The Python yamux core uses the same number (DIRECT_MIN); the DATA-length golden pins the two equal.
	directMin = 4 * sizes.KiB

	// maxCoalesce is the most queued items the send loop writes with one writev: 16 plus room for a full non-exempt
	// sparse lane (sparseCap x flowQuantum), so a batch with a full control share (half of it) and a full lane still has
	// as many slots for data as a 16-slot batch had beside a 4-item lane (take leaves data 4, or 3 behind the send
	// loop's ping/pong slot).
	maxCoalesce = 16 + sparseCap*flowQuantum

	// maxBatchBytes caps the wire bytes of one send-loop batch: take adds no more data items once the next would pass
	// it, except the batch's first data item, which always goes (a frame larger than the cap goes out alone: a frame is
	// never cut). A pong, which waits for the batch in flight, so waits at most max(maxBatchBytes, one frame) plus the
	// sparse lane (sparseCap x flowQuantum x sparseMax, about 32 KiB: 8 x 4108 B), the control share (12 x 12 B) and the
	// kernel socket buffers: about 3 s at 100 KB/s, where an uncapped 16 x 64 KiB batch was 10.5 s, past the peer's
	// 10 s pong wait. It also bounds a batch's write time against the send loop's write deadline, which has 5 to 10 s left when
	// a batch starts (extendWriteDeadline renews at the half): ErrConnectionWriteTimeout now needs a link below about
	// 52 KB/s, where a 1 MiB batch tripped it below about 210 KB/s. A single frame over about 500 KB (MaxMessageSize
	// raised) still trips it at 100 KB/s. The cost on a fast link is more writev calls per MiB (+3% on a 1 MiB unary call).
	maxBatchBytes = 256 * sizes.KiB

	// sparseMax is the largest item (wire bytes) that may ride the sparse lane: a header and directMin bytes.
	sparseMax = headerSize + directMin

	// sparseCap is the most streams with non-exempt items in the sparse lane. Each holds at most flowQuantum of them, so
	// the lane holds at most sparseCap x flowQuantum non-exempt items (about 32 KiB: 8 x 4108 B), the most one batch
	// carries: take drains the lane every time (maxCoalesce has room for them beside a full control share). The cap counts streams, not
	// items, so a stream's small message and the pong behind it take one slot between them, and the lane is full at
	// sparseCap streams, as before the quantum. SYNs, the frames queued behind a queued SYN, and front items ride it too
	// and are exempt from the cap.
	sparseCap = 4

	// flowQuantum is how many items a stream may have charged in its current run (see sendQueue.charge) and still
	// have a small message ride the sparse lane: a small message and the ordinary-path pong behind it.
	flowQuantum = 2

	// sendQueueCap is how many items the send queue's data lane holds before a sender waits for room, whatever their
	// size: it bounds the lane's length under a flood of tiny frames, which the byte budget alone would let reach tens of
	// thousands of items. A release-only marker never waits: it may take the lane past the cap.
	sendQueueCap = 64

	// sendQueueBytes is the largest byte budget of the send queue's data lane (how many wire bytes it holds before a
	// sender waits for room), and the budget until the send loop has measured the connection: two send-loop batches
	// (2 x maxBatchBytes), so on a fast link the lane still has a full batch queued behind the one the send loop writes.
	// The budget the lane uses (sendQueue.limit) is the measured send rate x sendQueueDelay, clamped to one frame of the
	// session's configured size below and to sendQueueBytes above (see sendRate): a fixed byte budget is a time budget
	// that fits one link speed only (512 KiB is 4 ms at 1 Gbps but 0.42 s at 10 Mbps and 4.2 s at 1 Mbps), and the time
	// is what a newly active stream's message waits behind the data queued ahead of it, beside the batch in flight and
	// the senders parked ahead of it. The budget reaches sendQueueBytes at about 42 Mbps (5.2 MB/s x 100 ms), so faster
	// links behave as with the fixed budget. An item always enters an empty lane with no waiters, so a frame larger than
	// the budget still goes, alone.
	sendQueueBytes = 2 * maxBatchBytes

	// ctrlQueueCap is how many control frames the send queue's control lane holds before a sender waits for room. It is
	// a lane of its own, so a control frame gets in while the data lane is full, and the receive loop, which sends
	// SYN-ACKs, RSTs and GoAways, almost never parks behind a flood.
	ctrlQueueCap = 16

	// stageBody is the largest copied frame (a Write's DATA frame, a control frame), or head or body of a WriteVec DATA
	// frame, that the staging path (writeStaged, a connection without writev such as tls.Conn) copies into its staging
	// buffer instead of writing it on its own; a larger one is written on its own and never copied. Copying is far
	// cheaper than the TLS record and the syscall a separate Write costs: before, N small WriteVec messages in one batch
	// were 2N Writes and N small Writes were N. Measured on loopback TLS 1.3 (BenchmarkStagedWriteLarge, 8 writers,
	// darwin/arm64) against 2 Writes per message: at 1 KiB no tested body was staged (~+3%); at 4 KiB 2 KiB bodies went
	// from 88 to 7.3 us/op and 6 and 12 KiB bodies were unchanged; at 16 KiB 2, 6 and 12 KiB bodies went from 88, 89 and
	// 94 us/op to 8.7, 25 and 44. It equals stageCap: a body that fills a record goes in one Write either way, and
	// copying it costs less than the extra Write.
	stageBody = 16 * sizes.KiB

	// stageCap is the staging buffer's capacity, allocated once per session without writev: the stage is written before
	// a part would take it past stageCap, so one large batch never grows it. It is one TLS record's plaintext (16 KiB):
	// tls.Conn writes each record with a Write of its own on the connection beneath, so a larger stage would save no
	// syscall, only pin more memory per session.
	stageCap = 16 * sizes.KiB
)

// sendItem is one entry of the session's send queue. It is either a whole copied frame (the plain Write path and
// control frames: frame holds header and body), a DATA frame of a WriteVec (hdr plus borrowed head, body and pad parts),
// or a release-only marker (no bytes, only rel). rel is released after the item was written, or when the write failed,
// or by the shutdown drain: the Vec of the last DATA frame of a WriteVec rides there.
type sendItem struct {
	// hdr is the frame's header, set by the producer on every item except a marker (whose hdr is zero). On a copied
	// frame it duplicates frame's first headerSize bytes, which the queue never reads: take reads the frame's type
	// from hdr. A WriteVec item's hdr is also what the send loop writes.
	hdr    header
	head   []byte
	body   []byte
	pad    []byte
	frame  buffers.Buffer
	rel    transport.Vec
	marker bool
	// wire is the item's length on the wire (header included; 0 for a marker), set by the producer, which knows it:
	// take sums it for the batch byte cap without reading a frame's bytes.
	wire int
	// flow is the stream's flow state, nil for session frames (GoAway, an RST for a stream never registered) and
	// markers. Set by the producer.
	flow *flow
	// small is set by the producer when the item is a whole small message (not a piece of a larger one): a one-frame
	// WriteVec, a Write whose whole buffer fits one frame of at most directMin bytes, a header-only stream frame.
	small bool
	// syn is set by the producer on a header-only window update carrying SYN (the frame that opens a stream).
	syn bool
	// exempt is set by admit on a sparse item that does not count against sparseCap.
	exempt bool
	// end is set by the producer on the last DATA frame of a unit (a WriteVec's frame, a Write's buffer): the receiver
	// may see another unit start right after it. A DATA frame without end leaves its stream open (flow.open).
	end bool
	// front is set by putFront on a front item (an RPC ping or pong).
	front bool
}

// flow is a stream's state in the send queue, guarded by the queue's lock. It lives in the Stream, so nothing has to
// be pruned when a stream ends.
type flow struct {
	// queued counts the stream's charged items not yet taken: its non-exempt items in the sparse lane, its items in
	// the data lane and the data wait list. Exempt items (a SYN, the control frames behind it, a front) never count.
	queued int32
	// sparse counts the stream's non-exempt items in the sparse lane: queued == sparse means nothing the stream charged
	// is in the data lane or the data wait list.
	sparse int32
	// run counts the items charged since the stream's run started (see sendQueue.charge), less the ones whose sender
	// cancelled while parked (sendQueue.cancel): those were never queued. It is an exact count, saturating only at
	// math.MaxInt32 so a stream that never idles cannot wrap it; only run < flowQuantum is ever asked.
	run int32
	// syn counts the stream's SYN items in the sparse lane (0 or 1).
	syn int32
	// last is the batch (sendQueue.seq) that last took an item of the stream; 0 means never.
	last uint64
	// open is set by take when it took a DATA frame of the stream without end, and cleared when it takes one with end:
	// the bytes on the wire stop inside a unit, so no front item may go next.
	open bool
	// fronts counts the stream's front items queued or held (0 or 1).
	fronts int32
	// held is the front item that waits for the open unit's last frame (held.front is false when none waits).
	held sendItem
	// fin and rst are set by markEnd, under the queue's lock, before the stream's FIN or RST is admitted (rst also by
	// dropFront when the stream leaves the session): putFront refuses once either is set. So no front item is queued
	// after them. A front queued before the FIN goes out before it (FIN is not control: it rides the sparse lane behind
	// the front, FIFO, or the data lane, which take serves after the sparse lane). A front queued before the RST can be
	// passed by it, as the stream's other queued DATA can (the RST rides the control lane), and the peer drops it (P1
	// rev, astra 8).
	fin, rst bool
}

// release ends the item: its copied frame goes back to its pool and its Vec is released (exactly once: the item is
// the Vec's only holder).
func (it *sendItem) release(ctx gcontext.Context) {
	if !it.frame.IsZero() {
		it.frame.Release(ctx)
	}
	it.rel.Release(ctx)
	*it = sendItem{}
}

// sendQueue is the session's send queue, with one consumer (the send loop). It has three lanes, each a FIFO list. The
// control lane holds header-only frames without FIN or SYN (window updates, among them SYN-ACKs, RSTs and GoAways, see
// isCtrl). The data lane holds DATA frames, FINs and every other item. The sparse lane, between them, holds the small
// frames of streams that are not keeping the queue busy (fq_codel's "new flows"): an item rides it only when all hold
//   - the producer marked it a whole small message (sendItem.small) of at most sparseMax wire bytes: never a piece of
//     a larger message (a big WriteVec's head frame, a cut chunk, a chunk of a large Write);
//   - nothing its stream charged is in the data lane or the data wait list (flow.queued == flow.sparse);
//   - its stream's run holds fewer than flowQuantum items (see charge): a run starts when the stream is idle (nothing
//     charged queued and no item taken in the last two batches, or never taken) and ends only when it is idle again,
//     so a stream that keeps the queue busy has at most flowQuantum sparse rides and then stays in the data lane;
//   - its stream already has an item in the sparse lane, or fewer than sparseCap streams do. A frame that qualifies
//     but finds the lane full goes to the data lane, where it would have gone without the lane: nothing waits for the
//     sparse lane.
//
// So an RPC pong (a small DATA frame on a stream silent for a ping interval) or an occasional small reply reaches the
// wire in the next batch, not behind every flooding stream's data, and so does an idle stream's OpenAck with the
// ordinary-path pong queued behind it, while bulk loses at most sparseCap x flowQuantum x sparseMax (about 32 KiB:
// 8 x 4108 B) per batch.
// A stream's SYN rides the sparse lane exempt from the cap (synCh bounds how many are queued), and while it is queued
// every later frame of its stream that would ride the control lane (an RST) queues behind it in the sparse lane, so
// the peer never gets an RST, or DATA, for a stream it has not seen opened.
//
// Per-stream order holds in every lane combination: admission is under the lock; an item goes sparse only when
// nothing its stream charged is in the data lane or the data wait list, behind its stream's sparse items (FIFO), and
// once anything of the stream is there every later item goes to the data lane, which take serves after the sparse
// lane; take drains the sparse lane before it takes any data item; and the send loop finishes a batch before its
// next take, so an item in the batch in flight is never overtaken. A control frame other than one behind a queued SYN
// may pass its stream's data (see sendReset).
//
// take serves control, then sparse, then data. At most half of a batch goes to control frames while sparse or data is
// queued; the first data item always goes, then more while the batch stays within maxBatchBytes.
//
// A sender that finds its lane full parks in a waiter on that lane's wait list. The control lane is full at
// ctrlQueueCap items; the data lane at sendQueueCap items, or when the item would take a non-empty lane past its byte
// budget, limit (see dataFits), which the send loop moves with the measured send rate (setLimit). take hands the room
// it frees to the parked senders in arrival order, under the lock, and stops at the first one whose item does not fit,
// never serving a smaller one behind it. A sender never passes one that waits (no barging): on the control lane a wait
// list is non-empty only while the lane is full, and on the data lane, where a large item can wait while a smaller one
// would still fit, a data item parks whenever the data wait list is non-empty. The data wait list is non-empty only
// while the data lane is (a take that empties the lane hands the head waiter a slot: any item fits an empty lane), so a
// take, which frees room, always comes; a waiter that fits only because the one ahead of it cancelled, or because the
// budget grew, waits for that take. A moving budget keeps all of this: the empty-lane rule does not look at the
// budget, so the data wait list is still non-empty only while the lane is, and the take that comes hands off under the
// budget then in force (see setLimit). A parked sender's result is set under the lock; its token is sent after the lock
// is released (see signal). closed refuses every later enqueue; drained is set once the shutdown drain released
// everything left, after the send loop exited.
type sendQueue struct {
	mu    gsync.Mutex
	items []sendItem
	// bytes is the sum of wire over items: every change to items goes through pushData, popData or drainAll, which keep
	// it.
	bytes int
	// limit is the data lane's byte budget (see dataFits): sendQueueBytes until the send loop sets it (setLimit).
	limit  int
	ctrl   []sendItem
	sparse []sendItem
	// nsparse counts the streams with a non-exempt item in sparse (flow.sparse > 0), the count sparseCap bounds. admit
	// raises it at a stream's first such item and take lowers it when it takes the stream's last one, so it stays exact
	// across a take that leaves part of the lane; that holds only while a flow is never reset under queued items (a flow
	// lives in its Stream and is never pooled).
	nsparse int
	// seq counts the batches taken (flow.last).
	seq     uint64
	closed  bool
	drained bool
	// dataWait and ctrlWait are the senders parked for room in items and ctrl, in arrival order.
	dataWait []*waiter
	ctrlWait []*waiter
	// drain holds the Vecs of refused release-only markers whose bodies have chunks queued: they are released by the
	// shutdown drain, after the send loop exited, never inline (plan R2-02).
	drain []transport.Vec
	// notify wakes the send loop when an item is queued while it sleeps (see sleeping). It has room for one token, and a
	// signal never blocks (asyncNotify): a token the loop did not need (it was woken by a ping or pong, or took the item
	// before it blocked) costs it one empty take, never a lost item.
	notify chan struct{}
	// sleeping is set by take when it returns 0 (every lane is empty) and cleared by take when it returns more, and by
	// the first put that queues an item while it is set (queued). That put, and only that one, signals notify, after it
	// released q.mu: a put that finds the loop awake does no channel operation at all.
	//
	// No wake-up is lost. The send loop blocks on notify (beside pingCh, pongCh and shutdownCh, unchanged) only right
	// after a take returned 0, and that take set sleeping under q.mu. An item queued before that take's lock is in a lane,
	// so take does not return 0. An item queued after it finds sleeping set (the loop takes nothing in between, and only
	// take clears it otherwise) and signals; the token waits in notify's buffer until the loop selects. The paths that put
	// an item in a lane:
	//   - admit (tryPut, put) and putFront to the sparse lane and putRelease call queued under q.mu and signal after
	//     Unlock when it reports true;
	//   - putFront that holds the item in flow.held queues nothing and signals nothing, as before: the item waits for its
	//     stream's open unit's last frame, whose own put wakes the loop. The take that later moves it to the sparse lane
	//     took that frame, so it returns more than 0 and the loop takes again before it can sleep; flow.open changes only
	//     in take, so no held item becomes movable without such a take;
	//   - take's hand-off (handOff) moves parked senders' items into the lanes. Senders park only on a lane that is not
	//     empty (the control lane when full, the data lane: its wait list is non-empty only while it is), so the loop
	//     never sleeps while a sender waits, and the hand-off runs inside a take that returns more than 0. A budget raised
	//     by setLimit (the send loop's own call, between batches) is handed off by the next take, which comes because the
	//     data lane is not empty while anyone waits: no parked sender is stranded, before or after this change;
	//   - close and drainAll queue nothing: the send loop leaves through shutdownCh, and refused waiters get their token
	//     from failWaiters.
	sleeping bool
	// holding lists the flows with a held front item, for the shutdown drain.
	holding []*flow
	// grants lists the waiters the hand-off inside take served (their res is set, their items are in the lanes), whose
	// tokens take sends after it released q.mu. It belongs to take, which has one caller at a time (the send loop), and
	// take empties it before it returns: only its array outlives a batch, so take does not allocate for it.
	grants []*waiter
}

func newSendQueue() *sendQueue {
	return &sendQueue{limit: sendQueueBytes, items: make([]sendItem, 0, sendQueueCap), ctrl: make([]sendItem, 0, ctrlQueueCap), sparse: make([]sendItem, 0, sparseCap*flowQuantum), notify: make(chan struct{}, 1)}
}

// isCtrl reports whether the header-only frame hdr rides the control lane: a window update without FIN or SYN (a plain
// update, a SYN-ACK or an RST) or a GoAway. A FIN keeps data order: it must follow the DATA frames its stream queued
// before it. A SYN goes the stream's way (the sparse lane, see sendQueue), so that its stream's DATA and RST never
// pass it. A header-only DATA frame (a zero-length Write) is data. Only the sender knows the frame is header only, so
// it decides once, from the header, and passes the answer to put; the queue never reads a frame's bytes.
func isCtrl(hdr header) bool {
	switch hdr.MsgType() {
	case typeWindowUpdate:
		return hdr.Flags()&(flagFIN|flagSYN) == 0
	case typeGoAway:
		return true
	}
	return false
}

// isSYN reports whether the frame hdr with n body bytes, of the stream whose flow state is f, is the header-only window
// update that opens the stream (see sendItem.syn).
func isSYN(f *flow, hdr header, n int) bool {
	return f != nil && n == 0 && hdr.MsgType() == typeWindowUpdate && hdr.Flags()&flagSYN != 0
}

// putResult is what an enqueue attempt reports.
type putResult uint8

const (
	// putUnknown is the zero value: no attempt was made, or a parked sender is still waiting.
	putUnknown putResult = iota
	// putQueued means the item is queued: the send loop owns it.
	putQueued
	// putFull means the item's lane is full. tryPut queued nothing; put parked the item in the waiter it returns.
	putFull
	// putClosed means the queue is closed: nothing was queued and the caller still owns the item.
	putClosed
)

// waiter is a sender parked for room. It holds the item it waits to queue. take, handing it a slot, or close, refusing
// it, sets res and takes it off its list under the queue's lock, and sends one token on ready after releasing the lock
// (see signal); cancel takes it off its list instead. A waiter is
// idle when the call that parked it returns (off every list, no token pending), so it goes back to waiters then.
type waiter struct {
	it    sendItem
	ctrl  bool
	res   putResult
	ready chan struct{}
}

// waiters pools the waiters: a sender parks only on a full lane, and a flood parks one per frame. It is built at
// package init, so with the Background context; each Get and Put passes the session's context.
var waiters = gsync.NewPool[*waiter](gcontext.Background(), "yamux.waiter", func() *waiter { return &waiter{ready: make(chan struct{}, 1)} })

// lane is one of the send queue's lanes.
//
//go:generate go tool github.com/gostdlib/base/values/generators/stringer -type=lane -linecomment
type lane uint8

const (
	unknownLane lane = iota // unknown
	laneCtrl                // control
	laneSparse              // sparse
	laneData                // data
)

// laneOf picks the lane for it (see sendQueue). exempt reports a sparse item that does not count against sparseCap.
// Called with q.mu held.
func (q *sendQueue) laneOf(it sendItem, ctrl bool) (l lane, exempt bool) {
	f := it.flow
	switch {
	case it.syn, ctrl && f != nil && f.syn > 0:
		return laneSparse, true
	case ctrl:
		return laneCtrl, false
	case f != nil && it.small && it.wire <= sparseMax && f.queued == f.sparse && q.runOf(f) < flowQuantum && (f.sparse > 0 || q.nsparse < sparseCap):
		return laneSparse, false
	}
	return laneData, false
}

// idle reports whether f's stream has nothing charged queued and had nothing taken in the last two batches (or never).
// Called with q.mu held.
func (q *sendQueue) idle(f *flow) bool {
	return f.queued == 0 && (f.last == 0 || q.seq-f.last >= 2)
}

// runOf returns how many items f's current run holds: 0 when the stream is idle (its next item starts a new run).
// Called with q.mu held.
func (q *sendQueue) runOf(f *flow) int32 {
	if q.idle(f) {
		return 0
	}
	return f.run
}

// charge counts one item of f in its run, starting a new run when the stream is idle, and in f.queued. Called with
// q.mu held, for every non-exempt item of a stream that enters the sparse lane, the data lane or the data wait list.
func (q *sendQueue) charge(f *flow) {
	if r := q.runOf(f); r < math.MaxInt32 {
		f.run = r + 1
	}
	f.queued++
}

// uncharge takes back the charge of an item of f whose sender cancelled while it was parked in the data wait list: the
// item was never queued, so it counts neither in f.queued nor in the run. The run is the one the item was charged in:
// a stream with a parked item has f.queued > 0, so it cannot go idle and start a new run while the item waits. A run
// saturated at math.MaxInt32 stays there. Called with q.mu held.
func (q *sendQueue) uncharge(f *flow) {
	f.queued--
	if f.run > 0 && f.run < math.MaxInt32 {
		f.run--
	}
}

// queued records that an item entered a lane outside take. It reports whether the send loop sleeps (see sleeping),
// clearing the mark: the caller then signals it with wake once it released q.mu. Called with q.mu held.
func (q *sendQueue) queued() bool {
	s := q.sleeping
	q.sleeping = false
	return s
}

// wake signals the send loop that an item is queued. Called without q.mu, after queued reported true.
func (q *sendQueue) wake() {
	asyncNotify(q.notify)
}

// admit queues it in its lane if the lane has room: for the data lane, if no data sender waits and it fits (dataFits).
// wake reports that the item was queued while the send loop sleeps: the caller calls q.wake after it released q.mu.
// Called with q.mu held.
func (q *sendQueue) admit(it sendItem, ctrl bool) (res putResult, wake bool) {
	if q.closed {
		return putClosed, false
	}
	l, exempt := q.laneOf(it, ctrl)
	switch l {
	case laneCtrl:
		if len(q.ctrl) >= ctrlQueueCap {
			return putFull, false
		}
		q.ctrl = append(q.ctrl, it)
	case laneSparse:
		it.exempt = exempt
		q.sparse = append(q.sparse, it)
		if it.syn {
			it.flow.syn++
		}
		if !exempt {
			q.charge(it.flow)
			if it.flow.sparse == 0 {
				q.nsparse++
			}
			it.flow.sparse++
		}
	default:
		// A sparse candidate that found the sparse lane full lands here too, and parks like any data item.
		if len(q.dataWait) > 0 || !q.dataFits(it.wire) {
			return putFull, false
		}
		q.pushData(it)
		if it.flow != nil {
			q.charge(it.flow)
		}
	}
	return putQueued, q.queued()
}

// dataFits reports whether an item of wire bytes fits the data lane now: the lane holds fewer than sendQueueCap items
// and is empty or stays within its byte budget (limit) with the item. It does not look at the data wait list. Called
// with q.mu held.
func (q *sendQueue) dataFits(wire int) bool {
	return len(q.items) < sendQueueCap && (len(q.items) == 0 || q.bytes+wire <= q.limit)
}

// setLimit sets the data lane's byte budget to n bytes. It moves nothing. A budget below what the lane holds evicts
// nothing: the lane drains and admission resumes once an item fits again. A larger budget lets parked senders in at the
// next take, in arrival order, and that take always comes: the data wait list is non-empty only while the lane is (the
// empty-lane rule ignores the budget, so a take that empties the lane hands the head waiter a slot), the send loop takes
// again as soon as the batch it writes is done while the lane holds items, and the send loop is the only caller, right
// before that next take. A sender that arrives meanwhile still parks behind the waiters (no barging), so the hand-off
// stays in arrival order.
func (q *sendQueue) setLimit(n int) {
	q.mu.Lock()
	defer q.mu.Unlock()
	q.limit = n
}

// budget reports the data lane's byte budget.
func (q *sendQueue) budget() int {
	q.mu.Lock()
	defer q.mu.Unlock()
	return q.limit
}

// pushData appends it to the data lane and counts its wire bytes. Called with q.mu held.
func (q *sendQueue) pushData(it sendItem) {
	q.items = append(q.items, it)
	q.bytes += it.wire
}

// popData drops the first k items of the data lane and their wire bytes. Called with q.mu held.
func (q *sendQueue) popData(k int) {
	for i := 0; i < k; i++ {
		q.bytes -= q.items[i].wire
	}
	q.items = shift(q.items, k)
}

// dataParks reports whether a data item of wire bytes would park now: the data wait list is non-empty or the item does
// not fit the data lane (see dataFits).
func (q *sendQueue) dataParks(wire int) bool {
	q.mu.Lock()
	defer q.mu.Unlock()
	return len(q.dataWait) > 0 || !q.dataFits(wire)
}

// directReady reports whether a direct write can proceed without passing a queued frame or splitting an open unit.
func (q *sendQueue) directReady(it *sendItem) bool {
	q.mu.Lock()
	defer q.mu.Unlock()
	return !q.closed && len(q.items) == 0 && len(q.ctrl) == 0 && len(q.sparse) == 0 &&
		len(q.dataWait) == 0 && len(q.ctrlWait) == 0 && (it.flow == nil || !it.flow.open || it.hdr.MsgType() != typeData)
}

// tryPut queues it in its lane (the control lane when ctrl) if the lane has room; on putFull nothing changed. A data
// item finds no room while the data wait list is non-empty (no barging, see sendQueue).
func (q *sendQueue) tryPut(it sendItem, ctrl bool) putResult {
	q.mu.Lock()
	res, wake := q.admit(it, ctrl)
	q.mu.Unlock()
	if wake {
		q.wake()
	}
	return res
}

// putFront queues the front item it (one whole small DATA frame of its stream, an RPC ping or pong) behind its
// stream's items in the sparse lane (a queued SYN, at most flowQuantum small messages: FIFO) and ahead of its stream's
// items in the data lane: in the sparse lane, exempt from sparseCap and never counted in flow.queued, so the next
// batch takes it. When the bytes taken so far stop inside a unit of the stream (flow.open) it is held instead,
// and take moves it to the sparse lane right after it takes that unit's last frame. It reports false, with nothing
// changed and it still the caller's, when the queue is closed or the stream already has a front item.
func (q *sendQueue) putFront(it sendItem) bool {
	q.mu.Lock()
	f := it.flow
	if q.closed || f == nil || f.fronts > 0 || f.fin || f.rst {
		q.mu.Unlock()
		return false
	}
	it.front, it.small, it.end = true, true, true
	f.fronts++
	if f.open {
		// Held, not queued: no wake (see sendQueue.sleeping).
		f.held = it
		q.holding = append(q.holding, f)
		q.mu.Unlock()
		return true
	}
	it.exempt = true
	q.sparse = append(q.sparse, it)
	wake := q.queued()
	q.mu.Unlock()
	if wake {
		q.wake()
	}
	return true
}

// markEnd records, before the stream's FIN (rst false) or RST (rst true) is admitted, that no front item of f may be
// queued from now on.
func (q *sendQueue) markEnd(f *flow, rst bool) {
	q.mu.Lock()
	defer q.mu.Unlock()
	if rst {
		f.rst = true
		return
	}
	f.fin = true
}

// dropFront ends f's front path when its stream leaves the session (Session.deleteStream): every later putFront of f
// is refused, as after markEnd(f, true), and the held front item of f, whose open unit's last frame now never comes
// (a WriteVec that failed mid-unit, a peer RST), is taken out of the queue and returned for the caller to release
// outside the lock. It returns the zero item when none is held. A front already in the sparse lane is not touched: it
// was queued before the stream ended and goes out (or is drained) as any queued frame of the stream does.
func (q *sendQueue) dropFront(f *flow) sendItem {
	q.mu.Lock()
	defer q.mu.Unlock()
	// The fence first: a TryWriteFront that passed its state check before the stream ended reaches putFront after
	// this and is refused, so it can neither be held for good nor pin the deleted stream's flow in q.holding.
	f.rst = true
	if !f.held.front {
		return sendItem{}
	}
	it := f.held
	f.held = sendItem{}
	f.fronts--
	q.holding = unlistFlow(q.holding, f)
	return it
}

func unlistFlow(list []*flow, f *flow) []*flow {
	if i := slices.Index(list, f); i >= 0 {
		return slices.Delete(list, i, i+1)
	}
	return list
}

// put is tryPut that parks it when its lane has no room for it (see sendQueue: a data item also parks behind every
// waiting one): on putFull it moved into the returned waiter, taken from waiters with ctx (the session's context), which
// is at the tail of its lane's wait list. The caller then waits on w.ready, or calls cancel, and puts w back into
// waiters once it returns.
func (q *sendQueue) put(ctx gcontext.Context, it sendItem, ctrl bool) (putResult, *waiter) {
	q.mu.Lock()
	res, wake := q.admit(it, ctrl)
	if res != putFull {
		q.mu.Unlock()
		if wake {
			q.wake()
		}
		return res, nil
	}
	defer q.mu.Unlock()
	// Only the control and data lanes fill: a sparse candidate that finds its lane full goes to the data lane.
	w := waiters.Get(ctx)
	w.it, w.ctrl, w.res = it, ctrl, putUnknown
	if ctrl {
		q.ctrlWait = append(q.ctrlWait, w)
	} else {
		q.dataWait = append(q.dataWait, w)
		if it.flow != nil {
			q.charge(it.flow)
		}
	}
	return putFull, w
}

// cancel takes w off its wait list. It returns putUnknown when w was still waiting: the caller owns the item again and
// no token comes. Else it returns w.res, and one token is pending on w.ready: putQueued (the send loop owns the item)
// or putClosed (the caller owns it).
func (q *sendQueue) cancel(w *waiter) putResult {
	q.mu.Lock()
	defer q.mu.Unlock()
	if w.res != putUnknown {
		return w.res
	}
	if w.ctrl {
		q.ctrlWait = unlist(q.ctrlWait, w)
	} else {
		q.dataWait = unlist(q.dataWait, w)
		if w.it.flow != nil {
			q.uncharge(w.it.flow)
		}
	}
	w.it = sendItem{}
	return putUnknown
}

// unlist removes w from list, keeping the order.
func unlist(list []*waiter, w *waiter) []*waiter {
	if i := slices.Index(list, w); i >= 0 {
		return slices.Delete(list, i, i+1)
	}
	return list
}

// handOff gives the room free in both lanes to their wait lists, in arrival order. Called with q.mu held.
func (q *sendQueue) handOff() {
	q.ctrl, q.ctrlWait = q.serve(q.ctrl, q.ctrlWait, ctrlQueueCap)
	q.serveData()
}

// serve moves the items of the waiters at the head of wait into lane while lane has fewer than limit items, granting
// each of those waiters (grant). It returns both lists. Called with q.mu held, from take.
func (q *sendQueue) serve(lane []sendItem, wait []*waiter, limit int) ([]sendItem, []*waiter) {
	k := 0
	for ; k < len(wait) && len(lane) < limit; k++ {
		lane = append(lane, q.grant(wait[k]))
	}
	return lane, unwait(wait, k)
}

// serveData moves the items of the waiters at the head of the data wait list into the data lane while the head's item
// fits (dataFits), granting each of those waiters (grant). It stops at the first head that does not fit: a smaller
// item behind it waits its turn. Called with q.mu held, from take.
func (q *sendQueue) serveData() {
	k := 0
	for ; k < len(q.dataWait) && q.dataFits(q.dataWait[k].it.wire); k++ {
		q.pushData(q.grant(q.dataWait[k]))
	}
	q.dataWait = unwait(q.dataWait, k)
}

// grant hands w its slot: it returns w's item, sets w.res to putQueued and lists w in q.grants, for take to send its
// token after it released q.mu (see take). Called with q.mu held, from take.
func (q *sendQueue) grant(w *waiter) sendItem {
	it := w.it
	w.it = sendItem{}
	w.res = putQueued
	q.grants = append(q.grants, w)
	return it
}

// signal sends each waiter of list its token and clears its entry. Called without q.mu, by the call that set the
// waiters' res under q.mu and took them off their wait lists. ready has room for the token: a waiter gets one token per
// park. Every waiter in list is still parked and cannot be back in waiters: its sender returns from park only after it
// received this token (park's select, or cancel, which sees res set and then blocks on ready), so a token never reaches
// a recycled waiter, and nothing here touches w after its send.
func signal(list []*waiter) {
	for i, w := range list {
		w.ready <- struct{}{}
		list[i] = nil
	}
}

// unwait drops the first k waiters of wait, keeping the order.
func unwait(wait []*waiter, k int) []*waiter {
	if k == 0 {
		return wait
	}
	// Shift rather than reslice: the list keeps its array, so a long flood does not grow a new one.
	rest := copy(wait, wait[k:])
	clear(wait[rest:])
	return wait[:rest]
}

// failWaiters refuses every parked sender with putClosed (the queue closed): it sets their res, takes them off both wait
// lists and returns them, for the caller to send their tokens with signal once it released q.mu. The lists go with
// them (the queue starts new ones): nothing parks on a closed queue, so they are not grown again. Called with q.mu held.
func (q *sendQueue) failWaiters() (ctrl, data []*waiter) {
	for _, list := range [2][]*waiter{q.ctrlWait, q.dataWait} {
		for _, w := range list {
			w.it = sendItem{}
			w.res = putClosed
		}
	}
	ctrl, data = q.ctrlWait, q.dataWait
	q.ctrlWait, q.dataWait = nil, nil
	return ctrl, data
}

// putRelease queues a release-only marker for v behind every item queued so far. On a closed queue it puts v on the
// drain list while the drain has not run, and releases v inline once it has (the send loop has exited by then). A
// marker never waits, not even behind the data wait list (the frames of v it follows were queued by its own caller
// before it): it may take the data lane past sendQueueCap, and it adds nothing to the lane's bytes (its wire is 0).
func (q *sendQueue) putRelease(ctx gcontext.Context, v transport.Vec) {
	q.mu.Lock()
	switch {
	case !q.closed:
		q.pushData(sendItem{rel: v, marker: true})
		wake := q.queued()
		q.mu.Unlock()
		if wake {
			q.wake()
		}
	case !q.drained:
		q.drain = append(q.drain, v)
		q.mu.Unlock()
	default:
		q.mu.Unlock()
		v.Release(ctx)
	}
}

// take moves up to len(dst) queued items into dst and returns how many it moved: control first (at most half of dst
// while sparse or data items are queued), then the whole sparse lane, then data: the first data item always, more
// while the batch's wire bytes stay within maxBatchBytes. Data waits for a later batch only when the sparse lane did
// not fit, which needs 4 or more exempt items (a burst of SYNs, fronts) on top of a full control share and a full
// lane (3 behind the send loop's ping/pong slot): the lane's items must leave first. The room it frees (slots, and
// the data lane's bytes) goes to the parked senders (handOff) under the byte budget in force now, after the data lane's
// bytes dropped by the data items taken. The waiters it serves get their res under q.mu and their tokens after it
// released it (see signal). take has one caller at a time: the send loop.
func (q *sendQueue) take(dst []sendItem) int {
	q.mu.Lock()
	n := q.takeLocked(dst)
	grants := q.grants
	q.mu.Unlock()
	signal(grants)
	q.grants = grants[:0]
	return n
}

// takeLocked is take with q.mu held; the waiters it serves are left in q.grants.
func (q *sendQueue) takeLocked(dst []sendItem) int {
	nc := min(len(q.ctrl), len(dst)-min(len(q.items)+len(q.sparse), len(dst)/2))
	n := copy(dst, q.ctrl[:nc])
	ns := copy(dst[n:], q.sparse)
	size := 0
	for i := 0; i < n+ns; i++ {
		size += dst[i].wire
	}
	nd := 0
	if ns == len(q.sparse) {
		for nd < len(q.items) && n+ns+nd < len(dst) {
			if w := q.items[nd].wire; nd == 0 || size+w <= maxBatchBytes {
				size += w
				nd++
				// A held front item goes right after its stream's open unit ends: the batch stops here, so the next
				// batch takes it first (sparse before data), before any later frame of the stream.
				if f := q.items[nd-1].flow; f != nil && f.held.front && q.items[nd-1].end {
					break
				}
				continue
			}
			break
		}
	}
	copy(dst[n+ns:], q.items[:nd])
	if n+ns+nd == 0 {
		// Every lane is empty: the send loop sleeps next, and the next put wakes it (see sleeping).
		q.sleeping = true
		return 0
	}
	q.sleeping = false
	q.seq++
	for i := n; i < n+ns+nd; i++ {
		f := dst[i].flow
		if f == nil {
			continue
		}
		if !dst[i].exempt {
			f.queued--
			if i < n+ns {
				if f.sparse--; f.sparse == 0 {
					q.nsparse--
				}
			}
		}
		if dst[i].front {
			f.fronts--
		} else {
			f.last = q.seq
		}
		if dst[i].syn {
			f.syn--
		}
		// Only a DATA frame with a body moves flow.open: hdr is set on every item that has a flow (see sendItem), so a
		// copied window update, FIN or RST never reads as DATA, whatever its wire length.
		if dst[i].hdr.MsgType() == typeData && dst[i].wire > headerSize {
			f.open = !dst[i].end
		}
	}
	q.ctrl = shift(q.ctrl, n)
	q.sparse = shift(q.sparse, ns)
	for k := 0; k < len(q.holding); {
		f := q.holding[k]
		if f.open {
			k++
			continue
		}
		it := f.held
		f.held = sendItem{}
		it.exempt = true
		q.sparse = append(q.sparse, it)
		q.holding = slices.Delete(q.holding, k, k+1)
	}
	// popData lowers q.bytes by the nd data items only: size above also counts the control and sparse items taken.
	q.popData(nd)
	q.handOff()
	return n + ns + nd
}

// shift drops the first k items of s, keeping its array.
func shift(s []sendItem, k int) []sendItem {
	rest := copy(s, s[k:])
	clear(s[rest:])
	return s[:rest]
}

// length reports how many items the data lane holds.
func (q *sendQueue) length() int {
	q.mu.Lock()
	defer q.mu.Unlock()
	return len(q.items)
}

// close refuses every later enqueue and every parked sender.
func (q *sendQueue) close() {
	q.mu.Lock()
	if q.closed {
		q.mu.Unlock()
		return
	}
	q.closed = true
	ctrl, data := q.failWaiters()
	q.mu.Unlock()
	signal(ctrl)
	signal(data)
}

// drainAll releases every item left in the queue and every Vec on the drain list, exactly once, and marks the queue
// drained. It must run only after the send loop exited: an item the loop dequeued is out of the queue, and the loop
// releases it itself.
func (q *sendQueue) drainAll(ctx gcontext.Context) {
	q.mu.Lock()
	if q.drained {
		q.mu.Unlock()
		return
	}
	q.closed = true
	q.drained = true
	ctrlWait, dataWait := q.failWaiters()
	items := q.items
	ctrl := q.ctrl
	sparse := q.sparse
	drain := q.drain
	for _, f := range q.holding {
		sparse = append(sparse, f.held)
		f.held = sendItem{}
	}
	q.holding = nil
	q.items = nil
	q.bytes = 0
	q.ctrl = nil
	q.sparse = nil
	q.nsparse = 0
	q.drain = nil
	q.mu.Unlock()
	signal(ctrlWait)
	signal(dataWait)
	for i := range len(ctrl) {
		ctrl[i].release(ctx)
	}
	for i := range len(sparse) {
		sparse[i].release(ctx)
	}
	for i := range len(items) {
		items[i].release(ctx)
	}
	for _, v := range drain {
		v.Release(ctx)
	}
}

// vectorWriter writes several byte slices with one call (writev). The session uses it for connections that have it:
// *net.TCPConn and *net.UnixConn, and any wrapper of a conn that has a WriteBuffers method of this shape (a wrapper
// that counts or limits writes keeps the vectored send loop by forwarding to net.Buffers.WriteTo on the conn it wraps).
type vectorWriter interface {
	WriteBuffers(bufs *net.Buffers) (int64, error)
}

// netVectorWriter is the vectorWriter of a *net.TCPConn or *net.UnixConn: net.Buffers.WriteTo uses writev on them.
type netVectorWriter struct {
	conn net.Conn
}

func (w netVectorWriter) WriteBuffers(bufs *net.Buffers) (int64, error) { return bufs.WriteTo(w.conn) }

// vectorWriterFor returns conn's vectorWriter, or nil when conn has no vectored write (tls.Conn, websocket and ssh
// adapters, pipes): those get the staging path.
func vectorWriterFor(conn net.Conn) vectorWriter {
	switch c := conn.(type) {
	case vectorWriter:
		return c
	case *net.TCPConn, *net.UnixConn:
		return netVectorWriter{conn: c}
	}
	return nil
}

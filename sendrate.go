package yamux

import (
	"math"
	"sync/atomic"
	"time"
)

const (
	// sendQueueDelay is the target delay of the send queue's data lane: its byte budget is the measured send rate times
	// sendQueueDelay (clamped, see sendRate), so the bytes the lane holds take about sendQueueDelay to reach the
	// connection at the measured rate. That is part of what a newly active stream's message waits behind. It does not
	// bound the batch the send loop is already writing (up to maxBatchBytes, or one frame when larger), the senders
	// parked ahead of the message in the data wait list (one frame per flooding stream at most: the arrival-order
	// hand-off), nor what the kernel's send buffer holds: those come on top, and on a slow link the fixed batch is the
	// largest part (256 KiB is 2 s at 1 Mbps).
	sendQueueDelay = 100 * time.Millisecond

	// sendRateWindow is how much busy time (time inside the send loop's write calls) one rate sample aggregates. A
	// single batch says little: a 12-byte frame that returns in 2 us claims 6 MB/s, one stuck behind a full socket
	// buffer for 50 ms claims 240 B/s. Over a window the write calls that block are the connection draining, so bytes /
	// busy time is the drain rate; writes that do not block add bytes and almost no busy time, which reads as a rate far
	// over the one that maps to the largest budget and leaves the budget at its maximum, as it should be when the
	// connection is not the bottleneck. A window never closes before this much busy time, but closes at the end of the
	// batch that reaches it, so on a slow link a window is one batch (a 256 KiB batch is 0.2 s at 10 Mbps). Measured on
	// a token-bucket link (TestBudgetSeries): at 10 ms the 10 Mbps budget dipped up to 18% under the rate's and once
	// fell to 497 KiB at 100 Mbps, where the rate's budget is far over the maximum; 25 and 50 ms dipped less, and 50 ms
	// took twice as long to climb back to the maximum when the limit was lifted. A window that opens with the fast
	// writes of a lifted limit and closes on a slow batch still reads fast, so a newly imposed limit shows from the
	// second window on (about 0.4 s at 10 Mbps).
	sendRateWindow = 25 * time.Millisecond

	// sendRateWeight is the weight of a new window's sample in the smoothed rate (an EWMA): rate += weight x (sample -
	// rate). Samples are clamped to the rates the budget can express first, so a drop from an unlimited link to a slow
	// one moves the budget within a few windows rather than decaying from a near-infinite rate. Measured at 10 Mbps
	// (TestBudgetSeries, 25 ms windows): one half took the budget from 512 KiB to within 10% of the rate's (122 KiB) in
	// five windows (about 0.8 s) with no overshoot or oscillation; one quarter was still 18% high after 2 s; one (no
	// smoothing) settled in one window and held within 5% on the token bucket, which has almost no noise to remove, but
	// a real link's windows vary more, and one half halves a single odd window's effect at the cost of a few windows.
	sendRateWeight = 0.5
)

// pinSendBudget is a test hook: while it is set, sessions created afterwards keep the data lane's byte budget at
// sendQueueBytes, as before the budget adapted. Only benchmarks set it, to compare against the fixed budget.
var pinSendBudget atomic.Bool

// sendRate estimates the connection's drain rate from the send loop's batch writes and turns it into the data lane's
// byte budget: rate x sendQueueDelay, clamped to [floor, ceil]. It is owned by the send loop and not safe for concurrent
// use. update is pure arithmetic (no clock, no connection), so it is tested on its own.
type sendRate struct {
	// floor and ceil clamp the budget: ceil is sendQueueBytes, floor one frame of the session's configured size (at most
	// ceil), so the lane can always hold a whole frame.
	floor, ceil int
	// bytes and busy accumulate the current window: wire bytes written and time spent inside the write calls.
	bytes int64
	busy  time.Duration
	// rate is the smoothed rate in bytes per second, valid once primed (the first window closed).
	rate   float64
	primed bool
}

// newSendRate returns an estimator whose budget is clamped to [floor, ceil]. A floor above ceil is lowered to ceil.
func newSendRate(floor, ceil int) sendRate {
	return sendRate{floor: min(floor, ceil), ceil: ceil}
}

// update adds one batch write of bytes wire bytes that spent busy inside the write calls. When the window then holds
// sendRateWindow of busy time it closes: its sample (bytes / busy, clamped to the rates the budget can express) is
// smoothed into the rate, and update returns the new budget and true. Otherwise it returns 0 and false. A negative
// bytes or busy counts as 0. The caller must not pass a failed write.
func (r *sendRate) update(bytes int, busy time.Duration) (budget int, ok bool) {
	if bytes > 0 {
		r.bytes += int64(bytes)
	}
	if busy > 0 {
		r.busy += busy
	}
	if r.busy < sendRateWindow {
		return 0, false
	}
	// busy >= sendRateWindow > 0 here, so the division is defined; the clamp keeps one extreme window from dragging
	// the smoothed rate past what the budget can show.
	sample := float64(r.bytes) / r.busy.Seconds()
	sample = math.Max(r.rateFor(r.floor), math.Min(sample, r.rateFor(r.ceil)))
	r.bytes, r.busy = 0, 0
	if !r.primed {
		r.rate, r.primed = sample, true
	} else {
		r.rate += sendRateWeight * (sample - r.rate)
	}
	return r.budget(), true
}

// budget returns the byte budget for the smoothed rate: rate x sendQueueDelay clamped to [floor, ceil], and ceil
// before the first window closed.
func (r *sendRate) budget() int {
	if !r.primed {
		return r.ceil
	}
	b := int(math.Round(r.rate * sendQueueDelay.Seconds()))
	return max(r.floor, min(b, r.ceil))
}

// rateFor is the rate whose budget is b bytes.
func (r *sendRate) rateFor(b int) float64 {
	return float64(b) / sendQueueDelay.Seconds()
}

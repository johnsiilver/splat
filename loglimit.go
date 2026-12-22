package yamux

import (
	"fmt"
	"sync/atomic"
	"time"
)

// logInterval is how often a logGate lets a line through.
const logInterval = time.Second

// logGate rate-limits one log site that a remote peer can trigger once per frame it sends: it lets one line through
// per logInterval and counts the lines it held back, so the next line that passes can say how many it stands for.
// The zero value is ready to use and lets the first line through. It is safe for concurrent use.
type logGate struct {
	// next is the earliest time, in Unix nanoseconds, at which the next line may pass.
	next atomic.Int64
	// suppressed counts the lines held back since the last one that passed.
	suppressed atomic.Uint64
}

// allow reports whether a line logged at now may be emitted. When it may, suppressed is the number of lines held back
// since the previous line that passed, and the count starts over; when it may not, the line is counted.
func (g *logGate) allow(now time.Time) (ok bool, suppressed uint64) {
	n := now.UnixNano()
	next := g.next.Load()
	if n < next || !g.next.CompareAndSwap(next, n+int64(logInterval)) {
		g.suppressed.Add(1)
		return false, 0
	}
	return true, g.suppressed.Swap(0)
}

// message returns msg, with the count of lines held back appended when there are any, and whether it may be logged
// at now (see allow).
func (g *logGate) message(now time.Time, msg string) (string, bool) {
	ok, suppressed := g.allow(now)
	switch {
	case !ok:
		return "", false
	case suppressed > 0:
		return fmt.Sprintf("%s (%d similar suppressed)", msg, suppressed), true
	}
	return msg, true
}

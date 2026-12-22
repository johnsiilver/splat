//go:build copycount

package copycount

import "sync/atomic"

// Enabled reports a copycount build: the hooks count.
const Enabled = true

var (
	threshold   atomic.Int64
	gets        atomic.Int64
	bytes       [NumSites]atomic.Int64
	dataBytes   atomic.Int64
	directBytes atomic.Int64
	ownedBytes  atomic.Int64
)

// Start sets the threshold under which Get and Copy ignore a length. A threshold of 0 counts nothing.
func Start(min int) { threshold.Store(int64(min)) }

// Get records a pooled buffer taken for length bytes.
func Get(length int) {
	if t := threshold.Load(); t > 0 && int64(length) >= t {
		gets.Add(1)
	}
}

// Copy records n bytes copied at site.
func Copy(site Site, n int) {
	if t := threshold.Load(); t > 0 && int64(n) >= t {
		bytes[site].Add(int64(n))
	}
}

// Arrival records a yamux DATA frame of length bytes.
func Arrival(length int) {
	if length >= DirectMin {
		dataBytes.Add(int64(length))
	}
}

// Direct records n bytes of a DATA frame that yamux read straight into a parked reader's buffer (plan D4-a).
func Direct(n int) { directBytes.Add(int64(n)) }

// Owned records a DATA frame of n bytes that yamux handed up whole with Stream.ReadOwned (plan D4-a+).
func Owned(n int) {
	if n >= DirectMin {
		ownedBytes.Add(int64(n))
	}
}

// Snapshot returns the counters now.
func Snapshot() Counts {
	c := Counts{Gets: gets.Load(), DataBytes: dataBytes.Load(), DirectBytes: directBytes.Load(), OwnedBytes: ownedBytes.Load()}
	for i := range bytes {
		c.Bytes[i] = bytes[i].Load()
	}
	return c
}

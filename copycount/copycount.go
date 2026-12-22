// Package copycount counts what the RPC data path does with payload-sized pooled buffers, for the copy-count suite
// (rpc/internal/copyceil). The heap profile that suite reads cannot see a copy into a pooled buffer, because such a copy
// allocates nothing; this package is how it sees one.
//
// In a build with the copycount tag the hooks count: Get records a pooled buffer taken for a payload-sized length, Copy
// records the bytes one instrumented copy site moved, Arrival records a yamux DATA frame, Direct the bytes yamux read
// straight into a parked reader's buffer, and Owned a DATA frame handed up whole by Stream.ReadOwned. In every other
// build the hooks are empty functions the compiler inlines away, and Enabled is false.
//
// Only lengths of at least the threshold that Start sets count, so the small frames every round trip carries (opens,
// acks, window updates) do not. The counters are process-wide: a test that reads them must be the only traffic in the
// process while it measures.
//
// goproc copy: copied unchanged from claw's languages/go/internal/copycount for the yamux copy (see ../doc.go). Only
// the yamux sites (YamuxSend, SegmentRead) and the Arrival/Direct/Owned hooks are reached in goproc; without the
// copycount build tag every hook is an empty function.
package copycount

import "github.com/gostdlib/base/values/sizes"

// DirectMin is the smallest read a yamux reader parks for and the smallest DATA frame delivered straight into a parked
// reader's buffer (plan D4-a): yamux's directMin. Arrival and Owned count only frames of at least this length.
const DirectMin = 4 * sizes.KiB

// Site is an instrumented copy site on the data path.
//
//go:generate go tool github.com/gostdlib/base/values/generators/stringer -type=Site -linecomment
type Site uint8

const (
	// UnknownSite is the zero Site; no hook records it.
	UnknownSite Site = 0 // unknown
	// FrameBuild is MarshalPayloadMsg copying the payload into a pooled RPC frame.
	FrameBuild Site = 1 // frame build
	// YamuxSend is yamux sendMsg copying a DATA frame body into a pooled send buffer.
	YamuxSend Site = 2 // yamux send
	// BatcherConcat is the batcher concatenating queued writes into a pooled batch buffer.
	BatcherConcat Site = 3 // batcher concat
	// SegmentRead is yamux segmentedBuffer.Read copying received bytes out to the reader's buffer.
	SegmentRead Site = 4 // segment read
	// StreamWriteBuf is the server stream writer appending a message to its pooled coalescing buffer.
	StreamWriteBuf Site = 5 // stream writebuf
	// Control is the copy a positive control injects, so the suite can prove a row sees one more copy.
	Control Site = 6 // control
	// OwnedCopy is the runtime copying bytes it may not keep (a caller's message, an interceptor's or a raw handler's
	// slice, an interim heap response) once into an owned pooled buffer it can hand over (Z3, rule W3).
	OwnedCopy Site = 7 // owned copy
	// BinlogBuffer is a BufferedFileSink appending a record to its reused buffer: the one copy buffering is (zero-copy
	// Z9, row G-TCP-U-BINLOG-BUF, a documented exception). The unbuffered FileSink copies nothing.
	BinlogBuffer Site = 8 // binlog buffer
)

// NumSites is the number of Site values, UnknownSite included.
const NumSites = 9

// Counts is a snapshot of the counters.
type Counts struct {
	// Gets is the number of pooled buffers taken for a length of at least the threshold.
	Gets int64
	// Bytes is the bytes each site copied, in copies of at least the threshold, indexed by Site.
	Bytes [NumSites]int64
	// DataBytes is the bytes of yamux DATA frames of at least DirectMin that arrived.
	DataBytes int64
	// DirectBytes is the part of DataBytes that yamux read straight into a parked reader's buffer (plan D4-a).
	DirectBytes int64
	// OwnedBytes is the part of DataBytes that Stream.ReadOwned handed up as whole segments (plan D4-a+).
	OwnedBytes int64
}

// Sub returns c minus o, counter by counter.
func (c Counts) Sub(o Counts) Counts {
	out := Counts{Gets: c.Gets - o.Gets, DataBytes: c.DataBytes - o.DataBytes, DirectBytes: c.DirectBytes - o.DirectBytes, OwnedBytes: c.OwnedBytes - o.OwnedBytes}
	for i := range c.Bytes {
		out.Bytes[i] = c.Bytes[i] - o.Bytes[i]
	}
	return out
}

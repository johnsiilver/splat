// Package buffers provides size-class byte buffer pools: one pool for each power of two, 2^0..2^31. Get lends a buffer
// to an owner and returns a Buffer, a handle that records that owner; every use of the Buffer checks it. A use after
// Release, a second Release, or a use through a handle from before a Transfer panics. In a clawpoison build, Release
// fills the array with pooled.PoisonByte.
//
// The Buffer API (Get, Bytes, Release, IsZero, Transfer, XXXSetBytes, XXXOwned) was copied from claw
// (languages/go/buffers). The size classes, and the class arithmetic in nextLogBase2 and prevLogBase2, come from the
// yamux frame pool that was this module's pool package: a fork of github.com/libp2p/go-buffer-pool v0.0.2 (MIT, see
// LICENSE-go-buffer-pool in this directory), by way of claw's languages/go/rpc/transport/internal/pool. Power-of-two
// classes waste at most half a buffer, where the 4x steps the claw table had (256 B, 1, 4, 16, 64, 256 KiB, 1, 4,
// 10 MiB) wasted up to three quarters.
//
// No class pool has a channel buffer (sync.WithBuffer): every Get and Put of a buffered pool goes through that one
// channel, whose lock every goroutine in the process shares, where the sync.Pool beneath keeps a cache per P.
package buffers

import (
	"math"
	"math/bits"
	"strconv"

	"github.com/gostdlib/base/concurrency/sync"
	"github.com/gostdlib/base/context"

	"github.com/johnsiilver/splat/copycount"
	"github.com/johnsiilver/splat/pooled"
)

// MaxLength is the largest array that a released Buffer gives back to a pool. Get serves a longer length with an exact
// array, and Release gives that array to the GC; the handle still goes back to a pool.
const MaxLength = math.MaxInt32

// numClasses is the number of class pools, one for each power of two, 2^0..2^31.
const numClasses = 32

// Buffer is a handle on a pooled byte buffer. Copies of a Buffer are one capability: release it once. A second Release,
// or a read after Release, through any copy panics. The zero Buffer holds nothing: Bytes returns nil and Release does
// nothing. A Buffer can be dropped without Release; its array then goes to the GC.
type Buffer struct {
	h pooled.Handle[block]
}

// block is what the class pools hold. Reset keeps the array and sets the length to 0.
type block struct {
	data []byte
}

// Reset implements sync.Resetter.
func (b *block) Reset() { b.data = b.data[:0] }

// classes holds one pool per power of two. A block's array is made by the first Get that needs it and is kept across
// reuse. Each pool has its own OTEL name, "buffers.class.<capacity>".
var classes = newClasses()

// newClasses makes the class pools.
func newClasses() [numClasses]*sync.OwnedPool[block] {
	var c [numClasses]*sync.OwnedPool[block]
	for i := 0; i < numClasses; i++ {
		c[i] = sync.NewOwnedPool[block](context.Background(), "buffers.class."+strconv.Itoa(1<<i), func() block { return block{} })
	}
	return c
}

// Get returns a buffer of length size owned by owner (from sync.NextOwner, or from a holder that drew one). It takes the
// buffer from the smallest class that fits size, so its capacity is size rounded up to a power of two; a size over
// MaxLength takes a handle from the largest class and gets an exact array. A size of 0 (or less) returns a buffer of
// length 0 from the smallest class, never the zero Buffer.
func Get(ctx context.Context, owner sync.OwnerID, size int) Buffer {
	copycount.Get(size)
	size = max(size, 0)
	idx := getIndex(size)
	h := pooled.Take(ctx, classes[idx], owner)
	blk := h.Ptr()
	switch {
	case size > MaxLength:
		blk.data = make([]byte, size)
	case cap(blk.data) < size:
		blk.data = make([]byte, 1<<idx)[:size]
	default:
		blk.data = blk.data[:size]
	}
	return Buffer{h: h}
}

// Bytes returns the buffer's bytes, or nil for the zero Buffer. It panics after Release or Transfer.
func (b Buffer) Bytes() []byte {
	if b.h.IsZero() {
		return nil
	}
	return b.h.Ptr().data
}

// Release poisons the array in a clawpoison build and returns the buffer to its pool. The zero Buffer does nothing.
//
// The buffer is filed by the capacity its bytes actually have, not by the size that was asked for when it was taken: the
// largest class no bigger than that capacity. A holder that grows past the class it was given (XXXSetBytes) leaves a
// larger array, and returning that to the class it came from would hand a large array to the next caller asking for a
// small one while the large class stayed empty. An array over MaxLength goes to the GC; the handle still goes back, so a
// second Release still panics.
func (b Buffer) Release(ctx context.Context) {
	if b.h.IsZero() {
		return
	}
	// Ptr checks the owner before anything touches the array: a stale Release panics here and cannot poison an array
	// that now belongs to another owner.
	blk := b.h.Ptr()
	pooled.Poison(blk.data)
	if !keepArray(cap(blk.data)) {
		blk.data = nil
	}
	b.h.Put(ctx, classes[releaseIndex(cap(blk.data))])
}

// IsZero reports whether b holds no buffer.
func (b Buffer) IsZero() bool { return b.h.IsZero() }

// Transfer gives the buffer to newOwner and returns the handle of newOwner. After Transfer, b and every copy of b panic
// on use. It panics on the zero Buffer.
func (b Buffer) Transfer(newOwner sync.OwnerID) Buffer { return Buffer{h: b.h.Transfer(newOwner)} }

// XXXOwned reports whether b still owns its buffer: false after Release, after Transfer moved it to another owner, and
// for the zero Buffer. It never panics and reads no bytes, so it is safe while another owner uses the buffer.
//
// Deprecated: Not deprecated, but internal: yamux tests use it to see when a buffer a stream kept went back to its pool.
func (b Buffer) XXXOwned() bool { return b.h.XXXOwnedBy() }

// XXXSetBytes makes p the buffer's bytes. Release then files the buffer by cap(p). It panics after Release or Transfer.
//
// Deprecated: Not deprecated, but internal: the yamux receive buffer calls it to trim a segment after a short read and
// to extend a coalesced segment.
func (b Buffer) XXXSetBytes(p []byte) { b.h.Ptr().data = p }

// keepArray reports whether a released buffer's array of this capacity goes back to a pool. A larger array goes to the
// GC; the handle still goes back.
func keepArray(capacity int) bool { return capacity <= MaxLength }

// getIndex returns the class Get takes a buffer of size bytes from: the smallest class that fits it (class 0 for a size
// of 0 or 1), or the largest class for a size over MaxLength.
func getIndex(size int) int {
	switch {
	case size <= 1:
		return 0
	case size > MaxLength:
		return numClasses - 1
	}
	return int(nextLogBase2(uint32(size)))
}

// releaseIndex returns the class that a released buffer of this capacity is filed under: the largest class no bigger
// than capacity. A handle with no array (capacity 0) goes to class 0, whose arrays are 1 byte, so the Get that takes it
// makes a small array.
func releaseIndex(capacity int) int {
	if capacity == 0 {
		return 0
	}
	return int(prevLogBase2(uint32(capacity)))
}

// Log of base two, round up (for v > 0).
func nextLogBase2(v uint32) uint32 {
	return uint32(bits.Len32(v - 1))
}

// Log of base two, round down (for v > 0)
func prevLogBase2(num uint32) uint32 {
	next := nextLogBase2(num)
	if num == (1 << uint32(next)) {
		return next
	}
	return next - 1
}

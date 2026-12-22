package transport

import (
	"net"

	"github.com/gostdlib/base/concurrency/sync"
	"github.com/gostdlib/base/context"

	"github.com/johnsiilver/splat/buffers"
)

// MaxPad is the most pad bytes a Vec carries: a frame pads its payload to an 8-byte boundary.
const MaxPad = 7

// zeroPad is the source of every Vec's pad bytes. It is never written.
var zeroPad [MaxPad + 1]byte

// Vec is one RPC frame handed to a transport as parts: a head in a small owned buffer, a body (the payload) and up to
// MaxPad zero pad bytes after it. The body is either handed over (its owner buffer moves with the Vec and the transport
// releases it after the write, rule W1) or borrowed (the transport fires done exactly once after the write, the failure
// or the shutdown drain, and the sharer releases the buffer after the last completion, rule W7); never both.
//
// A Vec given to WriteVec, VecWriter.WriteVec or a batcher belongs to the callee from the call, also when the call
// returns an error. The zero Vec holds nothing.
type Vec struct {
	head  buffers.Buffer
	owner buffers.Buffer
	body  []byte
	done  func()
	pad   int
	// hook, set only by tests (XXXWithReleaseHook), runs after Release ended the Vec.
	hook func()
}

// NewOwnedVec returns a Vec that hands over head and body: the transport releases both after the write. body may be the
// zero Buffer (an empty payload). pad must be in [0, MaxPad].
func NewOwnedVec(head, body buffers.Buffer, pad int) Vec {
	checkPad(pad)
	return Vec{head: head, owner: body, pad: pad}
}

// NewBorrowedVec returns a Vec that hands over head and borrows body: the transport fires done exactly once when the
// write of body completed, failed or was dropped by a shutdown, and never releases body. done must not be nil. pad must
// be in [0, MaxPad].
func NewBorrowedVec(head buffers.Buffer, body []byte, done func(), pad int) Vec {
	checkPad(pad)
	if done == nil {
		panic("transport: NewBorrowedVec with a nil completion")
	}
	return Vec{head: head, body: body, done: done, pad: pad}
}

func checkPad(pad int) {
	if pad < 0 || pad > MaxPad {
		panic("transport: Vec pad out of range")
	}
}

// IsZero reports whether v holds nothing.
func (v Vec) IsZero() bool {
	return v.head.IsZero() && v.owner.IsZero() && v.body == nil && v.done == nil && v.pad == 0
}

// Borrowed reports whether v borrows its body (it carries a completion instead of an owner).
func (v Vec) Borrowed() bool { return v.done != nil }

// Head returns the head bytes. It panics after the Vec was handed over (owner check).
func (v Vec) Head() []byte { return v.head.Bytes() }

// Body returns the payload bytes. For a handed-over body it panics after the Vec was handed over (owner check).
func (v Vec) Body() []byte {
	if v.done != nil {
		return v.body
	}
	return v.owner.Bytes()
}

// Pad returns the pad bytes (zeros). The slice's capacity is its length, so an append to it copies rather than writing
// into zeroPad, which every Vec of the process shares.
func (v Vec) Pad() []byte { return zeroPad[:v.pad:v.pad] }

// Len returns the frame length: head + body + pad.
func (v Vec) Len() int { return len(v.Head()) + len(v.Body()) + v.pad }

// Take moves v to a new owner and returns the new Vec: every earlier copy of v panics on use from here (the owner
// check of its buffers). A transport calls it at the hand-over, so a caller that touches its Vec after the call dies
// instead of reading or writing bytes the transport is sending.
func (v Vec) Take() Vec {
	if v.done != nil && !v.owner.IsZero() {
		panic("transport: a Vec with both an owner and a completion")
	}
	if !v.head.IsZero() {
		v.head = v.head.Transfer(sync.NextOwner())
	}
	if !v.owner.IsZero() {
		v.owner = v.owner.Transfer(sync.NextOwner())
	}
	return v
}

// Release ends v: it releases the head and a handed-over body and fires a borrowed body's completion. It is the one
// exit of every Vec and must run exactly once.
func (v Vec) Release(ctx context.Context) {
	v.head.Release(ctx)
	v.owner.Release(ctx)
	if v.done != nil {
		v.done()
	}
	if v.hook != nil {
		v.hook()
	}
}

// XXXWithReleaseHook returns v with f run after its Release. Tests use it to see when, and how often, a transport ends
// a Vec.
//
// Deprecated: Not deprecated, but internal: tests only.
func XXXWithReleaseHook(v Vec, f func()) Vec {
	v.hook = f
	return v
}

// AppendBuffers appends v's non-empty parts to bufs.
func (v Vec) AppendBuffers(bufs net.Buffers) net.Buffers {
	if h := v.Head(); len(h) > 0 {
		bufs = append(bufs, h)
	}
	if b := v.Body(); len(b) > 0 {
		bufs = append(bufs, b)
	}
	if v.pad > 0 {
		bufs = append(bufs, v.Pad())
	}
	return bufs
}

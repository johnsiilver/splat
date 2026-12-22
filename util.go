package yamux

import (
	"fmt"
	"io"

	gsync "github.com/gostdlib/base/concurrency/sync"
	gcontext "github.com/gostdlib/base/context"
	"github.com/gostdlib/base/values/sizes"

	"github.com/johnsiilver/splat/buffers"
	"github.com/johnsiilver/splat/copycount"
	"github.com/johnsiilver/splat/errors"
)

// asyncNotify is used to signal a waiting goroutine
func asyncNotify(ch chan struct{}) {
	select {
	case ch <- struct{}{}:
	default:
	}
}

// The segmented buffer looks like:
//
//	|     data      | empty space       |
//	 < window (10)                     >
//	 < len (5)     > < cap (5)         >
//
// As data is read, the buffer gets updated like so:
//
//	|     data   | empty space       |
//	 < window (8)                   >
//	 < len (3)  > < cap (5)         >
//
// It can then grow as follows (given a "max" of 10):
//
//	|     data   | empty space          |
//	 < window (10)                     >
//	 < len (3)  > < cap (7)            >
//
// Data can then be written into the empty space, expanding len,
// and shrinking cap:
//
//	|     data       | empty space      |
//	 < window (10)                     >
//	 < len (5)      > < cap (5)        >
type segmentedBuffer struct {
	cap uint32
	len uint32
	bm  gsync.Mutex
	// owner owns every segment in b: the receive loop takes each segment with it in Append, and Read releases it under
	// bm. It comes from sync.NextOwner.
	owner gsync.OwnerID
	// read position in b[bPos].
	readPos int
	// bPos is an index in b slice. If bPos == len(b), it means that buffer is empty.
	bPos int
	// b is used as a growable buffer. Each Append adds a segment to the end of b, or extends the last one.
	// If there is no space available at the end of the buffer (len(b) == cap(b)), but it has space
	// at the beginning (bPos > 0 and at least 1/4 of the buffer is empty), data inside b is shifted to the beginning.
	// Each Read reads from b[bPos], and releases it and increments bPos if b[bPos] was fully read; take hands a whole
	// segment to its caller instead. Segments left in b when the stream closes are dropped handles: their arrays go to
	// the GC.
	//
	// A DATA frame larger than coalesceMax is a segment of its own of exactly the frame's length (plan D4-a+ 2), so take
	// can hand it up as the caller's own buffer. Frames of at most coalesceMax bytes are coalesced: each is appended to
	// the last segment when that segment was started by such a frame (tailOpen) and has spare capacity, else it starts a
	// new segment taken with capacity coalesceSeg. One pooled buffer per tiny frame would hold a 256-byte class array
	// per byte of window charged (about 280x the window for one-byte frames).
	b []buffers.Buffer
	// tailOpen reports that the last segment of b is still unread in b and was started by a frame of at most
	// coalesceMax bytes, so the next such frame may extend it. A large frame's segment, or a segment Read released or
	// take handed away, is never extended.
	tailOpen bool
}

const (
	// coalesceMax is the largest DATA frame that Append coalesces into a shared segment instead of giving it a segment
	// of its own.
	coalesceMax = sizes.KiB
	// coalesceSeg is the capacity of a segment that coalesced frames share.
	coalesceSeg = 4 * sizes.KiB
)

// NewSegmentedBuffer allocates a ring buffer.
func newSegmentedBuffer(initialCapacity uint32) segmentedBuffer {
	return segmentedBuffer{cap: initialCapacity, owner: gsync.NextOwner(), b: make([]buffers.Buffer, 0, 16)}
}

// Len is the amount of data in the receive buffer.
func (s *segmentedBuffer) Len() uint32 {
	s.bm.Lock()
	defer s.bm.Unlock()
	return s.len
}

// If the space to write into + current buffer size has grown to half of the window size,
// grow up to that max size, and indicate how much additional space was reserved.
func (s *segmentedBuffer) GrowTo(max uint32, force bool) (bool, uint32) {
	s.bm.Lock()
	defer s.bm.Unlock()

	currentWindow := s.cap + s.len
	if currentWindow >= max {
		return force, 0
	}
	delta := max - currentWindow

	if delta < (max/2) && !force {
		return false, 0
	}

	s.cap += delta
	return true, delta
}

// Read copies buffered bytes into b, across as many queued segments as fit, under one hold of bm: a reader with a large
// buffer gets everything queued in one call, not one segment per call. Each segment it reads to the end is released.
// It returns io.EOF only when nothing is buffered, else n > 0 (for a non-empty b) and a nil error. ctx is the session's
// context, for the released segments.
func (s *segmentedBuffer) Read(ctx gcontext.Context, b []byte) (int, error) {
	return s.read(ctx, b, true)
}

// readSegment is Read that stops at the end of the segment it reads from, so a read of a frame of more than coalesceMax
// bytes (a segment of its own) never runs into the next frame's bytes. Coalesced small frames share a segment, which
// may span a message boundary: ReadDirect's caller bounds a read by its buffer's length.
func (s *segmentedBuffer) readSegment(ctx gcontext.Context, b []byte) (int, error) {
	return s.read(ctx, b, false)
}

// read is Read when span, else readSegment.
func (s *segmentedBuffer) read(ctx gcontext.Context, b []byte, span bool) (int, error) {
	s.bm.Lock()
	defer s.bm.Unlock()
	if s.bPos == len(s.b) {
		return 0, io.EOF
	}
	n := 0
	for n < len(b) && s.bPos < len(s.b) {
		data := s.b[s.bPos].Bytes()[s.readPos:]
		m := copy(b[n:], data)
		copycount.Copy(copycount.SegmentRead, m)
		n += m
		if m < len(data) {
			s.readPos += m
			break
		}
		s.b[s.bPos].Release(ctx)
		s.b[s.bPos] = buffers.Buffer{}
		s.bPos++
		s.readPos = 0
		if !span {
			break
		}
	}
	if s.bPos == len(s.b) {
		// The tail segment was released: the next small frame must not extend it.
		s.tailOpen = false
	}
	s.len -= uint32(n)
	return n, nil
}

// take hands the next segment to a new owner when it is whole (nothing of it read yet) and exactly n bytes long, and
// reports whether it did. It does Read's half of the accounting (len -= n), never cap: the segment went through Append,
// which already took it from cap (plan D4-a+ 5, R2-06).
func (s *segmentedBuffer) take(n int) (buffers.Buffer, bool) {
	s.bm.Lock()
	defer s.bm.Unlock()
	if s.bPos == len(s.b) || s.readPos != 0 || len(s.b[s.bPos].Bytes()) != n {
		return buffers.Buffer{}, false
	}
	seg := s.b[s.bPos].Transfer(gsync.NextOwner())
	s.b[s.bPos] = buffers.Buffer{}
	s.bPos++
	s.len -= uint32(n)
	if s.bPos == len(s.b) {
		// seg was the last segment: the next small frame must not extend a buffer the caller now owns.
		s.tailOpen = false
	}
	return seg, true
}

// reserve takes n bytes from cap for a DATA frame read straight into a parked reader's buffer, after checkOverflow
// passed for the frame: Append's half of the accounting, never len, since the bytes never enter the buffer (plan
// D4-a+ 5). The reader's Read then sends the window update as it does for buffered bytes.
func (s *segmentedBuffer) reserve(n uint32) {
	s.bm.Lock()
	defer s.bm.Unlock()
	s.cap -= n
}

// checkOverflow returns an error matching ErrRecvWindowExceeded, naming the numbers, when a DATA frame of l bytes does
// not fit what is left of the receive window. ctx is the session's.
func (s *segmentedBuffer) checkOverflow(ctx gcontext.Context, l uint32) error {
	s.bm.Lock()
	remain := s.cap
	s.bm.Unlock()
	if remain < l {
		return errors.E(ctx, errors.CatProtocol, errors.TypeRecvWindowExceeded, fmt.Errorf("recv window exceeded (remain: %d, recv: %d)", remain, l))
	}
	return nil
}

// Append reads a DATA frame of length bytes from input into the buffer. scratch, at least coalesceMax bytes long, is
// the receive loop's own array: a frame of at most coalesceMax bytes is read into it and then copied into the buffer
// under bm, because a concurrent Read may release the last segment at any moment and bm must not be held across the
// blocking read from the connection. A short read keeps, and accounts, the bytes it got, and returns the read's error.
// ctx is the session's context, for the segments it takes from the buffer pool.
func (s *segmentedBuffer) Append(ctx gcontext.Context, input io.Reader, length uint32, scratch []byte) error {
	if err := s.checkOverflow(ctx, length); err != nil {
		return err
	}
	if length <= coalesceMax {
		return s.appendSmall(ctx, input, scratch[:length])
	}

	dst := buffers.Get(ctx, s.owner, int(length))
	n, err := io.ReadFull(input, dst.Bytes())
	if err == io.EOF {
		err = io.ErrUnexpectedEOF
	}
	if n == 0 {
		// Nothing was read, so dst never left this function.
		dst.Release(ctx)
		return err
	}
	if n < int(length) {
		dst.XXXSetBytes(dst.Bytes()[:n])
	}
	s.bm.Lock()
	defer s.bm.Unlock()
	s.account(n)
	s.push(dst)
	s.tailOpen = false
	return err
}

// appendSmall is Append for a frame of at most coalesceMax bytes: it reads the frame into p (the scratch array), then
// extends the last segment with it when tailOpen and that segment has room, else starts a segment of capacity
// coalesceSeg that later small frames can extend.
func (s *segmentedBuffer) appendSmall(ctx gcontext.Context, input io.Reader, p []byte) error {
	n, err := io.ReadFull(input, p)
	if err == io.EOF {
		err = io.ErrUnexpectedEOF
	}
	if n == 0 {
		return err
	}
	p = p[:n]
	s.bm.Lock()
	defer s.bm.Unlock()
	s.account(n)
	if s.tailOpen {
		tail := s.b[len(s.b)-1]
		if tb := tail.Bytes(); cap(tb)-len(tb) >= n {
			tail.XXXSetBytes(append(tb, p...))
			return err
		}
	}
	seg := buffers.Get(ctx, s.owner, coalesceSeg)
	seg.XXXSetBytes(append(seg.Bytes()[:0], p...))
	s.push(seg)
	s.tailOpen = true
	return err
}

// account does Append's half of the accounting for n bytes that entered the buffer: len += n, cap -= n. bm is held.
func (s *segmentedBuffer) account(n int) {
	s.len += uint32(n)
	s.cap -= uint32(n)
}

// push adds seg to the end of b, first reclaiming the space before bPos when b is full. bm is held.
func (s *segmentedBuffer) push(seg buffers.Buffer) {
	// s.b has no available space at the end, but has space at the beginning
	if len(s.b) == cap(s.b) && s.bPos > 0 {
		switch {
		case s.bPos == len(s.b):
			// the buffer is empty, so just move pos
			s.bPos = 0
			s.b = s.b[:0]
		case s.bPos > cap(s.b)/4:
			// at least 1/4 of buffer is empty, so shift data to the left to free space at the end
			copied := copy(s.b, s.b[s.bPos:])
			// clear references to copied data
			for i := copied; i < len(s.b); i++ {
				s.b[i] = buffers.Buffer{}
			}
			s.b = s.b[:copied]
			s.bPos = 0
		}
	}
	s.b = append(s.b, seg)
}

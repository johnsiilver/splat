package yamux

import (
	"fmt"
	"io"
	"math"
	"sync/atomic"
	"time"

	gsync "github.com/gostdlib/base/concurrency/sync"

	"github.com/johnsiilver/splat/buffers"
	"github.com/johnsiilver/splat/copycount"
	"github.com/johnsiilver/splat/errors"
)

type streamState int

const (
	streamInit streamState = iota
	streamSYNSent
	streamSYNReceived
	streamEstablished
	streamFinished
)

type halfStreamState int

const (
	halfOpen halfStreamState = iota
	halfClosed
	halfReset
)

// Stream is used to represent a logical stream
// within a session.
type Stream struct {
	sendWindow uint32

	memorySpan MemoryManager

	id      uint32
	session *Session

	recvWindow uint32
	epochStart time.Time

	state                 streamState
	writeState, readState halfStreamState
	writeErr, readErr     error
	stateLock             gsync.Mutex

	recvBuf segmentedBuffer

	recvNotifyCh chan struct{}
	sendNotifyCh chan struct{}

	// slotMu guards slot. readData holds it while it decides whether to claim the slot, and the decision reads
	// recvBuf.Len under it, so a frame is never delivered direct while buffered bytes wait (lock order: slotMu, then
	// recvBuf.bm).
	slotMu gsync.Mutex
	// slot is the buffer of a reader parked in ReadDirect for direct delivery (plan D4-a).
	slot directSlot
	// directCh is signalled once a claimed slot's fill ended.
	directCh chan struct{}
	// directBytes counts the bytes read straight into a parked reader's buffer.
	directBytes atomic.Uint64

	readDeadline, writeDeadline pipeDeadline

	// flow is the stream's state in the session's send queue, guarded by the queue's lock.
	flow flow

	// backlogged is set while the stream waits in the session's accept backlog and has not been deleted (see
	// Session.enqueueAccept). Guarded by the session's streamLock.
	backlogged bool

	// sendMu is held by Write across queuing every DATA frame of its buffer (and by WriteVec across every frame of its
	// Vec), and taken and released at once by closeWrite before it queues the FIN: a data send already in flight when
	// the write half closes is queued before the FIN, never after, and the frames of one Write are never split by
	// another write's.
	sendMu gsync.Mutex

	// closeHook, when a test sets it, runs in closeWrite and CloseRead between notifyWaiting and the deadline expire,
	// so a test can see which of the two signals a parked operation acts on. Nil outside tests.
	closeHook func()

	// wakeHook, when a test sets it, runs in ReadDirect each time a reader that parked its buffer for direct delivery wakes,
	// before it takes the slot back, so a test can let frames arrive while the reader is between waking and unparking.
	// Nil outside tests.
	wakeHook func()
}

// newStream is used to construct a new stream within a given session for an ID.
// It assumes that a memory allocation has been obtained for the initialWindow.
func newStream(session *Session, id uint32, state streamState, initialWindow uint32, memorySpan MemoryManager) *Stream {
	s := &Stream{
		id:            id,
		session:       session,
		state:         state,
		sendWindow:    initialStreamWindow,
		readDeadline:  makePipeDeadline(),
		writeDeadline: makePipeDeadline(),
		memorySpan:    memorySpan,
		// Initialize the recvBuf with initialStreamWindow, not config.InitialStreamWindowSize.
		// The peer isn't allowed to send more data than initialStreamWindow until we've sent
		// the first window update (which will grant it up to config.InitialStreamWindowSize).
		recvBuf:      newSegmentedBuffer(initialWindow),
		recvWindow:   session.config.InitialStreamWindowSize,
		epochStart:   time.Now(),
		recvNotifyCh: make(chan struct{}, 1),
		sendNotifyCh: make(chan struct{}, 1),
		directCh:     make(chan struct{}, 1),
	}
	return s
}

// directSlot is the owned buffer a reader parked in ReadDirect published for direct delivery (plan D4-a). buf is the
// zero Buffer when no reader is parked; while one is, buf is a handle of the owner ReadDirect moved the caller's buffer
// to, so the caller's own handles panic on use. readData claims the slot for a DATA frame of at least directMin bytes
// that arrives while the receive buffer is empty, reads the frame straight into buf's bytes, and marks it filled with
// the bytes read (n) and the read's error.
//
// A reader that leaves while the slot is claimed and not yet filled (its deadline fired, or its read half was closed)
// marks it abandoned and never touches buf again: the stream keeps buf, the fill still lands in it, and the fill's end
// (fillDone, on success or error) clears the slot and releases buf to its pool, exactly once and never earlier, so the
// pool cannot lend it out while the receive loop can still write to it.
type directSlot struct {
	buf       buffers.Buffer
	claimed   bool
	filled    bool
	abandoned bool
	n         int
	err       error
}

// slotOutcome is what a parked reader finds when it takes its slot back.
type slotOutcome uint8

const (
	// unknownOutcome is the zero slotOutcome; unpark never returns it.
	unknownOutcome slotOutcome = 0
	// slotUnclaimed: no frame claimed the slot; it is cleared.
	slotUnclaimed slotOutcome = 1
	// slotFilled: a claimed fill ended; n and err are its result; the slot is cleared.
	slotFilled slotOutcome = 2
	// slotFilling: a claimed fill is still running; the reader must wait for it.
	slotFilling slotOutcome = 3
	// slotAbandoned: a claimed fill is still running and the reader gave the buffer up.
	slotAbandoned slotOutcome = 4
)

// park publishes buf in the slot when no reader is parked and the receive buffer is empty, and reports whether it did.
func (s *Stream) park(buf buffers.Buffer) bool {
	s.slotMu.Lock()
	defer s.slotMu.Unlock()
	if !s.slot.buf.IsZero() || s.recvBuf.Len() != 0 {
		return false
	}
	s.slot = directSlot{buf: buf}
	return true
}

// unpark takes the slot back for the reader that parked it. leaving is true when the reader returns whatever the slot
// holds (its deadline fired, or its read half closed): a fill still running is then abandoned.
func (s *Stream) unpark(leaving bool) (n int, err error, out slotOutcome) {
	s.slotMu.Lock()
	defer s.slotMu.Unlock()
	switch {
	case s.slot.filled:
		n, err = s.slot.n, s.slot.err
		s.slot = directSlot{}
		return n, err, slotFilled
	case s.slot.claimed && leaving:
		s.slot.abandoned = true
		return 0, nil, slotAbandoned
	case s.slot.claimed:
		return 0, nil, slotFilling
	}
	s.slot = directSlot{}
	return 0, nil, slotUnclaimed
}

// claim claims the slot for a DATA frame and returns its buffer, or nil when no reader is parked, a frame already
// claimed it, or the receive buffer holds bytes (those are read first: ordering).
func (s *Stream) claim() []byte {
	s.slotMu.Lock()
	defer s.slotMu.Unlock()
	if s.slot.buf.IsZero() || s.slot.claimed || s.recvBuf.Len() != 0 {
		return nil
	}
	s.slot.claimed = true
	return s.slot.buf.Bytes()
}

// fillDone ends a claimed fill with n bytes read and err, and wakes the reader. Every claimed fill ends here exactly
// once, whether it completed or failed (a short read when the session closes, a refused frame). An abandoned slot is
// cleared and its buffer released: its reader is gone, and the fill that could write to the buffer just ended. The
// release happens after slotMu is unlocked.
func (s *Stream) fillDone(n int, err error) {
	var drop buffers.Buffer
	s.slotMu.Lock()
	switch {
	case s.slot.abandoned:
		drop = s.slot.buf
		s.slot = directSlot{}
	default:
		s.slot.filled, s.slot.n, s.slot.err = true, n, err
	}
	s.slotMu.Unlock()
	drop.Release(s.session.ctx)
	asyncNotify(s.directCh)
}

// Session returns the associated stream session
func (s *Stream) Session() *Session {
	return s.session
}

// ReadProgress reports the bytes the stream's session has read from its connection (Session.ReadProgress): every
// stream of a session shares the count, since a pong for one stream can wait behind another stream's data.
func (s *Stream) ReadProgress() uint64 {
	return s.session.ReadProgress()
}

// StreamID returns the ID of this stream
func (s *Stream) StreamID() uint32 {
	return s.id
}

// Read is used to read from the stream.
//
// Once bytes have been read Read returns them with a nil error: a failed window-update send (the session ended, or
// the read deadline passed during the send) is not a read error, and the next Read reports the stream's terminal
// state. No window update is sent after the peer's FIN, since no more data can arrive. A zero-length Read returns
// (0, nil) at once.
//
// Read is an ordinary net.Conn read: it waits until bytes are buffered and copies them into b. It never hands b to the
// receive loop, so once Read returns, nothing in the package touches b again, also after ErrTimeout: the caller may
// reuse b at once (bufio.Reader, io.Copy and pooled buffers do). ReadDirect is the path that lets the receive loop read
// a DATA frame straight into the caller's buffer.
func (s *Stream) Read(b []byte) (n int, err error) {
	if len(b) == 0 {
		return 0, nil
	}
	n, _, err = s.read(b, buffers.Buffer{})
	return n, err
}

// ReadDirect reads into buf as Read does, except that it may let the receive loop read a DATA frame from the connection
// straight into buf's bytes (plan D4-a), so no copy happens above the connection. It consumes buf at the call: buf moves
// to an owner the stream holds, and every earlier copy of the caller's handle panics on use from then on, as with
// transport.Vec.Take. The zero Buffer, or a buf with no bytes, is not consumed: ReadDirect returns (0, buf, nil).
//
// When nothing is buffered and len(buf.Bytes()) >= directMin, buf is parked: a DATA frame of at least directMin bytes
// that arrives while it is parked is read into it (its first len(buf.Bytes()) bytes; the rest of the frame is buffered
// behind them). Otherwise ReadDirect copies buffered bytes into buf as Read does, except that it stops at the end of
// the receive segment it reads from, where Read goes on into the next: a DATA frame of more than coalesceMax bytes is a
// segment of its own, so a ReadDirect of it never takes bytes of the frame after it.
//
// The stream keeps no message boundaries, and the sender's window, not only MaxMessageSize, decides how a Write is cut
// into DATA frames: the end of one message can arrive as frames of at most coalesceMax bytes that share a segment with
// the start of the next, and a ReadDirect returns up to len(buf.Bytes()) bytes of it. A caller that must not read past
// a message bounds the read by buf's length (cut it to the bytes the message has left); bytes always start at offset 0.
//
// On every return but one, out is buf handed back under a fresh owner, holding the n bytes read at out.Bytes()[:n];
// this includes the error returns (io.EOF, the reset error, ErrTimeout when no fill into buf was running). The caller
// owns out and releases it, or passes it to the next ReadDirect.
//
// The exception is abandonment: the deadline fires, or the read half is closed or reset, while a DATA frame is being
// read into buf. ReadDirect then returns n == 0, the zero Buffer as out, and ErrTimeout (or the reset error when the
// read half was already closed). The stream keeps buf and releases it to its pool once that fill ends, never earlier.
// The bytes of that frame are lost, so the read half is broken: the stream is reset, and every later Read, ReadOwned
// or ReadDirect returns ErrReadAbandoned.
func (s *Stream) ReadDirect(buf buffers.Buffer) (n int, out buffers.Buffer, err error) {
	if buf.IsZero() || len(buf.Bytes()) == 0 {
		return 0, buf, nil
	}
	held := buf.Transfer(gsync.NextOwner())
	n, kept, err := s.read(held.Bytes(), held)
	if kept {
		return n, buffers.Buffer{}, err
	}
	return n, held.Transfer(gsync.NextOwner()), err
}

// read is the loop Read and ReadDirect share: it waits until bytes are buffered and copies them into b. direct is the
// zero Buffer for Read, which never parks. For ReadDirect it is the stream-owned buffer whose bytes b is, and read parks
// it for direct delivery when nothing is buffered and len(b) >= directMin. kept reports abandonment: a fill into direct
// was still running when read returned, so the slot keeps direct and fillDone releases it; the caller must not touch
// direct again.
func (s *Stream) read(b []byte, direct buffers.Buffer) (n int, kept bool, err error) {
START:
	if err := s.readable(); err != nil {
		return 0, false, err
	}

	// If there is no data available, block
	if s.recvBuf.Len() == 0 {
		parked := !direct.IsZero() && len(b) >= directMin && s.park(direct)
		// Only a parked reader waits for its fill: an unparked one leaves the signal to a parked ReadDirect.
		var directCh chan struct{}
		if parked {
			directCh = s.directCh
		}
	WAIT:
		timedOut := false
		select {
		case <-s.recvNotifyCh:
		case <-directCh:
		case <-s.readDeadline.wait():
			timedOut = true
		}
		if parked {
			if s.wakeHook != nil {
				s.wakeHook()
			}
			n, err, out := s.unpark(timedOut)
			switch out {
			case slotFilled:
				if err != nil {
					return 0, false, err
				}
				s.windowUpdate()
				return n, false, nil
			case slotFilling:
				goto WAIT
			case slotAbandoned:
				moved, err := s.abandon()
				if moved {
					// The read half is broken, so the stream can carry nothing more: reset it. The peer learns at
					// once (its Write fails instead of parking on a window that never reopens), and the session
					// drops the stream, so later DATA for it is discarded rather than buffered unread.
					_ = s.ResetWithError(0)
				}
				return 0, true, err
			}
		}
		if !timedOut {
			goto START
		}
		// cleanup expires the deadline right after notifying: a pending notification means the stream changed
		// state (FIN, RST, data), and that, not the deadline, is what this Read reports.
		select {
		case <-s.recvNotifyCh:
			goto START
		default:
		}
		return 0, false, ErrTimeout
	}

	// Read any bytes: Read fills b across segments; ReadDirect stops at the end of a segment (see readSegment).
	switch {
	case direct.IsZero():
		n, _ = s.recvBuf.Read(s.session.ctx, b)
	default:
		n, _ = s.recvBuf.readSegment(s.session.ctx, b)
	}
	s.windowUpdate()
	return n, false, nil
}

// ReadOwned hands up the next DATA frame's bytes as the caller's own buffer, without copying them, when that frame is
// queued whole (nothing of it read yet) and is exactly n bytes long (plan D4-a+ 3): the RPC reader asks for one payload
// plus its pad, which the sender put in a DATA frame of its own when it fits one (at most MaxMessageSize - headerSize
// bytes). It waits, as Read does, until the stream has a frame queued. When the next frame is not whole or not n bytes
// long it returns the zero Buffer and a nil error, reads nothing, and the caller reads the bytes with Read.
//
// The caller owns the returned Buffer and releases it. Its length is n; any spare capacity is its size class's slack.
// Errors are Read's: io.EOF after the peer's FIN, the reset error, ErrTimeout at the read deadline.
func (s *Stream) ReadOwned(n int) (buffers.Buffer, error) {
	if n <= 0 {
		return buffers.Buffer{}, nil
	}
START:
	if err := s.readable(); err != nil {
		return buffers.Buffer{}, err
	}
	if s.recvBuf.Len() == 0 {
		select {
		case <-s.recvNotifyCh:
			goto START
		case <-s.readDeadline.wait():
			select {
			case <-s.recvNotifyCh:
				goto START
			default:
			}
			return buffers.Buffer{}, ErrTimeout
		}
	}
	buf, ok := s.recvBuf.take(n)
	if !ok {
		return buffers.Buffer{}, nil
	}
	copycount.Owned(n)
	// A notification left by the frame just taken would only send the next Read round START once more.
	s.windowUpdate()
	return buf, nil
}

// readable reports the read half's terminal error, if any: nil while it is open, or closed with bytes still buffered;
// io.EOF once closed and drained; the reset error once reset.
func (s *Stream) readable() error {
	s.stateLock.Lock()
	state := s.readState
	resetErr := s.readErr
	s.stateLock.Unlock()

	switch state {
	case halfOpen:
		return nil
	case halfClosed:
		if s.recvBuf.Len() == 0 {
			return io.EOF
		}
		return nil
	case halfReset:
		return resetErr
	}
	panic("unknown state")
}

// windowUpdate sends a window update after a read, unless the peer has finished sending.
func (s *Stream) windowUpdate() {
	s.stateLock.Lock()
	state := s.readState
	s.stateLock.Unlock()
	if state != halfOpen {
		return
	}
	hdr, ok := s.grantWindow()
	if !ok {
		return
	}
	// The receive cap already counts this credit, so an update that misses the read deadline is handed off rather than
	// dropped: a dropped one left the peer's send window short for good. Read returns its bytes either way.
	if err := s.session.sendFrame(&s.flow, hdr, nil, true, false, s.readDeadline.wait(), true); errors.Is(err, ErrTimeout) {
		s.handOff(hdr)
	}
}

// abandon is a ReadDirect leaving while its parked buffer is being filled: the bytes of that DATA frame go into a buffer
// no one reads, so the read half is broken from here (no silent gap in the stream). It returns the error ReadDirect reports:
// the reset error when the read half was already closed under the reader, else ErrTimeout. moved reports that this
// call moved the read half out of halfOpen; the caller then resets the stream.
func (s *Stream) abandon() (moved bool, err error) {
	s.stateLock.Lock()
	defer s.stateLock.Unlock()
	if s.readState != halfOpen {
		if s.readErr != nil {
			return false, s.readErr
		}
		return false, ErrReadAbandoned
	}
	s.readState = halfReset
	s.readErr = ErrReadAbandoned
	return true, ErrTimeout
}

// abandonedFill reports whether the reader of the claimed slot left (abandon): the rest of its frame is then read and
// discarded rather than buffered, as no one will read it.
func (s *Stream) abandonedFill() bool {
	s.slotMu.Lock()
	defer s.slotMu.Unlock()
	return s.slot.abandoned
}

// Write is used to write to the stream. Concurrent Writes (and WriteVecs) on one stream are safe, and each Write's
// bytes are contiguous on the stream: a Write cut into several DATA frames holds the stream's sendMu across all of
// them, so no frame of another Write, WriteVec or TryWriteFront of the stream lands between them.
//
// A Write that fails after queuing part of b resets the stream: unlike a raw net.Conn, a short Write cannot be resumed
// with Write(b[n:]), as the bytes on the wire stop inside a unit and a front item (TryWriteFront) may not follow them.
// The exception is a Write that fails because Close (or CloseWithin) closed the stream under it: Close already
// finished the stream, so there is nothing left to reset, and the peer reads the chunks queued before the close, then
// the FIN (a truncated message followed by EOF, as with a net.Conn closed during a write). A Write that fails because
// CloseWrite alone closed its half, the read half still open, resets the stream: the peer gets an RST, then the FIN.
// Either way the close waits for the Write to end (see closeWrite), which happens at the Write's next DATA frame at
// the latest, and a Write that already queued its last frame completes with the FIN after all of b.
func (s *Stream) Write(b []byte) (int, error) {
	// sendMu is held across every chunk of b, as WriteVec holds it across every frame of its Vec: so the chunks of two
	// Writes never interleave, and a WriteVec frame never lands inside a Write (which would let take clear flow.open
	// on the WriteVec's end frame and admit a front item into the middle of the Write's unit).
	s.sendMu.Lock()
	// held is the stream's front item the fail path's reset took out of the queue: it is released after sendMu is
	// unlocked, as a Vec's completion may write to this stream (ResetWithError would release it under the lock).
	var held sendItem
	defer func() {
		s.sendMu.Unlock()
		releaseFront(s.session.ctx, held)
	}()

	var total int
	for total < len(b) {
		n, err := s.write(b[total:], total == 0)
		total += n
		if err != nil {
			if total > 0 {
				// Some of b is queued and its last chunk never will be: the bytes on the wire stop inside a unit, so
				// nothing may follow on this stream (no front, no resumed Write). Reset it, as WriteVec's fail does,
				// under sendMu, so no frame of another write follows the torn unit before the RST is marked; its
				// leaving the session takes a held front out of the queue (Session.deleteStream). A stream Close
				// already finished makes the reset a no-op (see Write).
				held = s.reset(0)
			}
			return total, err
		}
	}
	return total, nil
}

// write queues the next DATA frame of a Write: as much of b as the send window and MaxMessageSize allow. It may return
// on a short write. first is true for the first frame of a Write: a first frame that carries the whole buffer, at most
// directMin bytes, is a whole small message (sendItem.small). The caller (Write) holds sendMu.
func (s *Stream) write(b []byte, first bool) (n int, err error) {
	// sendMu orders this frame against closeWrite's FIN (see sendMu). Write holds it across all its chunks: a chunk
	// that starts after closeWrite marked the half closed is refused by waitWindow (which checks the state before the
	// window), and one that passed waitWindow before is refused by sendFrame's deadline check once closeWrite expired
	// the write deadline, so nothing is queued after the FIN.
	//
	// sendMu is taken BEFORE the window is claimed, never after: a write that claimed window and then waited for sendMu
	// would hold window it does not send, while the WriteVec holding sendMu waits for that window and the receiver,
	// its pending credit under half its window, grants none (a stall until the write deadline). Write takes it once,
	// before its first claim, and claims each chunk's window under it, so it never holds window while it waits for
	// sendMu. Waiting for window under sendMu is bounded as WriteVec's is, also across many chunks: closeWrite marks
	// the half closed, notifies, and expires the write deadline before its sendMu fence, so the chunk in progress
	// returns at once (waitWindow wakes on the notification or the deadline; a park in enqueue ends at the expired
	// deadline, or at session death if the send loop already ended), and the next chunk fails in waitWindow on the
	// state. The fence waits for at most one chunk's end, as it did when sendMu was taken per chunk.

	// Claim the window by CAS before queueing (P1 rev): never subtract after enqueue, or a front item's CAS between
	// the check and the subtraction wraps the window. Leave frontReserve unused (reserveFor).
	maxData := s.session.config.MaxMessageSize - headerSize
	need := reserveFor(1)
	max, err := s.claimWindow(need, func(w uint32) uint32 { return chunkLen(w, need, maxData, len(b)) })
	if err != nil {
		return 0, err
	}

	hdr := encode(typeData, s.sendFlags(), s.id, max)
	small := first && int(max) == len(b) && len(b) <= directMin
	// end: this chunk ends the caller's buffer, so the unit is whole on the wire after it (a front may follow).
	end := int(max) == len(b)
	if err = s.session.sendFrame(&s.flow, hdr, b[:max], small, end, s.writeDeadline.wait(), true); err != nil {
		s.refundWindow(max)
		return 0, err
	}
	return int(max), nil
}

// chunkLen is the length of a write's next DATA frame: the window left after the reserve (window - (need-1); the caller
// waited until window >= need), at most maxData, at most remain. remain, the bytes the write has left, is clamped to
// math.MaxUint32, never truncated: a truncated multiple of 4 GiB became 0, and Write queued empty frames forever.
func chunkLen(window, need, maxData uint32, remain int) uint32 {
	rest := uint32(math.MaxUint32)
	if uint64(remain) < math.MaxUint32 {
		rest = uint32(remain)
	}
	return min(window-(need-1), maxData, rest)
}

// sendFlags determines any flags that are appropriate
// based on the current stream state
func (s *Stream) sendFlags() uint16 {
	s.stateLock.Lock()
	defer s.stateLock.Unlock()
	var flags uint16
	switch s.state {
	case streamInit:
		flags |= flagSYN
		s.state = streamSYNSent
	case streamSYNReceived:
		flags |= flagACK
		s.state = streamEstablished
	}
	return flags
}

// sendWindowUpdate potentially sends a window update enabling
// further writes to take place. Must be invoked with the lock.
func (s *Stream) sendWindowUpdate(deadline <-chan struct{}) error {
	hdr, ok := s.grantWindow()
	if !ok {
		return nil
	}
	return s.session.sendFrame(&s.flow, hdr, nil, true, false, deadline, true)
}

// grantWindow grows the receive cap by the credit the reader has freed (and the window itself, when the RTT auto-tune
// allows) and returns the window update that grants it. ok is false when no update is due. The caller must send hdr:
// the cap already counts the credit.
func (s *Stream) grantWindow() (hdr header, ok bool) {
	// Determine the flags if any
	flags := s.sendFlags()

	// Update the receive window.
	needed, delta := s.recvBuf.GrowTo(s.recvWindow, flags != 0)
	if !needed {
		return header{}, false
	}

	now := time.Now()
	if rtt := s.session.RTT(); flags == 0 && rtt > 0 && now.Sub(s.epochStart) < rtt*4 {
		var recvWindow uint32
		if s.recvWindow > math.MaxUint32/2 {
			recvWindow = min(math.MaxUint32, s.session.config.MaxStreamWindowSize)
		} else {
			recvWindow = min(s.recvWindow*2, s.session.config.MaxStreamWindowSize)
		}
		if recvWindow > s.recvWindow {
			grow := recvWindow - s.recvWindow
			if err := s.memorySpan.ReserveMemory(int(grow), 128); err == nil {
				s.recvWindow = recvWindow
				// The first GrowTo already added its delta to the receive cap: the header must carry both grants, or
				// the writer's send window falls short of the cap for good and the reader, which updates only once
				// cap + len drops to half the window, can leave a writer waiting for a whole DATA frame stalled.
				_, more := s.recvBuf.GrowTo(s.recvWindow, true)
				delta += more
			}
		}
	}

	s.epochStart = now
	return encode(typeWindowUpdate, flags, s.id, delta), true
}

// sendClose is used to send a FIN. A nil deadline never waits: the FIN is queued if the session's send queue has room,
// else handed off to wait for a slot (see handOff), and nil is returned, so a FIN failure is not reported. A non-nil
// deadline (CloseWithin) waits for a slot until it passes. It is never the stream's write deadline: a user write
// deadline that has passed must not drop the FIN of a plain Close.
//
// The flags are computed here, synchronously, because computing them moves s.state, which must happen before cleanup
// removes the stream.
func (s *Stream) sendClose(deadline <-chan struct{}) error {
	s.session.queue.markEnd(&s.flow, false)
	flags := s.sendFlags()
	flags |= flagFIN
	hdr := encode(typeWindowUpdate, flags, s.id, 0)
	if deadline == nil {
		s.handOff(hdr)
		return nil
	}
	return s.session.sendFrame(&s.flow, hdr, nil, true, false, deadline, true)
}

// sendReset is used to send a RST. It never waits for the session's send queue (see handOff).
//
// While the stream's SYN is still queued (OpenStream returns once it is queued, not written), the RST queues behind it
// in the sparse lane, so the peer sees the stream opened and then reset, never an RST for a stream it does not know
// followed by a SYN that opens a stream nobody will close. Once the SYN is taken the RST rides the control lane, so it
// can reach the wire before DATA frames this stream queued, or was handed a slot for, before it (Reset does not fence
// on sendMu: WriteVec's fail path resets while holding it). That is harmless: the SYN is already on the wire ahead of
// both, the peer deletes the stream on the RST and drops the DATA that follows for it, and that DATA never carries
// SYN. Writes parked behind the RST still report an error. A GoAway can pass a queued SYN: the session is closing,
// and the drain releases the SYN.
func (s *Stream) sendReset(errCode uint32) {
	s.session.queue.markEnd(&s.flow, true)
	s.handOff(encode(typeWindowUpdate, flagRST, s.id, errCode))
}

// handOff queues the header-only frame hdr at once if its lane of the session's send queue has room, else hands the
// wait for a slot to the Default pool and returns. A FIN rides the data lane (or the sparse lane, behind its stream's
// sparse items, when nothing its stream charged is in the data lane and the stream's run has room, see sendQueue),
// and the senders parked on the data lane are served in arrival order: it follows every frame the stream queued
// before it. An RST rides the control lane and may pass them (see sendReset). A handed-off send ends when it gets a
// slot or the session dies, so it runs on the session's sub-pool of the default worker pool (Session.pool), which has no
// limit, rather than a Limited one: the wait can park far longer than a unit of bounded work.
func (s *Stream) handOff(hdr header) {
	if s.session.tryQueue(&s.flow, hdr) {
		return
	}
	ctx := s.session.ctx
	// Submit's result is not checked: it refuses only for a cancelled context, and ctx is WithoutCancel, and the pool
	// has no limit to wait on (see Session.pool). newSession panics on a refusal for the same reason: it cannot happen.
	s.session.pool.Submit(ctx, func() { _ = s.session.sendFrame(&s.flow, hdr, nil, true, false, nil, true) })
}

// Reset resets the stream (forcibly closes the stream)
func (s *Stream) Reset() error {
	return s.ResetWithError(0)
}

func (s *Stream) ResetWithError(errCode uint32) error {
	releaseFront(s.session.ctx, s.reset(errCode))
	return nil
}

// reset is ResetWithError without the release: it returns the stream's held front item (zero when none), which the
// caller releases once it holds no lock (WriteVec's fail resets under sendMu, and a Vec's completion may write to the
// stream).
func (s *Stream) reset(errCode uint32) sendItem {
	sendReset := false
	s.stateLock.Lock()
	switch s.state {
	case streamFinished:
		s.stateLock.Unlock()
		return sendItem{}
	case streamInit:
		// we haven't sent anything, so we don't need to send a reset.
	case streamSYNSent, streamSYNReceived, streamEstablished:
		sendReset = true
	default:
		panic("unhandled state")
	}

	// at least one direction is open, we need to reset.

	// If we've already sent/received an EOF, no need to reset that side. Both halves report the same error.
	var resetErr error
	if s.writeState == halfOpen || s.readState == halfOpen {
		resetErr = streamResetErr(s.session.ctx, errCode, false)
	}
	if s.writeState == halfOpen {
		s.writeState = halfReset
		s.writeErr = resetErr
	}
	if s.readState == halfOpen {
		s.readState = halfReset
		s.readErr = resetErr
	}
	s.state = streamFinished
	s.notifyWaiting()
	s.stateLock.Unlock()
	if sendReset {
		s.sendReset(errCode)
	}
	// sendReset does not wait, so detach's deadline expire follows the notification at once.
	return s.detach()
}

// CloseWrite is used to close the stream for writing.
func (s *Stream) CloseWrite() error {
	return s.closeWrite(nil)
}

// closeWrite closes the stream for writing; deadline bounds the FIN's wait for the send queue (see sendClose).
//
// The order is what keeps both parked writes and the FIN right: notify first, so a Write parked on a zero send window
// reports the close rather than ErrTimeout; then expire the write deadline, which ends a Write parked in sendMsg on a
// full send queue; then fence on sendMu, so a data frame already being queued goes before the FIN; then the FIN.
func (s *Stream) closeWrite(deadline <-chan struct{}) error {
	s.stateLock.Lock()
	switch s.writeState {
	case halfOpen:
		// Open for writing -> close write
	case halfClosed:
		s.stateLock.Unlock()
		return nil
	case halfReset:
		s.stateLock.Unlock()
		return s.writeErr
	default:
		panic("invalid state")
	}
	s.writeState = halfClosed
	cleanup := s.readState != halfOpen
	if cleanup {
		s.state = streamFinished
	}
	s.stateLock.Unlock()
	s.notifyWaiting()
	if s.closeHook != nil {
		s.closeHook()
	}
	// Nothing un-expires it: SetWriteDeadline refuses a half that is not open.
	s.writeDeadline.set(expired)
	// The fence. A Write or WriteVec holding sendMu returns at its frame in progress: parked in waitWindow it wakes on
	// the notification above or the expired deadline and sees the half closed; parked in enqueue it returns at the
	// expired deadline, or, if it already saw the send loop end, when the session dies; and its next frame, if it has
	// one, fails at once in waitWindow on the halfClosed state. So the wait covers at most one frame, however many
	// frames the write holding sendMu has left, and is bounded by session death.
	s.sendMu.Lock()
	s.sendMu.Unlock()

	err := s.sendClose(deadline)
	if cleanup {
		// we're fully closed, might as well be nice to the user and
		// free everything early.
		s.cleanup()
	}
	return err
}

// CloseRead is used to close the stream for reading.
// Note: Remote is not notified.
func (s *Stream) CloseRead() error {
	cleanup := false
	s.stateLock.Lock()
	switch s.readState {
	case halfOpen:
		// Open for reading -> close read
	case halfClosed, halfReset:
		s.stateLock.Unlock()
		return nil
	default:
		panic("invalid state")
	}
	s.readState = halfReset
	s.readErr = ErrStreamReset
	cleanup = s.writeState != halfOpen
	if cleanup {
		s.state = streamFinished
	}
	s.stateLock.Unlock()
	s.notifyWaiting()
	if s.closeHook != nil {
		s.closeHook()
	}
	// Ends a Read parked sending its window update; as in closeWrite, after the notification.
	s.readDeadline.set(expired)
	if cleanup {
		// we're fully closed, might as well be nice to the user and
		// free everything early.
		s.cleanup()
	}
	return nil
}

// Close is used to close the stream. It never waits for the session's send queue: its FIN is queued, or handed off to
// wait for a slot, and nil is returned, so it cannot report a FIN failure. CloseWithin is the way to wait for the FIN.
func (s *Stream) Close() error {
	_ = s.CloseRead() // can't fail.
	return s.CloseWrite()
}

// CloseWithin closes the stream as Close does, except that the FIN waits for the session's send queue only until d.
// When d passes first the FIN is dropped and ErrTimeout is returned: the stream is closed on this side, but the peer's
// end stays open until its session ends, since no RST is sent either. A d already in the past drops the FIN even on a
// healthy session, so callers pass time.Now().Add(transport.CloseTimeout), never time.Now().
//
// The bound is the stream's own close deadline, separate from SetWriteDeadline: the user's write deadline neither
// shortens nor extends it.
func (s *Stream) CloseWithin(d time.Time) error {
	deadline := makePipeDeadline()
	deadline.set(d)
	defer deadline.set(time.Time{})

	_ = s.CloseRead() // can't fail.
	return s.closeWrite(deadline.wait())
}

// forceClose is used for when the session is exiting
func (s *Stream) forceClose(err error) {
	s.stateLock.Lock()
	if s.readState == halfOpen {
		s.readState = halfReset
		s.readErr = err
	}
	if s.writeState == halfOpen {
		s.writeState = halfReset
		s.writeErr = err
	}
	s.state = streamFinished
	s.notifyWaiting()
	s.stateLock.Unlock()

	s.readDeadline.set(time.Time{})
	s.writeDeadline.set(time.Time{})
}

// expired is a deadline long past: setting it stops a deadline's timer and closes its channel at once.
var expired = time.Unix(1, 0)

// cleanup is called when the stream is fully closed to release any system resources. It expires both deadlines rather
// than clearing them: clearing would stop a timer whose channel an operation parked in sendMsg (a Write, or a Read
// sending its window update) already holds, stranding it until the session dies. Expiring stops the timer too, so the
// session retains nothing, and wakes any such operation at once with ErrTimeout.
func (s *Stream) cleanup() {
	releaseFront(s.session.ctx, s.detach())
}

// detach is cleanup without the release: it returns the stream's held front item (Session.removeStream).
func (s *Stream) detach() sendItem {
	held := s.session.removeStream(s.id)
	s.readDeadline.set(expired)
	s.writeDeadline.set(expired)
	return held
}

// processFlags is used to update the state of the stream
// based on set flags, if any. Lock must be held
func (s *Stream) processFlags(hdr header, flags uint16) {
	// Close the stream without holding the state lock
	var closeStream bool
	defer func() {
		if closeStream {
			s.cleanup()
		}
	}()

	if flags&flagACK == flagACK {
		s.stateLock.Lock()
		if s.state == streamSYNSent {
			s.state = streamEstablished
		}
		s.stateLock.Unlock()
		s.session.establishStream(s.id)
	}
	if flags&flagFIN == flagFIN {
		var notify bool
		s.stateLock.Lock()
		if s.readState == halfOpen {
			s.readState = halfClosed
			if s.writeState != halfOpen {
				// We're now fully closed.
				closeStream = true
				s.state = streamFinished
			}
			notify = true
		}
		s.stateLock.Unlock()
		if notify {
			s.notifyWaiting()
		}
	}
	if flags&flagRST == flagRST {
		s.stateLock.Lock()
		var resetErr error = ErrStreamReset
		// Length in a window update frame with RST flag encodes an error code.
		if hdr.MsgType() == typeWindowUpdate {
			resetErr = streamResetErr(s.session.ctx, hdr.Length(), true)
		}
		if s.readState == halfOpen {
			s.readState = halfReset
			s.readErr = resetErr
		}
		if s.writeState == halfOpen {
			s.writeState = halfReset
			s.writeErr = resetErr
		}
		s.state = streamFinished
		s.stateLock.Unlock()
		closeStream = true
		s.notifyWaiting()
	}
}

// finished reports whether the stream is fully closed: reset, or closed in both directions. A stream that only
// received FIN is not finished.
func (s *Stream) finished() bool {
	s.stateLock.Lock()
	defer s.stateLock.Unlock()
	return s.state == streamFinished
}

// notifyWaiting notifies all the waiting channels
func (s *Stream) notifyWaiting() {
	asyncNotify(s.recvNotifyCh)
	asyncNotify(s.sendNotifyCh)
}

// incrSendWindow handles a window update: it applies the frame's flags, then grows the send window by the frame's
// length and wakes a sender. A grant that would take the window past math.MaxUint32 is a protocol violation: the
// window is left as it was and an error matching ErrSendWindowOverflow is returned, which ends the session.
func (s *Stream) incrSendWindow(hdr header, flags uint16) error {
	s.processFlags(hdr, flags)
	delta := hdr.Length()
	for {
		w := atomic.LoadUint32(&s.sendWindow)
		if w > math.MaxUint32-delta {
			return errors.E(s.session.ctx, errors.CatProtocol, errors.TypeSendWindowOverflow, fmt.Errorf("send window overflow (stream: %d, window: %d, update: %d)", s.id, w, delta))
		}
		if atomic.CompareAndSwapUint32(&s.sendWindow, w, w+delta) {
			break
		}
	}
	asyncNotify(s.sendNotifyCh)
	return nil
}

// readData is used to handle a data frame. The frame's flags take effect only after its bytes are buffered (or read
// into a parked reader's buffer), as in the Python session: a FIN or RST handled first would let a reader it wakes see
// the end of the stream with the frame's bytes still missing, and lose them.
func (s *Stream) readData(hdr header, flags uint16, conn io.Reader) error {
	length := hdr.Length()
	if length == 0 {
		s.processFlags(hdr, flags)
		return nil
	}
	if err := s.readBytes(length, conn); err != nil {
		return err
	}
	s.processFlags(hdr, flags)
	return nil
}

// readBytes reads a DATA frame's length bytes: straight into a parked reader's buffer when one claims it, else into the
// receive buffer. It runs only on the receive loop, which is what lets it use the session's recvScratch.
func (s *Stream) readBytes(length uint32, conn io.Reader) error {
	copycount.Arrival(int(length))

	if length >= directMin {
		if b := s.claim(); b != nil {
			return s.readDirect(b, length, conn)
		}
	}

	// Copy into buffer
	if err := s.recvBuf.Append(s.session.ctx, conn, length, s.session.recvScratch[:]); err != nil {
		s.logReadErr(err)
		return err
	}
	// Unblock the reader
	asyncNotify(s.recvNotifyCh)
	return nil
}

// logReadErr logs err, which ended the read of a DATA frame's bytes, unless it is the ordinary end of the connection or
// of the session: the rules recvLoop applies to a failed header read (quietRecvErr, or the session already closed, so
// the closed connection is the close's own doing). A protocol violation (ErrRecvWindowExceeded) is always logged.
func (s *Stream) logReadErr(err error) {
	if isProtocolErr(err) || (!quietRecvErr(err) && !s.session.IsClosed()) {
		s.session.logger.Error(fmt.Sprintf("yamux: Failed to read stream data on stream %d: %v", s.id, err))
	}
}

// readDirect reads a DATA frame of length bytes straight into the claimed buffer b of a reader parked in ReadDirect (plan
// D4-a): the first min(length, len(b)) bytes into b, the rest through the receive buffer. Every return goes through
// fillDone, which hands b back to the reader or, when the reader abandoned it, releases it. It does Append's half of the accounting
// for the direct bytes (checkOverflow for the whole frame, then cap -= n), never len: the reader's Read sends the window
// update for them as it does for buffered bytes (plan D4-a+ 5).
func (s *Stream) readDirect(b []byte, length uint32, conn io.Reader) error {
	if err := s.recvBuf.checkOverflow(s.session.ctx, length); err != nil {
		s.fillDone(0, err)
		s.session.logger.Error(fmt.Sprintf("yamux: Failed to read stream data on stream %d: %v", s.id, err))
		return err
	}
	n := min(length, uint32(len(b)))
	s.recvBuf.reserve(n)
	got, err := io.ReadFull(conn, b[:n])
	if err == io.EOF {
		err = io.ErrUnexpectedEOF
	}
	s.directBytes.Add(uint64(got))
	copycount.Direct(got)
	switch {
	case err != nil || n == length:
	case s.abandonedFill():
		// The reader left and the stream is being reset: the rest of the frame is read off the connection (the
		// session's framing needs it gone) and dropped, never retained.
		if _, err = io.CopyN(io.Discard, conn, int64(length-n)); err == io.EOF {
			err = io.ErrUnexpectedEOF
		}
	default:
		// The rest goes behind b's bytes, which the reader returns before it reads the receive buffer.
		err = s.recvBuf.Append(s.session.ctx, conn, length-n, s.session.recvScratch[:])
	}
	// The reader parked in ReadDirect gets err from fillDone: a connection error becomes a Transport error first.
	err = classify(s.session.ctx, errors.TypeConnRead, err)
	s.fillDone(got, err)
	if err != nil {
		s.logReadErr(err)
		return err
	}
	if n < length {
		asyncNotify(s.recvNotifyCh)
	}
	return nil
}

// SetDeadline sets the read and write deadlines
func (s *Stream) SetDeadline(t time.Time) error {
	if err := s.SetReadDeadline(t); err != nil {
		return err
	}
	if err := s.SetWriteDeadline(t); err != nil {
		return err
	}
	return nil
}

// SetReadDeadline sets the deadline for future Read calls.
func (s *Stream) SetReadDeadline(t time.Time) error {
	s.stateLock.Lock()
	defer s.stateLock.Unlock()
	if s.readState == halfOpen {
		s.readDeadline.set(t)
	}
	return nil
}

// SetWriteDeadline sets the deadline for future Write calls
func (s *Stream) SetWriteDeadline(t time.Time) error {
	s.stateLock.Lock()
	defer s.stateLock.Unlock()
	if s.writeState == halfOpen {
		s.writeDeadline.set(t)
	}
	return nil
}

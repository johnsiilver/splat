package yamux

import (
	"math"
	"sync/atomic"

	"github.com/johnsiilver/splat/transport"
)

// WriteVec queues v, one RPC frame, on the stream without copying it, and consumes v (rules W1, W3): the send loop
// releases v (or fires its completion) once its last byte reached the connection, when the write fails, or the shutdown
// drain does. Also on an error return v is consumed: before any of its bytes were queued WriteVec releases it itself;
// after some were queued (a deadline, a reset or the session's end while the rest waited for send window or queue room)
// it queues a release-only marker behind them and resets the stream, so v is never released while the send loop may
// still write it (plan R1-06).
//
// DATA frames are cut at the frame's part boundaries (plan R1-09, C-5, R2-07): when payload+pad >= directMin the head
// goes in a DATA frame of its own and the payload starts a fresh DATA frame, cut at MaxMessageSize, with the pad in the
// last chunk; a smaller frame is one DATA frame. A payload+pad that fits one DATA frame is sent as exactly one, which
// waits for send window >= its length rather than being cut at the window; a larger one is cut at the window as Write
// does. v rides on the last DATA frame.
func (s *Stream) WriteVec(v transport.Vec) error {
	ctx := s.session.ctx
	v = v.Take()
	head, body, pad := v.Head(), v.Body(), v.Pad()
	payload := len(body) + len(pad)
	maxData := int(s.session.config.MaxMessageSize - headerSize)

	// sendMu is held across every DATA frame of v, so frames of two Vecs on one stream never interleave, and
	// closeWrite's FIN fence orders the FIN after them.
	s.sendMu.Lock()
	// held is the stream's front item the fail path's reset took out of the queue: it is released after sendMu is
	// unlocked, as a Vec's completion may write to this stream.
	var held sendItem
	defer func() {
		s.sendMu.Unlock()
		releaseFront(ctx, held)
	}()

	queued := false
	fail := func(err error) error {
		if !queued {
			v.Release(ctx)
			return err
		}
		s.session.queue.putRelease(ctx, v)
		// Under sendMu, so no frame of another write follows the torn unit before the RST is marked.
		held = s.reset(0)
		return err
	}

	// cut queues head+body+pad as DATA frames of at most min(window, maxData) bytes; rel rides on the last one.
	cut := func(head, body, pad []byte, rel transport.Vec) error {
		total := len(head) + len(body) + len(pad)
		for off := 0; off < total; {
			need := reserveFor(1)
			w, err := s.claimWindow(need, func(w uint32) uint32 { return chunkLen(w, need, uint32(maxData), total-off) })
			if err != nil {
				return err
			}
			n := int(w)
			it := partsAt(head, body, pad, off, n)
			if off+n == total {
				it.rel = rel
			}
			if err := s.queueData(it, n); err != nil {
				return err
			}
			queued = true
			off += n
		}
		return nil
	}

	var err error
	switch {
	case payload < directMin && len(head)+payload <= maxData:
		// A small frame is one DATA frame (C-5, R2-09).
		err = s.sendWhole(sendItem{head: head, body: body, pad: pad, rel: v, small: true})
	case payload < directMin:
		// A small payload behind a head too large for one DATA frame (a control message with large metadata): no
		// split rule applies, so the frame is cut like Write cuts it.
		err = cut(head, body, pad, v)
	default:
		// The head goes in DATA frames of its own, then the payload from a fresh DATA frame (R1-09).
		switch {
		case len(head) > maxData:
			err = cut(head, nil, nil, transport.Vec{})
		case len(head) > 0:
			if err = s.sendWhole(sendItem{head: head}); err == nil {
				queued = true
			}
		}
		if err != nil {
			break
		}
		if payload <= maxData {
			// One DATA frame that waits for window >= its length (R2-07).
			err = s.sendWhole(sendItem{body: body, pad: pad, rel: v})
			break
		}
		err = cut(nil, body, pad, v)
	}
	if err != nil {
		return fail(err)
	}
	return nil
}

// partsAt returns the sendItem that holds bytes [off, off+n) of head+body+pad, as subslices of the parts.
func partsAt(head, body, pad []byte, off, n int) sendItem {
	sub := func(p []byte, base int) []byte {
		lo, hi := max(off-base, 0), min(off+n-base, len(p))
		if lo >= hi {
			return nil
		}
		return p[lo:hi]
	}
	return sendItem{head: sub(head, 0), body: sub(body, len(head)), pad: sub(pad, len(head)+len(body))}
}

// sendWhole queues it as exactly one DATA frame, waiting until the send window holds all of it.
func (s *Stream) sendWhole(it sendItem) error {
	n := len(it.head) + len(it.body) + len(it.pad)
	need := uint32(n)
	if need == 0 {
		need = 1
	}
	if _, err := s.claimWindow(reserveFor(need), func(uint32) uint32 { return uint32(n) }); err != nil {
		return err
	}
	return s.queueData(it, n)
}

// reserveFor returns the window a write of need bytes waits for: need+frontReserve, so frontReserve stays free for a
// front item, when need+2*frontReserve is at most half the initial window; else need alone. The receiver grants window
// only once its pending credit reaches half its window (GrowTo), so a wait for more than half could wait for a grant
// that never comes. The second frontReserve covers a HELD front (sendQueue.putFront): it holds up to frontReserve of
// claimed window that is not sent until the unit's last frame goes, so the credit the receiver can reach is short by
// that much while this write waits. A need in the band (initial/2 - 2*frontReserve, initial/2] skips the reserve and
// has the same exposure as a frame larger than half the window had before P1 (astra P1-rev finding 6).
func reserveFor(need uint32) uint32 {
	if need+2*frontReserve <= initialStreamWindow/2 {
		return need + frontReserve
	}
	return need
}

// claimWindow waits until the send window holds need bytes, then takes size(window) of it by CAS (retrying from the
// wait when another writer or a front item moved it) and returns what it took. The window is claimed before the frame
// is queued, never after, so no path can push it below zero; a caller that then fails to queue gives it back
// (refundWindow).
func (s *Stream) claimWindow(need uint32, size func(w uint32) uint32) (uint32, error) {
	for {
		w, err := s.waitWindow(need)
		if err != nil {
			return 0, err
		}
		n := size(w)
		if atomic.CompareAndSwapUint32(&s.sendWindow, w, w-n) {
			return n, nil
		}
	}
}

// refundWindow gives back n bytes claimed by claimWindow for a frame that was not queued. The window saturates at
// math.MaxUint32 (refundedWindow) rather than wrapping: the peer may have granted nearly 4 GiB since the claim.
func (s *Stream) refundWindow(n uint32) {
	for {
		w := atomic.LoadUint32(&s.sendWindow)
		if atomic.CompareAndSwapUint32(&s.sendWindow, w, refundedWindow(w, n)) {
			break
		}
	}
	asyncNotify(s.sendNotifyCh)
}

// refundedWindow returns the send window w after a refund of n bytes: w+n, or math.MaxUint32 when that would wrap.
func refundedWindow(w, n uint32) uint32 {
	if w > math.MaxUint32-n {
		return math.MaxUint32
	}
	return w + n
}

// queueData queues it as one DATA frame of n bytes, whose window the caller claimed; on an error it gives it back.
func (s *Stream) queueData(it sendItem, n int) error {
	it.end = !it.rel.IsZero()
	it.hdr = encode(typeData, s.sendFlags(), s.id, uint32(n))
	it.wire, it.flow = headerSize+n, &s.flow
	if s.session.sendHook != nil {
		s.session.sendHook(it.hdr)
	}
	select {
	case <-s.writeDeadline.wait():
		s.refundWindow(uint32(n))
		return ErrTimeout
	default:
	}
	if err := s.session.enqueue(it, false, s.writeDeadline.wait(), true); err != nil {
		s.refundWindow(uint32(n))
		return err
	}
	return nil
}

// waitWindow waits until the stream is open for writing and its send window holds at least need bytes, and returns the
// window. It returns the stream's error once the write half closed or reset, and ErrTimeout at the write deadline.
func (s *Stream) waitWindow(need uint32) (uint32, error) {
	for {
		s.stateLock.Lock()
		state := s.writeState
		resetErr := s.writeErr
		s.stateLock.Unlock()

		switch state {
		case halfOpen:
		case halfClosed:
			return 0, ErrStreamClosed
		case halfReset:
			return 0, resetErr
		default:
			panic("unknown state")
		}

		window := atomic.LoadUint32(&s.sendWindow)
		if window >= need {
			return window, nil
		}
		select {
		case <-s.sendNotifyCh:
		case <-s.session.shutdownCh:
			return 0, s.session.shutdownErr
		case <-s.writeDeadline.wait():
			// As in Read: a pending notification (RST, window update) wins over a deadline cleanup just expired.
			select {
			case <-s.sendNotifyCh:
				continue
			default:
			}
			return 0, ErrTimeout
		}
	}
}

// frontReserve is the send window ordinary writes leave unused, so a front item (an RPC ping or pong) finds window
// even when the stream's writes spent the rest. The peer never sees it: the sender just stops short of its window.
const frontReserve = 128

// TryWriteFront queues v, one small whole RPC frame (a ping or pong of at most frontReserve bytes), ahead of every
// frame its stream has queued, as one DATA frame (see sendQueue.putFront and transport.FrontWriter). It never waits: it
// takes neither sendMu nor a slot that can be full, and it uses window the ordinary writes leave free (frontReserve).
//
// On true it consumed v, which the send loop releases as WriteVec's are, and the returned Vec is the zero Vec. On false
// nothing was queued and the returned Vec is the caller's (it may be v moved to a new owner, so the caller uses the
// returned Vec, never v): the stream is not open for writing or its SYN/ACK is not settled, v is empty or larger than
// frontReserve, the window is short, the stream already has a front item, its FIN or RST was marked, or the session
// ended.
func (s *Stream) TryWriteFront(v transport.Vec) (transport.Vec, bool) {
	n := v.Len()
	if n == 0 || n > frontReserve {
		return v, false
	}
	s.stateLock.Lock()
	// Only on a stream whose SYN/ACK is settled: a front never carries flags, so it must not be able to pass the frame
	// that does (streamSYNReceived would give it the ACK). streamSYNSent: the SYN is queued (FIFO keeps the front
	// behind it, sparse lane) - unreachable from RPC, whose ping loop starts after OpenStream returned.
	ok := s.writeState == halfOpen && (s.state == streamEstablished || s.state == streamSYNSent)
	s.stateLock.Unlock()
	if !ok {
		return v, false
	}
	for {
		w := atomic.LoadUint32(&s.sendWindow)
		if w < uint32(n) {
			return v, false
		}
		if atomic.CompareAndSwapUint32(&s.sendWindow, w, w-uint32(n)) {
			break
		}
	}
	v = v.Take()
	it := sendItem{head: v.Head(), body: v.Body(), pad: v.Pad(), wire: headerSize + n, flow: &s.flow}
	it.hdr = encode(typeData, 0, s.id, uint32(n))
	it.rel = v
	// No lock is held here (stateLock released, no sendMu, no queue lock), so a test hook may close the stream.
	if s.session.sendHook != nil {
		s.session.sendHook(it.hdr)
	}
	if !s.session.queue.putFront(it) {
		s.refundWindow(uint32(n))
		return v, false
	}
	return transport.Vec{}, true
}

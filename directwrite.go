package yamux

import (
	"io"
	"sync"

	"github.com/johnsiilver/splat/buffers"
)

const directWriteMax = 16 * 1024

type directWriter struct {
	maxFrame int
	write    func([]byte) (int, error) // Zero bytes and nil means the send loop must try the whole frame.

	// mu orders direct writes against taking and writing a batch. It is never held while the send loop sleeps.
	mu     sync.Mutex
	tail   buffers.Buffer
	offset int
	err    error
}

func (d *directWriter) lock() {
	if d != nil {
		d.mu.Lock()
	}
}

func (d *directWriter) unlock() {
	if d != nil {
		d.mu.Unlock()
	}
}

// tryDirect attempts an eligible frame before it enters the queue. It moves the buffer only if the send loop must
// finish a partial write. With the writer lock held, a frame queued after directReady cannot overtake this one.
func (s *Session) tryDirect(it *sendItem, deadline <-chan struct{}) (bool, error) {
	d := s.direct
	if d == nil || it.wire > d.maxFrame {
		return false, nil
	}
	switch it.hdr.MsgType() {
	case typeData:
		if !it.end {
			return false, nil
		}
	case typeWindowUpdate:
		if it.hdr.Flags()&(flagFIN|flagRST) != 0 {
			return false, nil
		}
	default:
		return false, nil
	}
	if !d.mu.TryLock() {
		return false, nil
	}
	defer d.mu.Unlock()
	if d.err != nil || !d.tail.IsZero() || !s.queue.directReady(it) {
		return false, nil
	}
	select {
	case <-s.shutdownCh:
		return true, s.shutdownErr
	case <-deadline:
		return true, ErrTimeout
	default:
	}

	n, err := d.write(it.frame.Bytes())
	switch {
	case err != nil:
		d.err = s.connWriteErr(err)
		s.queue.wake()
		return true, d.err
	case n == 0:
		return false, nil
	case n < it.wire:
		d.tail = it.frame.Transfer(s.sendOwner)
		d.offset = n
		it.frame = buffers.Buffer{}
		s.queue.wake()
	}
	return true, nil
}

// writeDirectTail writes a partial frame's remainder under the writer lock and the caller's connection deadline.
func (s *Session) writeDirectTail() error {
	d := s.direct
	defer d.discardTail(s)
	p := d.tail.Bytes()[d.offset:]
	n, err := s.conn.Write(p)
	if err == nil && n != len(p) {
		err = io.ErrShortWrite
	}
	return s.connWriteErr(err)
}

func (d *directWriter) discardTail(s *Session) {
	d.tail.Release(s.ctx)
	d.tail = buffers.Buffer{}
	d.offset = 0
}

package yamux

import (
	"bytes"
	"io"
	"net"
	"slices"
	"sync/atomic"
	"testing"
	"time"

	gsync "github.com/gostdlib/base/concurrency/sync"
	"github.com/gostdlib/base/context"
	"github.com/gostdlib/base/values/sizes"

	"github.com/johnsiilver/splat/buffers"
	"github.com/johnsiilver/splat/errors"
)

// slotParked reports whether a reader has its buffer parked in the stream's direct-delivery slot.
func slotParked(s *Stream) bool {
	s.slotMu.Lock()
	defer s.slotMu.Unlock()
	return !s.slot.buf.IsZero()
}

// slotClaimed reports whether a DATA frame is being read into the parked reader's buffer.
func slotClaimed(s *Stream) bool {
	s.slotMu.Lock()
	defer s.slotMu.Unlock()
	return s.slot.claimed
}

// readConn records the address of every buffer its Read filled, so a test can tell which array the connection read
// into (pointer identity: the bytes landed there with no copy above the conn).
type readConn struct {
	net.Conn

	mu    gsync.Mutex
	addrs []uintptr
}

func (c *readConn) Read(p []byte) (int, error) {
	n, err := c.Conn.Read(p)
	if n > 0 {
		c.mu.Lock()
		c.addrs = append(c.addrs, addrOf(p))
		c.mu.Unlock()
	}
	return n, err
}

// readWithin reports whether a conn Read filled a buffer that starts inside b's bytes: bufio hands out what it already
// buffered (at most ReadBufSize) by copy, then reads the rest of a large read straight into the caller's array.
func (c *readConn) readWithin(b []byte) bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	lo, hi := addrOf(b), addrOf(b)+uintptr(len(b))
	for _, a := range c.addrs {
		if a >= lo && a < hi {
			return true
		}
	}
	return false
}

// readInto reports whether a conn Read filled a buffer starting at the first byte of b.
func (c *readConn) readInto(b []byte) bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	return slices.Contains(c.addrs, addrOf(b))
}

// rawPeer is a Go server-side stream whose peer is the test itself: the test writes the yamux frames by hand, so it
// decides when each DATA frame arrives (never a race with the reader), and a recorder counts the window updates the
// session sends for the stream.
type rawPeer struct {
	sess    *Session
	stream  *Stream
	conn    net.Conn
	reads   *readConn
	updates atomic.Int64
	granted atomic.Int64
}

// newRawPeer starts a server session on one end of a pipe, opens stream 1 from the other end by hand and accepts it.
func newRawPeer(t *testing.T) *rawPeer {
	t.Helper()
	c1, c2 := net.Pipe()
	p := &rawPeer{conn: c1, reads: &readConn{Conn: c2}}
	// The frame size limit is raised to the largest window, so a frame over the receive window is refused by the
	// window check (directOverflow), not by the frame size limit in front of it.
	cfg := quietConfig()
	cfg.MaxReceiveFrameSize = maxStreamWindow
	var err error
	if p.sess, err = Server(t.Context(), p.reads, cfg, nil); err != nil {
		t.Fatalf("%s: newRawPeer: Server: %s", t.Name(), err)
	}
	t.Cleanup(func() {
		p.sess.Close()
		c1.Close()
	})
	ctx := t.Context()
	context.Pool(ctx).Submit(ctx, func() {
		for {
			var hdr header
			if _, err := io.ReadFull(c1, hdr[:]); err != nil {
				return
			}
			if hdr.MsgType() == typeData && hdr.Length() > 0 {
				if _, err := io.CopyN(io.Discard, c1, int64(hdr.Length())); err != nil {
					return
				}
			}
			if hdr.MsgType() == typeWindowUpdate && hdr.StreamID() == 1 && hdr.Flags() == 0 && hdr.Length() > 0 {
				p.updates.Add(1)
				p.granted.Add(int64(hdr.Length()))
			}
		}
	})
	syn := encode(typeWindowUpdate, flagSYN, 1, 0)
	if _, err := c1.Write(syn[:]); err != nil {
		t.Fatalf("%s: newRawPeer: SYN: %s", t.Name(), err)
	}
	if p.stream, err = p.sess.AcceptStream(); err != nil {
		t.Fatalf("%s: newRawPeer: AcceptStream: %s", t.Name(), err)
	}
	return p
}

// data writes one DATA frame on stream 1 holding body.
func (p *rawPeer) data(body []byte) error {
	hdr := encode(typeData, 0, 1, uint32(len(body)))
	_, err := p.conn.Write(append(hdr[:], body...))
	return err
}

// dataHead writes the header of a DATA frame of length bytes on stream 1 and no body.
func (p *rawPeer) dataHead(length int) error {
	hdr := encode(typeData, 0, 1, uint32(length))
	_, err := p.conn.Write(hdr[:])
	return err
}

// sendWindowed writes body as one DATA frame once the window the session granted (the initial window plus every update)
// leaves room for it after sent bytes. It reports false when the room does not come within 5 seconds: a stall.
func (p *rawPeer) sendWindowed(sent int64, body []byte) bool {
	deadline := time.Now().Add(5 * time.Second)
	for int64(initialStreamWindow)+p.granted.Load()-sent < int64(len(body)) {
		if time.Now().After(deadline) {
			return false
		}
		time.Sleep(100 * time.Microsecond)
	}
	return p.data(body) == nil
}

// within polls cond every 100 microseconds and reports whether it held within d.
func within(d time.Duration, cond func() bool) bool {
	deadline := time.Now().Add(d)
	for !cond() {
		if time.Now().After(deadline) {
			return false
		}
		time.Sleep(100 * time.Microsecond)
	}
	return true
}

// readResult is a Read's result.
type readResult struct {
	n   int
	err error
}

// readAsync starts a Read of b on the pool and returns the channel that gets its result.
func readAsync(ctx context.Context, s *Stream, b []byte) <-chan readResult {
	ch := make(chan readResult, 1)
	context.Pool(ctx).Submit(ctx, func() {
		n, err := s.Read(b)
		ch <- readResult{n: n, err: err}
	})
	return ch
}

// directResult is a ReadDirect's result.
type directResult struct {
	n   int
	out buffers.Buffer
	err error
}

// readDirectAsync starts a ReadDirect of buf on the pool and returns the channel that gets its result.
func readDirectAsync(ctx context.Context, s *Stream, buf buffers.Buffer) <-chan directResult {
	ch := make(chan directResult, 1)
	context.Pool(ctx).Submit(ctx, func() {
		n, out, err := s.ReadDirect(buf)
		ch <- directResult{n: n, out: out, err: err}
	})
	return ch
}

// getBuf takes a pooled buffer of n bytes under a fresh owner, to hand to ReadDirect.
func getBuf(t *testing.T, n int) buffers.Buffer {
	t.Helper()
	return buffers.Get(t.Context(), gsync.NextOwner(), n)
}

// releaseOut releases a ReadDirect's returned buffer at the end of the test.
func releaseOut(t *testing.T, out buffers.Buffer) {
	t.Helper()
	// t.Context() is cancelled before Cleanup runs: keep its values without its cancellation.
	ctx := context.WithoutCancel(t.Context())
	t.Cleanup(func() { out.Release(ctx) })
}

// readFull is io.ReadFull on s bounded by a 5-second read deadline, so a row whose bytes were lost fails at once with
// ErrTimeout instead of blocking until the test binary times out (MZ4a.1 / MZ4a.5 hung 10 minutes before). The
// deadline is cleared again on success.
func readFull(s *Stream, b []byte) error {
	if err := s.SetReadDeadline(time.Now().Add(5 * time.Second)); err != nil {
		return err
	}
	if _, err := io.ReadFull(s, b); err != nil {
		return err
	}
	return s.SetReadDeadline(time.Time{})
}

// waitRead waits up to 5 seconds for a Read result; ok is false when none came.
func waitRead(ch <-chan readResult) (readResult, bool) {
	select {
	case r := <-ch:
		return r, true
	case <-time.After(5 * time.Second):
		return readResult{}, false
	}
}

// waitDirect waits up to 5 seconds for a ReadDirect result; ok is false when none came. The result's buffer is released
// at the end of the test.
func waitDirect(t *testing.T, ch <-chan directResult) (directResult, bool) {
	t.Helper()
	select {
	case r := <-ch:
		releaseOut(t, r.out)
		return r, true
	case <-time.After(5 * time.Second):
		return directResult{}, false
	}
}

// TestDirectMin pins directMin against the session reader's bufio buffer: bufio hands a read straight to the conn only
// while its buffer is drained and the read is at least its size, so a direct read smaller than ReadBufSize would be
// copied by bufio (plan D4-a+ 6).
func TestDirectMin(t *testing.T) {
	t.Parallel()

	if got := DefaultConfig().ReadBufSize; directMin < got {
		t.Errorf("TestDirectMin: directMin is %d, want >= ReadBufSize %d", directMin, got)
	}
}

// TestReadDirect drives ReadDirect's contract and every read interleaving of direct delivery (plan D4-a) against a
// hand-written peer that decides when each DATA frame arrives.
func TestReadDirect(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name string
		run  func(t *testing.T, p *rawPeer) error
	}{
		{name: "Success: a frame over 64 KiB lands in the buffer of a reader that parked first", run: directTail},
		{name: "Success: the returned buffer holds the frame, and the handle passed in panics on use", run: directOwnership},
		{name: "Success: the zero Buffer and a buffer with no bytes return at once, not consumed", run: directEmpty},
		{name: "Success: a 1 KiB frame goes through the receive buffer, not the parked buffer", run: directSmall},
		{name: "Success: a frame larger than the parked buffer fills it, and the rest is read next, in order", run: directSplit},
		{name: "Success: bytes already buffered are read first, and no frame goes direct while they wait", run: directOrdering},
		{name: "Success: a direct read sends the window updates the buffered read does", run: directWindow},
		{name: "Error: the deadline fires while the slot is unclaimed: ErrTimeout, the buffer comes back, next frame buffered", run: directTimeoutUnclaimed},
		{name: "Error: the deadline fires mid-fill: ErrTimeout, the zero Buffer, released only when the fill ends, read half broken", run: directTimeoutClaimed},
		{name: "Error: a direct frame larger than the receive window is refused", run: directOverflow},
		{name: "Error: a frame after a direct frame that used up the window is refused", run: directOverflowAfter},
	}

	for _, test := range tests {
		p := newRawPeer(t)
		if err := test.run(t, p); err != nil {
			t.Errorf("TestReadDirect(%s): %s", test.name, err)
		}
	}
}

// failure is a row's failure message.
type failure string

func (f failure) Error() string { return string(f) }

func directTail(t *testing.T, p *rawPeer) error {
	ctx := t.Context()
	ch := readDirectAsync(ctx, p.stream, getBuf(t, 200*sizes.KiB))
	if !within(5*time.Second, func() bool { return slotParked(p.stream) }) {
		return failure("the reader never parked")
	}
	body := pattern(100*sizes.KiB, 1)
	if err := p.data(body); err != nil {
		return err
	}
	r, ok := waitDirect(t, ch)
	switch {
	case !ok:
		return failure("ReadDirect did not return")
	case r.err != nil:
		return r.err
	case r.n != len(body) || !bytes.Equal(r.out.Bytes()[:r.n], body):
		return failure("ReadDirect got the wrong bytes")
	case p.stream.directBytes.Load() != uint64(len(body)):
		return failure("the frame did not go direct")
	case !p.reads.readWithin(r.out.Bytes()):
		return failure("the conn never read into the reader's buffer (a copy above the conn)")
	}
	return nil
}

func directOwnership(t *testing.T, p *rawPeer) error {
	ctx := t.Context()
	in := getBuf(t, 8*sizes.KiB)
	ch := readDirectAsync(ctx, p.stream, in)
	if !within(5*time.Second, func() bool { return slotParked(p.stream) }) {
		return failure("the reader never parked")
	}
	body := pattern(8*sizes.KiB, 12)
	if err := p.data(body); err != nil {
		return err
	}
	r, ok := waitDirect(t, ch)
	switch {
	case !ok:
		return failure("ReadDirect did not return")
	case r.err != nil:
		return r.err
	case r.out.IsZero() || !r.out.XXXOwned():
		return failure("ReadDirect did not hand the buffer back")
	case r.n != len(body) || !bytes.Equal(r.out.Bytes()[:r.n], body):
		return failure("the returned buffer does not hold the frame")
	case !panicked(func() { _ = in.Bytes() }):
		return failure("the handle passed to ReadDirect still reads the buffer")
	case !panicked(func() { in.Release(ctx) }):
		return failure("the handle passed to ReadDirect still releases the buffer")
	}
	return nil
}

func directEmpty(t *testing.T, p *rawPeer) error {
	n, out, err := p.stream.ReadDirect(buffers.Buffer{})
	if n != 0 || !out.IsZero() || err != nil {
		return failure("ReadDirect of the zero Buffer did not return (0, zero, nil)")
	}
	in := getBuf(t, 0)
	n, out, err = p.stream.ReadDirect(in)
	releaseOut(t, out)
	switch {
	case n != 0 || err != nil:
		return failure("ReadDirect of an empty buffer did not return (0, nil)")
	case !in.XXXOwned() || !out.XXXOwned():
		return failure("ReadDirect consumed an empty buffer")
	case slotParked(p.stream):
		return failure("ReadDirect parked an empty buffer")
	}
	return nil
}

func directSmall(t *testing.T, p *rawPeer) error {
	ctx := t.Context()
	ch := readDirectAsync(ctx, p.stream, getBuf(t, 8*sizes.KiB))
	if !within(5*time.Second, func() bool { return slotParked(p.stream) }) {
		return failure("the reader never parked")
	}
	body := pattern(sizes.KiB, 2)
	if err := p.data(body); err != nil {
		return err
	}
	r, ok := waitDirect(t, ch)
	switch {
	case !ok:
		return failure("ReadDirect did not return")
	case r.err != nil:
		return r.err
	case !bytes.Equal(r.out.Bytes()[:r.n], body):
		return failure("ReadDirect got the wrong bytes")
	case p.stream.directBytes.Load() != 0:
		return failure("a frame under directMin went direct")
	}
	return nil
}

func directSplit(t *testing.T, p *rawPeer) error {
	ctx := t.Context()
	const size = 8 * sizes.KiB
	ch := readDirectAsync(ctx, p.stream, getBuf(t, size))
	if !within(5*time.Second, func() bool { return slotParked(p.stream) }) {
		return failure("the reader never parked")
	}
	body := pattern(12*sizes.KiB, 3)
	if err := p.data(body); err != nil {
		return err
	}
	r, ok := waitDirect(t, ch)
	switch {
	case !ok:
		return failure("ReadDirect did not return")
	case r.err != nil:
		return r.err
	case r.n != size || !bytes.Equal(r.out.Bytes(), body[:size]):
		return failure("the first ReadDirect did not get the frame's first bytes")
	case p.stream.directBytes.Load() != size:
		return failure("the first part did not go direct")
	}
	rest := make([]byte, len(body)-size)
	if err := readFull(p.stream, rest); err != nil {
		return err
	}
	if !bytes.Equal(rest, body[size:]) {
		return failure("the rest of the frame was lost or reordered")
	}
	return nil
}

func directOrdering(t *testing.T, p *rawPeer) error {
	ctx := t.Context()
	first, second := pattern(sizes.KiB, 4), pattern(8*sizes.KiB, 5)
	gate := make(chan struct{})
	var woke atomic.Bool
	p.stream.wakeHook = func() {
		if woke.CompareAndSwap(false, true) {
			<-gate
		}
	}
	ch := readDirectAsync(ctx, p.stream, getBuf(t, 16*sizes.KiB))
	if !within(5*time.Second, func() bool { return slotParked(p.stream) }) {
		return failure("the reader never parked")
	}
	// The first frame wakes the reader, which the hook holds between waking and unparking; the second arrives then.
	if err := p.data(first); err != nil {
		return err
	}
	if !within(5*time.Second, woke.Load) {
		return failure("the reader never woke")
	}
	if err := p.data(second); err != nil {
		return err
	}
	if !within(5*time.Second, func() bool {
		return int(p.stream.recvBuf.Len())+int(p.stream.directBytes.Load()) == len(first)+len(second)
	}) {
		return failure("the second frame never arrived")
	}
	close(gate)
	r, ok := waitDirect(t, ch)
	if !ok {
		return failure("ReadDirect did not return")
	}
	if r.err != nil || r.n < len(first) {
		return failure("ReadDirect did not return the first frame")
	}
	got := append([]byte(nil), r.out.Bytes()[:r.n]...)
	rest := make([]byte, len(first)+len(second)-r.n)
	if err := readFull(p.stream, rest); err != nil {
		return err
	}
	got = append(got, rest...)
	if !bytes.Equal(got, append(first, second...)) {
		return failure("the frames were read out of order")
	}
	if p.stream.directBytes.Load() != 0 {
		return failure("a frame went direct while bytes were buffered")
	}
	return nil
}

func directWindow(t *testing.T, p *rawPeer) error {
	ctx := t.Context()
	// 6 frames of 64 KiB, each read direct: the update after every second one tops the window back up.
	const frames = 6
	const size = 64 * sizes.KiB
	buf := getBuf(t, size)
	for i := 0; i < frames; i++ {
		ch := readDirectAsync(ctx, p.stream, buf)
		if !within(5*time.Second, func() bool { return slotParked(p.stream) }) {
			return failure("the reader never parked")
		}
		if !p.sendWindowed(int64(i*size), pattern(size, byte(i))) {
			return failure("the peer stalled: no window update")
		}
		var r directResult
		var ok bool
		select {
		case r = <-ch:
			ok = true
		case <-time.After(5 * time.Second):
		}
		if !ok || r.err != nil || r.n != size {
			releaseOut(t, r.out)
			return failure("a direct ReadDirect failed")
		}
		// The returned buffer is the next call's input: ReadDirect hands the same array round under a new owner.
		buf = r.out
	}
	releaseOut(t, buf)
	if p.stream.directBytes.Load() != frames*size {
		return failure("not every frame went direct")
	}
	if !within(5*time.Second, func() bool { return p.updates.Load() == frames/2 }) {
		return failure("the window updates differ from the buffered read's (one per 128 KiB read)")
	}
	return nil
}

func directTimeoutUnclaimed(t *testing.T, p *rawPeer) error {
	if err := p.stream.SetReadDeadline(time.Now().Add(20 * time.Millisecond)); err != nil {
		return err
	}
	n, out, err := p.stream.ReadDirect(getBuf(t, 8*sizes.KiB))
	releaseOut(t, out)
	switch {
	case !errors.Is(err, ErrTimeout):
		return failure("ReadDirect did not time out")
	case n != 0 || out.IsZero() || !out.XXXOwned() || len(out.Bytes()) != 8*sizes.KiB:
		return failure("ReadDirect did not hand the unfilled buffer back")
	case slotParked(p.stream):
		return failure("the slot still holds the buffer after the timeout")
	}
	if err := p.data(pattern(8*sizes.KiB, 6)); err != nil {
		return err
	}
	if !within(5*time.Second, func() bool { return p.stream.recvBuf.Len() == 8*sizes.KiB }) {
		return failure("the next frame was not buffered")
	}
	if p.stream.directBytes.Load() != 0 {
		return failure("the next frame went into the timed-out buffer")
	}
	return nil
}

// slotBuf returns the stream's handle on the buffer parked in its slot, or the zero Buffer.
func slotBuf(s *Stream) buffers.Buffer {
	s.slotMu.Lock()
	defer s.slotMu.Unlock()
	return s.slot.buf
}

func directTimeoutClaimed(t *testing.T, p *rawPeer) error {
	ctx := t.Context()
	in := getBuf(t, 8*sizes.KiB)
	ch := readDirectAsync(ctx, p.stream, in)
	if !within(5*time.Second, func() bool { return slotParked(p.stream) }) {
		return failure("the reader never parked")
	}
	// Half a frame: the session claims the slot and blocks mid-fill.
	body := pattern(8*sizes.KiB, 7)
	if err := p.dataHead(len(body)); err != nil {
		return err
	}
	if _, err := p.conn.Write(body[:sizes.KiB]); err != nil {
		return err
	}
	if !within(5*time.Second, func() bool { return slotClaimed(p.stream) }) {
		return failure("the slot was never claimed")
	}
	kept := slotBuf(p.stream)
	if err := p.stream.SetReadDeadline(time.Now()); err != nil {
		return err
	}
	r, ok := waitDirect(t, ch)
	switch {
	case !ok:
		return failure("ReadDirect did not return at the deadline")
	case !errors.Is(r.err, ErrTimeout):
		return failure("ReadDirect did not time out")
	case r.n != 0 || !r.out.IsZero():
		return failure("an abandoning ReadDirect handed a buffer back")
	case !panicked(func() { _ = in.Bytes() }):
		return failure("the handle passed to ReadDirect still reads the buffer")
	}
	// The fill cannot end before the rest of the frame is sent, so the stream must still hold the buffer.
	if !kept.XXXOwned() {
		return failure("the buffer was released while the fill was still running")
	}
	if err := p.stream.SetReadDeadline(time.Time{}); err != nil {
		return err
	}
	if _, err := p.conn.Write(body[sizes.KiB:]); err != nil {
		return err
	}
	// The fill ends in the kept buffer, which is then released; nothing of it may reach a later Read's buffer.
	if !within(5*time.Second, func() bool { return !kept.XXXOwned() }) {
		return failure("the kept buffer was not released after the abandoned fill ended")
	}
	if slotParked(p.stream) {
		return failure("the slot was not cleared after the abandoned fill")
	}
	if err := p.data(pattern(8*sizes.KiB, 8)); err != nil {
		return err
	}
	next := bytes.Repeat([]byte{0x58}, 8*sizes.KiB)
	n, err := p.stream.Read(next)
	switch {
	case !errors.Is(err, ErrReadAbandoned) || !classified(err):
		return failure("a Read after the abandoned fill did not report the broken read half")
	case n != 0 || !bytes.Equal(next, bytes.Repeat([]byte{0x58}, 8*sizes.KiB)):
		return failure("a Read after the abandoned fill wrote into its buffer")
	}
	return nil
}

func directOverflow(t *testing.T, p *rawPeer) error {
	ctx := t.Context()
	ch := readDirectAsync(ctx, p.stream, getBuf(t, 512*sizes.KiB))
	if !within(5*time.Second, func() bool { return slotParked(p.stream) }) {
		return failure("the reader never parked")
	}
	if err := p.data(pattern(initialStreamWindow+1, 9)); err != nil && !p.sess.IsClosed() {
		return err
	}
	if !within(5*time.Second, p.sess.IsClosed) {
		return failure("a frame over the window was accepted")
	}
	if r, ok := waitDirect(t, ch); !ok || r.err == nil || r.out.IsZero() {
		return failure("the parked ReadDirect did not fail with the session and hand its buffer back")
	}
	return nil
}

func directOverflowAfter(t *testing.T, p *rawPeer) error {
	ctx := t.Context()
	// 100 KiB direct leaves 156 KiB of window and sends no update (the read is under half the window); 160 KiB more
	// is over it.
	const size = 100 * sizes.KiB
	ch := readDirectAsync(ctx, p.stream, getBuf(t, size))
	if !within(5*time.Second, func() bool { return slotParked(p.stream) }) {
		return failure("the reader never parked")
	}
	if err := p.data(pattern(size, 10)); err != nil {
		return err
	}
	if r, ok := waitDirect(t, ch); !ok || r.err != nil || r.n != size {
		return failure("the direct ReadDirect failed")
	}
	if err := p.data(pattern(160*sizes.KiB, 11)); err != nil && !p.sess.IsClosed() {
		return err
	}
	if !within(5*time.Second, p.sess.IsClosed) {
		return failure("a frame over what the direct read left of the window was accepted")
	}
	return nil
}

// TestReadOwned pins Stream.ReadOwned (plan D4-a+ 3): a whole DATA frame of exactly the asked length is handed up as
// the caller's own buffer, the one the conn read into; anything else reads nothing and leaves the bytes to Read.
func TestReadOwned(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name string
		run  func(t *testing.T) error
	}{
		{name: "Success: a 64 KiB - 16 B payload from the Z3 chunker is handed up as the conn's own buffer", run: func(t *testing.T) error { return ownedChunked(t, 64*sizes.KiB-16) }},
		{name: "Success: payload+pad of exactly 65524 bytes (one whole DATA frame) is handed up", run: func(t *testing.T) error { return ownedChunked(t, 65517) }},
		{name: "Success: an exact 64 KiB payload (two DATA frames) falls back to Read, with no stall", run: ownedTwoFrames},
		{name: "Success: a frame that is not the asked length is left to Read", run: ownedWrongLength},
		{name: "Success: a frame partly read already is never handed up", run: ownedPartlyRead},
		{name: "Success: 100 payloads handed up never stall, with the window updates of the Read path", run: ownedNoStall},
		{name: "Success: a zero length reads nothing", run: ownedZero},
		{name: "Success: two small frames coalesced into one segment are handed up whole, and that segment is never extended", run: ownedCoalesced},
	}

	for _, test := range tests {
		if err := test.run(t); err != nil {
			t.Errorf("TestReadOwned(%s): %s", test.name, err)
		}
	}
}

// chunkedPair is a client session that sends with WriteVec (the Z3 chunker) to a server session whose conn records
// the buffers it read into.
func chunkedPair(t *testing.T) (client, server *Stream, reads *readConn) {
	t.Helper()
	c1, c2 := net.Pipe()
	reads = &readConn{Conn: c2}
	cs, err := Client(t.Context(), c1, quietConfig(), nil)
	if err != nil {
		t.Fatalf("%s: chunkedPair: Client: %s", t.Name(), err)
	}
	ss, err := Server(t.Context(), reads, quietConfig(), nil)
	if err != nil {
		t.Fatalf("%s: chunkedPair: Server: %s", t.Name(), err)
	}
	t.Cleanup(func() {
		cs.Close()
		ss.Close()
	})
	if client, err = cs.OpenStream(t.Context()); err != nil {
		t.Fatalf("%s: chunkedPair: OpenStream: %s", t.Name(), err)
	}
	if server, err = ss.AcceptStream(); err != nil {
		t.Fatalf("%s: chunkedPair: AcceptStream: %s", t.Name(), err)
	}
	return client, server, reads
}

func ownedChunked(t *testing.T, n int) error {
	ctx := t.Context()
	client, server, reads := chunkedPair(t)
	v, body := ownedVec(ctx, rpcHead, n, 1)
	if err := client.WriteVec(v); err != nil {
		return err
	}
	head := make([]byte, rpcHead)
	if _, err := io.ReadFull(server, head); err != nil {
		return err
	}
	buf, err := server.ReadOwned(n + rpcPad(n))
	if err != nil {
		return err
	}
	defer buf.Release(ctx)
	got := buf.Bytes()
	switch {
	case buf.IsZero():
		return failure("the payload frame was not handed up")
	case len(got) != n+rpcPad(n) || !bytes.Equal(got[:n], body):
		return failure("the handed-up buffer does not hold the payload and pad")
	case !reads.readInto(got):
		return failure("the handed-up buffer is not the one the conn read into (a copy)")
	}
	return nil
}

func ownedTwoFrames(t *testing.T) error {
	ctx := t.Context()
	client, server, _ := chunkedPair(t)
	const n = 64 * sizes.KiB
	v, body := ownedVec(ctx, rpcHead, n, 2)
	if err := client.WriteVec(v); err != nil {
		return err
	}
	head := make([]byte, rpcHead)
	if _, err := io.ReadFull(server, head); err != nil {
		return err
	}
	buf, err := server.ReadOwned(n + rpcPad(n))
	if err != nil {
		return err
	}
	if !buf.IsZero() {
		buf.Release(ctx)
		return failure("a payload of two DATA frames was handed up")
	}
	got := make([]byte, n+rpcPad(n))
	if _, err := io.ReadFull(server, got); err != nil {
		return err
	}
	if !bytes.Equal(got[:n], body) {
		return failure("the Read fallback got the wrong bytes")
	}
	return nil
}

func ownedWrongLength(t *testing.T) error {
	p := newRawPeer(t)
	body := pattern(8*sizes.KiB, 3)
	if err := p.data(body); err != nil {
		return err
	}
	buf, err := p.stream.ReadOwned(len(body) - 8)
	if err != nil {
		return err
	}
	if !buf.IsZero() {
		return failure("a frame of another length was handed up")
	}
	got := make([]byte, len(body))
	if err := readFull(p.stream, got); err != nil {
		return err
	}
	if !bytes.Equal(got, body) {
		return failure("Read after the refusal got the wrong bytes")
	}
	return nil
}

func ownedPartlyRead(t *testing.T) error {
	p := newRawPeer(t)
	body := pattern(8*sizes.KiB, 4)
	if err := p.data(body); err != nil {
		return err
	}
	first := make([]byte, 100)
	if err := readFull(p.stream, first); err != nil {
		return err
	}
	buf, err := p.stream.ReadOwned(len(body))
	if err != nil {
		return err
	}
	if !buf.IsZero() {
		return failure("a frame partly read already was handed up")
	}
	rest := make([]byte, len(body)-len(first))
	if err := readFull(p.stream, rest); err != nil {
		return err
	}
	if !bytes.Equal(append(first, rest...), body) {
		return failure("the bytes after the refusal are wrong")
	}
	return nil
}

// ownedNoStall sends 100 frames of 64 KiB - 16 B under the window the session grants, once read with ReadOwned and
// once with Read, and compares the window updates.
func ownedNoStall(t *testing.T) error {
	const frames = 100
	const n = 64*sizes.KiB - 16
	counts := [2]int64{}
	for pass := 0; pass < 2; pass++ {
		p := newRawPeer(t)
		ctx := t.Context()
		done := make(chan error, 1)
		context.Pool(ctx).Submit(ctx, func() {
			b := make([]byte, n)
			for i := 0; i < frames; i++ {
				if pass == 0 {
					buf, err := p.stream.ReadOwned(n)
					if err != nil {
						done <- err
						return
					}
					if buf.IsZero() {
						done <- failure("a whole frame was not handed up")
						return
					}
					buf.Release(ctx)
					continue
				}
				if err := readFull(p.stream, b); err != nil {
					done <- err
					return
				}
			}
			done <- nil
		})
		body := pattern(n, 5)
		for i := 0; i < frames; i++ {
			if !p.sendWindowed(int64(i*n), body) {
				return failure("the peer stalled: no window update")
			}
		}
		select {
		case err := <-done:
			if err != nil {
				return err
			}
		case <-time.After(5 * time.Second):
			return failure("the reader stalled")
		}
		// The reader queued its last update before it finished; give the recorder time to count it.
		time.Sleep(50 * time.Millisecond)
		counts[pass] = p.updates.Load()
	}
	if counts[0] != counts[1] || counts[0] == 0 {
		return failure("ReadOwned sent a different number of window updates than Read")
	}
	return nil
}

func ownedZero(t *testing.T) error {
	p := newRawPeer(t)
	body := pattern(8*sizes.KiB, 6)
	if err := p.data(body); err != nil {
		return err
	}
	if !within(5*time.Second, func() bool { return p.stream.recvBuf.Len() == uint32(len(body)) }) {
		return failure("the frame never arrived")
	}
	buf, err := p.stream.ReadOwned(0)
	if err != nil {
		return err
	}
	if !buf.IsZero() || p.stream.recvBuf.Len() != uint32(len(body)) {
		return failure("a zero-length ReadOwned read something")
	}
	return nil
}

func ownedCoalesced(t *testing.T) error {
	ctx := t.Context()
	p := newRawPeer(t)
	first, second := pattern(100, 7), pattern(200, 8)
	if err := p.data(first); err != nil {
		return err
	}
	if err := p.data(second); err != nil {
		return err
	}
	want := append(bytes.Clone(first), second...)
	if !within(5*time.Second, func() bool { return p.stream.recvBuf.Len() == uint32(len(want)) }) {
		return failure("the frames never arrived")
	}
	buf, err := p.stream.ReadOwned(len(want))
	if err != nil {
		return err
	}
	defer buf.Release(ctx)
	if buf.IsZero() || !bytes.Equal(buf.Bytes(), want) {
		return failure("the coalesced segment was not handed up whole")
	}
	third := pattern(50, 9)
	if err := p.data(third); err != nil {
		return err
	}
	if !within(5*time.Second, func() bool { return p.stream.recvBuf.Len() == uint32(len(third)) }) {
		return failure("the next frame never arrived")
	}
	if !bytes.Equal(buf.Bytes(), want) {
		return failure("a frame after the hand-up extended the caller's buffer")
	}
	got := make([]byte, len(third))
	if err := readFull(p.stream, got); err != nil {
		return err
	}
	if !bytes.Equal(got, third) {
		return failure("the frame after the hand-up was read wrong")
	}
	return nil
}

// TestDirectStream pins that a 1 MiB write between two Go sessions, read by one parked ReadFull, never stalls at the
// 256 KiB window: direct delivery returns the window like buffered reads do.
func TestDirectStream(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name string
		n    int
	}{
		{name: "Success: a 1 MiB stream never stalls at 256 KiB", n: sizes.MiB},
	}
	for _, test := range tests {
		client, server, _ := chunkedPair(t)
		ctx := t.Context()
		body := pattern(test.n, 7)
		errCh := background(ctx, func() error {
			_, err := client.Write(body)
			return err
		})
		got := make([]byte, test.n)
		readCh := background(ctx, func() error {
			_, err := io.ReadFull(server, got)
			return err
		})
		if err, ok := waitErr(readCh); !ok || err != nil {
			t.Errorf("TestDirectStream(%s): got read err == %v (done %v), want err == nil", test.name, err, ok)
			continue
		}
		if err, ok := waitErr(errCh); !ok || err != nil {
			t.Errorf("TestDirectStream(%s): got write err == %v (done %v), want err == nil", test.name, err, ok)
			continue
		}
		if !bytes.Equal(got, body) {
			t.Errorf("TestDirectStream(%s): the bytes differ", test.name)
		}
	}
}

// TestDirectRace runs parked ReadDirects against deadlines, stream resets and session closes, for -race: every
// ReadDirect either returns the frame's bytes or an error, and nothing races.
func TestDirectRace(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name   string
		finish func(p *rawPeer)
	}{
		{name: "Success: a parked ReadDirect racing a read deadline returns the frame's bytes or an error", finish: func(p *rawPeer) { _ = p.stream.SetReadDeadline(time.Now()) }},
		{name: "Success: a parked ReadDirect racing a stream reset returns the frame's bytes or an error", finish: func(p *rawPeer) { _ = p.stream.Reset() }},
		{name: "Success: a parked ReadDirect racing a session close returns the frame's bytes or an error", finish: func(p *rawPeer) { _ = p.sess.Close() }},
	}
	for _, test := range tests {
		for i := 0; i < 20; i++ {
			p := newRawPeer(t)
			ctx := t.Context()
			ch := readDirectAsync(ctx, p.stream, getBuf(t, 8*sizes.KiB))
			body := pattern(8*sizes.KiB, byte(i))
			_ = p.data(body)
			test.finish(p)
			r, ok := waitDirect(t, ch)
			switch {
			case !ok:
				t.Errorf("TestDirectRace(%s): ReadDirect did not return", test.name)
			case r.err == nil && !bytes.Equal(r.out.Bytes()[:r.n], body[:r.n]):
				t.Errorf("TestDirectRace(%s): ReadDirect returned wrong bytes", test.name)
			}
		}
	}
}

// TestReadDataFlags pins that a DATA frame's FIN or RST takes effect only after its bytes are buffered, as the Python
// session does: a reader woken by the flag must still get the frame's bytes, never EOF or a reset with them missing.
func TestReadDataFlags(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name  string
		flags uint16
	}{
		{name: "Success: a reader parked when a DATA frame with FIN arrives gets the frame's bytes", flags: flagFIN},
		{name: "Success: a reader parked when a DATA frame without flags arrives gets the frame's bytes", flags: 0},
	}

	for _, test := range tests {
		p := newRawPeer(t)
		ctx := t.Context()
		b := make([]byte, 512)
		ch := readAsync(ctx, p.stream, b)
		body := pattern(sizes.KiB, 1)
		// The header first: the session handles the frame's flags, then blocks reading the body.
		hdr := encode(typeData, test.flags, 1, uint32(len(body)))
		if _, err := p.conn.Write(hdr[:]); err != nil {
			t.Fatalf("TestReadDataFlags(%s): header write: %s", test.name, err)
		}
		time.Sleep(50 * time.Millisecond)
		if _, err := p.conn.Write(body); err != nil {
			t.Fatalf("TestReadDataFlags(%s): body write: %s", test.name, err)
		}
		r, ok := waitRead(ch)
		switch {
		case !ok:
			t.Errorf("TestReadDataFlags(%s): Read did not return", test.name)
		case r.err != nil:
			t.Errorf("TestReadDataFlags(%s): got err == %s, want err == nil", test.name, r.err)
		case !bytes.Equal(b[:r.n], body[:r.n]) || r.n != len(b):
			t.Errorf("TestReadDataFlags(%s): Read got the wrong bytes", test.name)
		}
	}
}

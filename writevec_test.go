package yamux

import (
	"bufio"
	"bytes"
	"fmt"
	"io"
	"math"
	"net"
	"os"
	"strconv"
	"strings"
	"sync/atomic"
	"testing"
	"time"
	"unsafe"

	gsync "github.com/gostdlib/base/concurrency/sync"
	"github.com/gostdlib/base/context"
	"github.com/gostdlib/base/values/sizes"

	"github.com/johnsiilver/splat/buffers"
	"github.com/johnsiilver/splat/errors"
	"github.com/johnsiilver/splat/transport"
)

// rpcHead is the head length of a TPayload RPC frame with a non-empty payload (Msg 88 + Payload 56 + the 4-byte
// length). The DATA-length golden is computed for it.
const rpcHead = 148

// rpcPad is the pad an RPC frame puts after an n-byte payload (the 4-byte length plus the data, 8-byte aligned).
func rpcPad(n int) int { return ((4+n+7)&^7 - 4 - n) }

// recConn wraps the client end of a net.Pipe. It keeps every byte it was asked to write (in order), counts Write calls,
// and can stall the next write until the test releases it. A stalled write does not end on Close: only release ends it,
// so a test decides when the send loop leaves its Write.
type recConn struct {
	net.Conn

	mu      gsync.Mutex
	log     []byte
	writes  int
	batches [][]uintptr
	gate    chan struct{}
	stalled chan struct{}
	failErr error
}

func (c *recConn) stall() (stalled <-chan struct{}) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.gate = make(chan struct{})
	c.stalled = make(chan struct{}, 1)
	return c.stalled
}

func (c *recConn) release() {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.gate != nil {
		close(c.gate)
		c.gate = nil
	}
}

func (c *recConn) fail(err error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.failErr = err
}

// wait parks a write while the conn is stalled. It returns the failure set when the write goes on, so a fail set while
// a write is parked fails that write too (the send loop then exits with the items queued behind it, for the drain).
func (c *recConn) wait() error {
	c.mu.Lock()
	gate, stalled := c.gate, c.stalled
	c.mu.Unlock()
	if gate != nil {
		select {
		case stalled <- struct{}{}:
		default:
		}
		<-gate
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.failErr
}

func (c *recConn) Write(p []byte) (int, error) {
	if err := c.wait(); err != nil {
		return 0, err
	}
	c.mu.Lock()
	c.writes++
	c.log = append(c.log, p...)
	c.mu.Unlock()
	return c.Conn.Write(p)
}

func (c *recConn) logged() []byte {
	c.mu.Lock()
	defer c.mu.Unlock()
	return bytes.Clone(c.log)
}

func (c *recConn) loggedLen() int {
	c.mu.Lock()
	defer c.mu.Unlock()
	return len(c.log)
}

func (c *recConn) writeCount() int {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.writes
}

// vecConn is a recConn with a vectored write: each call is recorded as one batch, by the address of each part.
type vecConn struct {
	recConn
}

func (c *vecConn) WriteBuffers(bufs *net.Buffers) (int64, error) {
	if err := c.wait(); err != nil {
		return 0, err
	}
	var addrs []uintptr
	c.mu.Lock()
	for _, b := range *bufs {
		addrs = append(addrs, addrOf(b))
		c.log = append(c.log, b...)
	}
	c.batches = append(c.batches, addrs)
	c.mu.Unlock()
	var n int64
	for _, b := range *bufs {
		m, err := c.Conn.Write(b)
		n += int64(m)
		if err != nil {
			return n, err
		}
	}
	*bufs = nil
	return n, nil
}

func (c *vecConn) batchList() [][]uintptr {
	c.mu.Lock()
	defer c.mu.Unlock()
	return append([][]uintptr(nil), c.batches...)
}

func addrOf(b []byte) uintptr {
	if len(b) == 0 {
		return 0
	}
	return uintptr(unsafe.Pointer(unsafe.SliceData(b)))
}

// pair is a client session over a recording conn, its server peer, and one open stream on each side.
type pair struct {
	conn   *recConn
	vconn  *vecConn
	client *Session
	server *Session
	stream *Stream
	peer   *Stream
}

// newPair starts a client and a server session over a net.Pipe. vectored picks a conn with writev; drain makes the
// server read everything on the stream (granting window), else nothing reads it.
func newPair(t *testing.T, vectored, drain bool) *pair {
	t.Helper()
	return newPairWindow(t, vectored, drain, 0)
}

// newPairWindow is newPair with the server's stream window set to window (0 keeps the default). The server grants it
// when it accepts the stream, and newPairWindow waits until the client's send window has it.
func newPairWindow(t *testing.T, vectored, drain bool, window uint32) *pair {
	t.Helper()
	c1, c2 := net.Pipe()
	p := &pair{}
	var conn net.Conn
	switch vectored {
	case true:
		p.vconn = &vecConn{recConn: recConn{Conn: c1}}
		p.conn = &p.vconn.recConn
		conn = p.vconn
	default:
		p.conn = &recConn{Conn: c1}
		conn = p.conn
	}
	var err error
	if p.client, err = Client(t.Context(), conn, quietConfig(), nil); err != nil {
		t.Fatalf("%s: newPair: Client: %s", t.Name(), err)
	}
	serverCfg := quietConfig()
	if window > 0 {
		serverCfg.InitialStreamWindowSize = window
		serverCfg.MaxStreamWindowSize = window
	}
	if p.server, err = Server(t.Context(), c2, serverCfg, nil); err != nil {
		t.Fatalf("%s: newPair: Server: %s", t.Name(), err)
	}
	t.Cleanup(func() {
		p.conn.release()
		p.client.Close()
		p.server.Close()
	})
	if p.stream, err = p.client.OpenStream(t.Context()); err != nil {
		t.Fatalf("%s: newPair: OpenStream: %s", t.Name(), err)
	}
	if p.peer, err = p.server.AcceptStream(); err != nil {
		t.Fatalf("%s: newPair: AcceptStream: %s", t.Name(), err)
	}
	// Each session pings once at start (startMeasureRTT) and then every MeasureRTTInterval (30s). Wait for both: a ping
	// or pong written late, inside a row's counted window, is one Write more than the row's frames (TestWriteVec's
	// "2 Writes per frame" row saw 7 under load).
	waitFor(t, "the first RTT measurements", func() bool { return p.client.RTT() != 0 && p.server.RTT() != 0 })
	if window > 0 {
		waitFor(t, "the window grant", func() bool { return atomic.LoadUint32(&p.stream.sendWindow) >= window })
	}
	if drain {
		peer := p.peer
		context.Pool(t.Context()).Submit(t.Context(), func() { _, _ = io.Copy(io.Discard, peer) })
	}
	return p
}

// counter counts Releases of the Vecs it hooks and records how many bytes the conn had written at each.
type counter struct {
	n       atomic.Int32
	written atomic.Int64
}

func (c *counter) hook(conn *recConn) func() {
	return func() {
		c.written.Store(int64(conn.loggedLen()))
		c.n.Add(1)
	}
}

// pattern returns n bytes of a repeating, position-dependent pattern.
func pattern(n int, seed byte) []byte {
	b := make([]byte, n)
	for i := range b {
		b[i] = byte(i%251) + seed
	}
	return b
}

// ownedVec builds an owned Vec of an RPC-shaped frame: a head of headLen bytes (0xAA) and a pattern body of n bytes
// with the RPC pad. It returns the Vec and the body's bytes as built.
func ownedVec(ctx context.Context, headLen, n int, seed byte) (transport.Vec, []byte) {
	head := buffers.Get(ctx, gsync.NextOwner(), headLen)
	for i := range head.Bytes() {
		head.Bytes()[i] = 0xAA
	}
	want := pattern(n, seed)
	body := buffers.Get(ctx, gsync.NextOwner(), n)
	copy(body.Bytes(), want)
	return transport.NewOwnedVec(head, body, rpcPad(n)), want
}

// frame is one yamux frame parsed out of a conn's log.
type frame struct {
	typ    uint8
	flags  uint16
	stream uint32
	length uint32
	body   []byte
}

func parseFrames(log []byte) []frame {
	var out []frame
	for len(log) >= headerSize {
		h := header(log[:headerSize])
		f := frame{typ: h.MsgType(), flags: h.Flags(), stream: h.StreamID(), length: h.Length()}
		log = log[headerSize:]
		if f.typ == typeData {
			n := int(f.length)
			if n > len(log) {
				n = len(log)
			}
			f.body = log[:n]
			log = log[n:]
		}
		out = append(out, f)
	}
	return out
}

// dataLengths returns the lengths of the DATA frames on stream id, and their bytes joined.
func dataLengths(log []byte, id uint32) ([]int, []byte) {
	var lens []int
	var all []byte
	for _, f := range parseFrames(log) {
		if f.typ == typeData && f.stream == id && f.length > 0 {
			lens = append(lens, int(f.length))
			all = append(all, f.body...)
		}
	}
	return lens, all
}

// streamFrames returns stream id's DATA frames ("data N") and FIN and RST frames ("fin", "rst") in wire order.
func streamFrames(log []byte, id uint32) []string {
	var out []string
	for _, f := range parseFrames(log) {
		switch {
		case f.stream != id:
		case f.typ == typeData && f.length > 0:
			out = append(out, "data "+strconv.Itoa(int(f.length)))
		case f.flags&flagRST != 0:
			out = append(out, "rst")
		case f.flags&flagFIN != 0:
			out = append(out, "fin")
		}
	}
	return out
}

// wantFrameBytes is the head (0xAA), the body and the pad of an ownedVec frame.
func wantFrameBytes(headLen int, body []byte) []byte {
	out := bytes.Repeat([]byte{0xAA}, headLen)
	out = append(out, body...)
	return append(out, make([]byte, rpcPad(len(body)))...)
}

// background runs f on the pool and returns a channel that gets its result.
func background(ctx context.Context, f func() error) <-chan error {
	ch := make(chan error, 1)
	context.Pool(ctx).Submit(ctx, func() { ch <- f() })
	return ch
}

func waitErr(ch <-chan error) (error, bool) {
	select {
	case err := <-ch:
		return err, true
	case <-time.After(5 * time.Second):
		return nil, false
	}
}

// goldenPath is the DATA-length golden the Python yamux test compares against.
const goldenPath = "testdata/data_lengths.golden"

// readGolden reads the golden: "<payload> <head> <pad> <len>,<len>,..." per line, '#' comments.
func readGolden(t *testing.T) map[int][]int {
	t.Helper()
	f, err := os.Open(goldenPath)
	if err != nil {
		t.Fatalf("%s: readGolden: %s", t.Name(), err)
	}
	defer f.Close()
	out := map[int][]int{}
	sc := bufio.NewScanner(f)
	for sc.Scan() {
		line := strings.TrimSpace(sc.Text())
		if line == "" || strings.HasPrefix(line, "#") {
			continue
		}
		fields := strings.Fields(line)
		n, _ := strconv.Atoi(fields[0])
		var lens []int
		for _, l := range strings.Split(fields[3], ",") {
			v, _ := strconv.Atoi(l)
			lens = append(lens, v)
		}
		out[n] = lens
	}
	return out
}

func TestWriteVec(t *testing.T) {
	t.Parallel()

	golden := readGolden(t)

	tests := []struct {
		name string
		run  func(t *testing.T) error
	}{
		{
			name: "Success: a 1 MiB payload reaches the peer intact from the caller's own array and is released once, after its last byte was written",
			run: func(t *testing.T) error {
				p := newPair(t, true, true)
				var c counter
				v, body := ownedVec(t.Context(), rpcHead, sizes.MiB, 1)
				bodyAddr := addrOf(v.Body())
				if err := p.stream.WriteVec(transport.XXXWithReleaseHook(v, c.hook(p.conn))); err != nil {
					return fmt.Errorf("WriteVec: %w", err)
				}
				want := wantFrameBytes(rpcHead, body)
				waitFor(t, "the frame written", func() bool { _, got := dataLengths(p.conn.logged(), p.stream.id); return len(got) >= len(want) })
				_, got := dataLengths(p.conn.logged(), p.stream.id)
				if !bytes.Equal(got, want) {
					return errors.New("the DATA bytes are not head + payload + pad")
				}
				waitFor(t, "the release", func() bool { return c.n.Load() >= 1 })
				if n := c.n.Load(); n != 1 {
					return fmt.Errorf("released %d times, want 1", n)
				}
				if w := c.written.Load(); w < int64(len(want)) {
					return fmt.Errorf("released after %d bytes were written, want after all %d frame bytes", w, len(want))
				}
				found := false
				for _, b := range p.vconn.batchList() {
					for _, a := range b {
						found = found || a == bodyAddr
					}
				}
				if !found {
					return errors.New("no writev part starts at the caller's payload array: the body was copied")
				}
				return nil
			},
		},
		{
			name: "Success: the send loop coalesces 3 queued frames into one writev",
			run: func(t *testing.T) error {
				p := newPair(t, true, true)
				stalled := p.conn.stall()
				if err := p.client.sendMsg(encode(typePing, flagACK, 0, 9), nil, nil, true); err != nil {
					return err
				}
				<-stalled
				for i := range 3 {
					v, _ := ownedVec(t.Context(), rpcHead, 100, byte(i))
					if err := p.stream.WriteVec(v); err != nil {
						return err
					}
				}
				// The stalled call (recorded when it resumes) writes the pong; the next batch must hold the 3 frames:
				// header, head and body each (100 bytes need no pad).
				before := len(p.vconn.batchList())
				p.conn.release()
				waitFor(t, "the batch", func() bool { return len(p.vconn.batchList()) > before+1 })
				b := p.vconn.batchList()[before+1]
				if len(b) < 9 {
					return fmt.Errorf("the batch after the stall has %d parts, want >= 9 (3 frames)", len(b))
				}
				return nil
			},
		},
		{
			name: "Success: a 1 KiB frame is one DATA frame (head, payload and pad)",
			run: func(t *testing.T) error {
				return checkLengths(t, sizes.KiB, golden)
			},
		},
		{
			name: "Success: at payload+pad >= directMin the head is its own DATA frame and the payload starts a fresh one (4 KiB)",
			run: func(t *testing.T) error {
				return checkLengths(t, 4*sizes.KiB, golden)
			},
		},
		{
			name: "Success: a 64 KiB - 16 B payload is one DATA frame after the head's",
			run: func(t *testing.T) error {
				return checkLengths(t, 64*sizes.KiB-16, golden)
			},
		},
		{
			name: "Success: an exact 64 KiB payload is cut at MaxMessageSize with the pad in the last chunk",
			run: func(t *testing.T) error {
				return checkLengths(t, 64*sizes.KiB, golden)
			},
		},
		{
			name: "Success: a 1 MiB payload is cut at MaxMessageSize",
			run: func(t *testing.T) error {
				return checkLengths(t, sizes.MiB, golden)
			},
		},
		{
			name: "Success: with the send window at 10 KiB a 64 KiB - 16 B payload is not cut: its one DATA frame goes after the window update",
			run: func(t *testing.T) error {
				p := newPair(t, true, false)
				atomic.StoreUint32(&p.stream.sendWindow, 10*sizes.KiB)
				v, body := ownedVec(t.Context(), rpcHead, 64*sizes.KiB-16, 3)
				done := background(t.Context(), func() error { return p.stream.WriteVec(v) })
				time.Sleep(50 * time.Millisecond)
				p.stream.incrSendWindow(encode(typeWindowUpdate, 0, p.stream.id, 256*sizes.KiB), 0)
				err, ok := waitErr(done)
				if !ok || err != nil {
					return fmt.Errorf("WriteVec: returned %v, err %v", ok, err)
				}
				want := wantFrameBytes(rpcHead, body)
				waitFor(t, "the frame written", func() bool { _, got := dataLengths(p.conn.logged(), p.stream.id); return len(got) >= len(want) })
				lens, _ := dataLengths(p.conn.logged(), p.stream.id)
				if fmt.Sprint(lens) != fmt.Sprint([]int{rpcHead, 64*sizes.KiB - 16 + rpcPad(64*sizes.KiB-16)}) {
					return fmt.Errorf("DATA lengths %v, want the head's and one payload frame", lens)
				}
				return nil
			},
		},
		{
			name: "Success: shutdown with queued frames releases every Vec exactly once, also one written concurrently with the shutdown",
			run: func(t *testing.T) error {
				for range 1000 {
					if err := shutdownRelease(t); err != nil {
						return err
					}
				}
				return nil
			},
		},
		{
			name: "Success: a frame written after the session closed is released once by the call",
			run: func(t *testing.T) error {
				p := newPair(t, true, true)
				var c counter
				// sendHook runs before the enqueue: the session is fully closed (drained) when the frame is queued.
				p.client.sendHook = func(header) {
					p.client.sendHook = nil
					p.client.Close()
				}
				v, _ := ownedVec(t.Context(), rpcHead, 100, 1)
				if err := p.stream.WriteVec(transport.XXXWithReleaseHook(v, c.hook(p.conn))); err == nil {
					return errors.New("WriteVec on a closed session: got err == nil")
				}
				if n := c.n.Load(); n != 1 {
					return fmt.Errorf("released %d times, want 1", n)
				}
				return nil
			},
		},
		{
			name: "Success: window exhausted mid-frame then the deadline: the Vec is released once, only after its queued chunks were written",
			run: func(t *testing.T) error {
				p := newPair(t, true, false)
				var c counter
				atomic.StoreUint32(&p.stream.sendWindow, 3*65524)
				stalled := p.conn.stall()
				v, _ := ownedVec(t.Context(), rpcHead, 5*65524, 4)
				p.stream.SetWriteDeadline(time.Now().Add(100 * time.Millisecond))
				err := p.stream.WriteVec(transport.XXXWithReleaseHook(v, c.hook(p.conn)))
				if err == nil {
					return errors.New("WriteVec: got err == nil, want a timeout")
				}
				<-stalled
				if n := c.n.Load(); n != 0 {
					return fmt.Errorf("released %d times while its queued chunks were not written, want 0", n)
				}
				p.conn.release()
				waitFor(t, "the release", func() bool { return c.n.Load() >= 1 })
				time.Sleep(10 * time.Millisecond)
				if n := c.n.Load(); n != 1 {
					return fmt.Errorf("released %d times, want 1", n)
				}
				// The window (3 x 65524), spent down to frontReserve (the window ordinary writes leave for an RPC ping
				// or pong), held the head and the chunks queued before the deadline.
				if w := c.written.Load(); w < int64(3*65524-frontReserve) {
					return fmt.Errorf("released after %d bytes were written, want after the head and the queued chunks", w)
				}
				return nil
			},
		},
		{
			name: "Success: the session dies while a WriteVec is parked on the window: the Vec is released once",
			run: func(t *testing.T) error {
				p := newPair(t, true, false)
				var c counter
				atomic.StoreUint32(&p.stream.sendWindow, 65524)
				v, _ := ownedVec(t.Context(), rpcHead, 3*65524, 5)
				done := background(t.Context(), func() error { return p.stream.WriteVec(transport.XXXWithReleaseHook(v, c.hook(p.conn))) })
				time.Sleep(50 * time.Millisecond)
				p.client.Close()
				err, ok := waitErr(done)
				if !ok || err == nil {
					return fmt.Errorf("WriteVec: returned %v, err %v, want an error", ok, err)
				}
				waitFor(t, "the release", func() bool { return c.n.Load() >= 1 })
				time.Sleep(10 * time.Millisecond)
				if n := c.n.Load(); n != 1 {
					return fmt.Errorf("released %d times, want 1", n)
				}
				return nil
			},
		},
		{
			name: "Success: a deadline mid-frame concurrent with the shutdown releases the Vec once",
			run: func(t *testing.T) error {
				for range 50 {
					p := newPair(t, true, false)
					var c counter
					atomic.StoreUint32(&p.stream.sendWindow, 65524)
					v, _ := ownedVec(t.Context(), rpcHead, 3*65524, 6)
					p.stream.SetWriteDeadline(time.Now().Add(5 * time.Millisecond))
					done := background(t.Context(), func() error { return p.stream.WriteVec(transport.XXXWithReleaseHook(v, c.hook(p.conn))) })
					time.Sleep(5 * time.Millisecond)
					p.client.Close()
					if _, ok := waitErr(done); !ok {
						return errors.New("WriteVec did not return")
					}
					waitFor(t, "the release", func() bool { return c.n.Load() >= 1 })
					if n := c.n.Load(); n != 1 {
						return fmt.Errorf("released %d times, want 1", n)
					}
				}
				return nil
			},
		},
		{
			name: "Success: a release-only marker refused after the queue closed waits until the stalled Write returns and the send loop exits",
			run: func(t *testing.T) error {
				for range 1000 {
					if err := stalledMarker(t); err != nil {
						return err
					}
				}
				return nil
			},
		},
		{
			name: "Success: without writev a body larger than stageBody is not copied: each frame costs 2 Writes (staged headers + head, then the body)",
			run: func(t *testing.T) error {
				p := newPair(t, false, true)
				stalled := p.conn.stall()
				if err := p.client.sendMsg(encode(typePing, flagACK, 0, 9), nil, nil, true); err != nil {
					return err
				}
				<-stalled
				// stageBody + 4 bytes: 4 + stageBody + 4 is 8-byte aligned, so the frame has no pad.
				const body = stageBody + 4
				for i := range 3 {
					v, _ := ownedVec(t.Context(), rpcHead, body, byte(i))
					if err := p.stream.WriteVec(v); err != nil {
						return err
					}
				}
				before := p.conn.writeCount()
				total := p.conn.loggedLen()
				p.conn.release()
				waitFor(t, "the frames written", func() bool { return p.conn.loggedLen() >= total+3*(2*headerSize+rpcHead+body) })
				if got := p.conn.writeCount() - before - 1; got != 6 {
					return fmt.Errorf("%d Writes for 3 frames, want 6", got)
				}
				return nil
			},
		},
		{
			name: "Success: a Vec used after WriteVec panics (owner check)",
			run: func(t *testing.T) error {
				p := newPair(t, true, true)
				v, _ := ownedVec(t.Context(), rpcHead, 100, 7)
				if err := p.stream.WriteVec(v); err != nil {
					return err
				}
				if !panicked(func() { _ = v.Head() }) {
					return errors.New("reading the Vec after WriteVec did not panic")
				}
				return nil
			},
		},
	}

	for _, test := range tests {
		if err := test.run(t); err != nil {
			t.Errorf("TestWriteVec(%s): %s", test.name, err)
		}
	}
}

// checkLengths writes one RPC-shaped frame of an n-byte payload with an unlimited send window and compares the DATA
// frame lengths with the golden's.
func checkLengths(t *testing.T, n int, golden map[int][]int) error {
	p := newPairWindow(t, true, true, 64*sizes.MiB)
	v, body := ownedVec(t.Context(), rpcHead, n, 2)
	if err := p.stream.WriteVec(v); err != nil {
		return err
	}
	want := wantFrameBytes(rpcHead, body)
	waitFor(t, "the frame written", func() bool { _, got := dataLengths(p.conn.logged(), p.stream.id); return len(got) >= len(want) })
	lens, got := dataLengths(p.conn.logged(), p.stream.id)
	if !bytes.Equal(got, want) {
		return errors.New("the DATA bytes are not head + payload + pad")
	}
	if fmt.Sprint(lens) != fmt.Sprint(golden[n]) {
		return fmt.Errorf("DATA lengths %v, want %v (golden)", lens, golden[n])
	}
	return nil
}

// shutdownRelease queues frames behind a stalled write, writes one more concurrently with the session's shutdown, and
// checks every Vec was released exactly once.
func shutdownRelease(t *testing.T) error {
	p := newPair(t, true, true)
	var c counter
	stalled := p.conn.stall()
	if err := p.client.sendMsg(encode(typePing, flagACK, 0, 9), nil, nil, true); err != nil {
		return err
	}
	<-stalled
	const queued = 3
	for i := range queued {
		v, _ := ownedVec(t.Context(), rpcHead, 100, byte(i))
		if err := p.stream.WriteVec(transport.XXXWithReleaseHook(v, c.hook(p.conn))); err != nil {
			return err
		}
	}
	v, _ := ownedVec(t.Context(), rpcHead, 100, 9)
	late := background(t.Context(), func() error { return p.stream.WriteVec(transport.XXXWithReleaseHook(v, c.hook(p.conn))) })
	closed := background(t.Context(), func() error { return p.client.Close() })
	p.conn.release()
	if _, ok := waitErr(late); !ok {
		return errors.New("the concurrent WriteVec did not return")
	}
	if _, ok := waitErr(closed); !ok {
		return errors.New("Close did not return")
	}
	p.server.Close()
	if n := c.n.Load(); n != queued+1 {
		return fmt.Errorf("%d releases, want %d (each Vec exactly once)", n, queued+1)
	}
	return nil
}

// stalledMarker parks the send loop inside a Write of a frame's first chunk, closes the session while the rest of the
// frame waits for window, and checks the Vec, whose marker is refused by the closed queue, is not released before the
// stalled Write returns and the loop exits.
func stalledMarker(t *testing.T) error {
	p := newPair(t, true, false)
	var c counter
	atomic.StoreUint32(&p.stream.sendWindow, rpcHead+65524)
	stalled := p.conn.stall()
	v, _ := ownedVec(t.Context(), rpcHead, 3*65524, 8)
	done := background(t.Context(), func() error { return p.stream.WriteVec(transport.XXXWithReleaseHook(v, c.hook(p.conn))) })
	<-stalled
	// The head and the first chunk are queued (they spent the window down to frontReserve, the window ordinary writes
	// leave for an RPC ping or pong); the rest waits for window.
	waitFor(t, "the first chunk queued", func() bool { return atomic.LoadUint32(&p.stream.sendWindow) == frontReserve })
	closed := background(t.Context(), func() error { return p.client.Close() })
	if _, ok := waitErr(done); !ok {
		return errors.New("WriteVec did not return after the shutdown")
	}
	time.Sleep(time.Millisecond)
	if n := c.n.Load(); n != 0 {
		return fmt.Errorf("released %d times while the send loop was still inside Write, want 0", n)
	}
	p.conn.release()
	if _, ok := waitErr(closed); !ok {
		return errors.New("Close did not return")
	}
	p.server.Close()
	if n := c.n.Load(); n != 1 {
		return fmt.Errorf("released %d times, want 1", n)
	}
	return nil
}

func TestBorrowedVec(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name string
		run  func(t *testing.T) error
	}{
		{
			name: "Success: done does not fire before the write and fires once after it",
			run: func(t *testing.T) error {
				p := newPair(t, true, true)
				var fired atomic.Int32
				stalled := p.conn.stall()
				if err := p.client.sendMsg(encode(typePing, flagACK, 0, 9), nil, nil, true); err != nil {
					return err
				}
				<-stalled
				head := buffers.Get(t.Context(), gsync.NextOwner(), rpcHead)
				body := pattern(100, 1)
				if err := p.stream.WriteVec(transport.NewBorrowedVec(head, body, func() { fired.Add(1) }, rpcPad(100))); err != nil {
					return err
				}
				time.Sleep(10 * time.Millisecond)
				if n := fired.Load(); n != 0 {
					return fmt.Errorf("done fired %d times before the write, want 0", n)
				}
				p.conn.release()
				waitFor(t, "done", func() bool { return fired.Load() >= 1 })
				time.Sleep(5 * time.Millisecond)
				if n := fired.Load(); n != 1 {
					return fmt.Errorf("done fired %d times, want 1", n)
				}
				return nil
			},
		},
		{
			name: "Success: done fires once when the write fails",
			run: func(t *testing.T) error {
				p := newPair(t, true, true)
				var fired atomic.Int32
				p.conn.fail(io.ErrClosedPipe)
				head := buffers.Get(t.Context(), gsync.NextOwner(), rpcHead)
				_ = p.stream.WriteVec(transport.NewBorrowedVec(head, pattern(100, 2), func() { fired.Add(1) }, rpcPad(100)))
				waitFor(t, "done", func() bool { return fired.Load() >= 1 })
				<-p.client.CloseChan()
				time.Sleep(5 * time.Millisecond)
				if n := fired.Load(); n != 1 {
					return fmt.Errorf("done fired %d times, want 1", n)
				}
				return nil
			},
		},
		{
			name: "Success: done fires once from the shutdown drain",
			run: func(t *testing.T) error {
				p := newPair(t, true, true)
				var fired atomic.Int32
				stalled := p.conn.stall()
				if err := p.client.sendMsg(encode(typePing, flagACK, 0, 9), nil, nil, true); err != nil {
					return err
				}
				<-stalled
				head := buffers.Get(t.Context(), gsync.NextOwner(), rpcHead)
				if err := p.stream.WriteVec(transport.NewBorrowedVec(head, pattern(100, 3), func() { fired.Add(1) }, rpcPad(100))); err != nil {
					return err
				}
				p.conn.fail(io.ErrClosedPipe)
				closed := background(t.Context(), func() error { return p.client.Close() })
				p.conn.release()
				if _, ok := waitErr(closed); !ok {
					return errors.New("Close did not return")
				}
				if n := fired.Load(); n != 1 {
					return fmt.Errorf("done fired %d times, want 1", n)
				}
				return nil
			},
		},
	}

	for _, test := range tests {
		if err := test.run(t); err != nil {
			t.Errorf("TestBorrowedVec(%s): %s", test.name, err)
		}
	}
}

func TestRefundedWindow(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name string
		w, n uint32
		want uint32
	}{
		{name: "Success: a refund into an empty window is the refund", w: 0, n: 4096, want: 4096},
		{name: "Success: a refund adds to the window", w: 1000, n: 24, want: 1024},
		{name: "Success: a zero refund leaves the window", w: 77, n: 0, want: 77},
		{name: "Success: a refund that reaches math.MaxUint32 exactly is kept whole", w: math.MaxUint32 - 10, n: 10, want: math.MaxUint32},
		{name: "Success: a refund that would wrap past math.MaxUint32 saturates", w: math.MaxUint32 - 10, n: 11, want: math.MaxUint32},
		{name: "Success: a refund into a window already at math.MaxUint32 saturates", w: math.MaxUint32, n: math.MaxUint32, want: math.MaxUint32},
	}

	for _, test := range tests {
		if got := refundedWindow(test.w, test.n); got != test.want {
			t.Errorf("TestRefundedWindow(%s): got %d, want %d", test.name, got, test.want)
		}
	}
}

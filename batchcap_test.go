package yamux

import (
	"io"
	"net"
	"runtime"
	"testing"
	"time"

	gsync "github.com/gostdlib/base/concurrency/sync"
	"github.com/gostdlib/base/context"
)

// wireConn is a tokConn (one send-loop batch per token) that also parses the bytes each batch put on the wire, after
// the batch was let through: it records the wire offset of every pong (PING|ACK) and of every DATA frame on stream
// watch. Bytes are counted after the token, so a batch composed and parked in the gate is still "ahead" of an offset
// snapshot taken while it waits.
type wireConn struct {
	*tokConn
	watch uint32

	mu     gsync.Mutex
	hdr    []byte
	left   int
	total  int64
	pongs  []int64
	watchd []int64
}

func (c *wireConn) scan(p []byte) {
	for len(p) > 0 {
		if c.left == 0 {
			k := min(headerSize-len(c.hdr), len(p))
			c.hdr = append(c.hdr, p[:k]...)
			p, c.total = p[k:], c.total+int64(k)
			if len(c.hdr) < headerSize {
				return
			}
			h := header(c.hdr)
			c.hdr = c.hdr[:0]
			switch {
			case h.MsgType() == typePing && h.Flags()&flagACK != 0:
				c.pongs = append(c.pongs, c.total)
			case h.MsgType() == typeData:
				c.left = int(h.Length())
				if h.StreamID() == c.watch && c.watch != 0 {
					c.watchd = append(c.watchd, c.total)
				}
			}
			continue
		}
		k := min(c.left, len(p))
		c.left -= k
		p, c.total = p[k:], c.total+int64(k)
	}
}

func (c *wireConn) Write(p []byte) (int, error) {
	n, err := c.tokConn.Write(p)
	c.mu.Lock()
	c.scan(p[:n])
	c.mu.Unlock()
	return n, err
}

func (c *wireConn) WriteBuffers(bufs *net.Buffers) (int64, error) {
	keep := append(net.Buffers(nil), (*bufs)...)
	n, err := c.tokConn.WriteBuffers(bufs)
	c.mu.Lock()
	for _, b := range keep {
		c.scan(b)
	}
	c.mu.Unlock()
	return n, err
}

func (c *wireConn) snapshot() (total int64, pongs, watchd int) {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.total, len(c.pongs), len(c.watchd)
}

// TestPongUnderFlood: the session floods its streams with 64 KiB messages over a link that moves one batch per token
// (no clock: the bounds are in wire bytes, which are wire time at any link rate). The peer pings; the yamux pong must
// reach the wire with at most maxPong bytes ahead of it, counted from the moment the ping was handled (the batch
// already composed counts): 100 KB/s x 10 s pong wait = 1,000,000 bytes is the budget, and maxPong (the batch cap and
// one frame) keeps it under a third. A small WriteVec on an idle stream (how a server answers an RPC-level ping: a
// DATA frame) must have at most maxIdle bytes ahead of it: the sparse lane sends it in the next batch, where it used
// to wait behind every flooding stream's data (2.8-16.8 MB). The Write row floods with copied frames, whose full
// length must count toward the cap; the 256-stream row floods WriteVec with RPC heads, whose head frames are small
// but never whole messages (they must not ride the sparse lane).
func TestPongUnderFlood(t *testing.T) {
	// Not parallel: it sets GOMAXPROCS (global), as TestSendFairness does, so the floods keep the queue full.
	defer runtime.GOMAXPROCS(runtime.GOMAXPROCS(1))

	const (
		samples = 8
		every   = 30
		maxPong = 320 * 1024
		maxIdle = 600 * 1024
	)
	tests := []struct {
		name    string
		streams int
		head    int
		write   bool
	}{
		{name: "Success: 24 streams flooding headless WriteVec leave the pong and an idle stream's frame within the bounds", streams: 24},
		{name: "Success: 24 streams flooding 64 KiB Writes leave the pong and an idle stream's frame within the bounds", streams: 24, write: true},
		{name: "Success: 256 streams flooding WriteVec with RPC heads leave the pong and an idle stream's frame within the bounds", streams: 256, head: rpcHead},
	}
	for _, test := range tests {
		pong, idleData := pongUnderFlood(t, test.streams, test.head, test.write, samples, every)
		t.Logf("TestPongUnderFlood(%s): bytes ahead of the pong %v; ahead of a small WriteVec on an idle stream %v", test.name, pong, idleData)
		if len(pong) < samples || len(idleData) < samples {
			t.Errorf("TestPongUnderFlood(%s): got %d pongs and %d idle frames on the wire, want %d each", test.name, len(pong), len(idleData), samples)
			continue
		}
		for i := range pong {
			if pong[i] > maxPong {
				t.Errorf("TestPongUnderFlood(%s): sample %d: %d bytes reached the wire ahead of the pong, want <= %d", test.name, i, pong[i], maxPong)
			}
			if idleData[i] > maxIdle {
				t.Errorf("TestPongUnderFlood(%s): sample %d: %d bytes ahead of a small WriteVec on an idle stream, want <= %d", test.name, i, idleData[i], maxIdle)
			}
		}
	}
}

// pongUnderFlood runs one TestPongUnderFlood row: streams flooding streams (WriteVec with head-byte heads, or 64 KiB
// Writes when write), and every every batches a ping from the peer plus a 16-byte WriteVec on an idle stream. It
// returns the wire bytes ahead of each pong and of each idle frame.
func pongUnderFlood(t *testing.T, streams, head int, write bool, samples, every int) (pongAhead, dataAhead []int64) {
	ctx := t.Context()
	c1, c2 := net.Pipe()
	wc := &wireConn{tokConn: newTokConn(c1, int64(rpcHead+flood64+rpcPad(flood64)))}
	stopFree := make(chan struct{})
	freeDone := make(chan struct{})
	if !context.Pool(ctx).Default().Submit(ctx, func() {
		defer close(freeDone)
		for {
			select {
			case wc.tokens <- struct{}{}:
				<-wc.done
			case <-stopFree:
				return
			}
		}
	}) {
		t.Fatalf("TestPongUnderFlood: Submit refused the work")
	}
	client, err := Client(t.Context(), wc, quietConfig(), nil)
	if err != nil {
		t.Fatalf("TestPongUnderFlood: Client: %s", err)
	}
	server, err := Server(t.Context(), c2, quietConfig(), nil)
	if err != nil {
		t.Fatalf("TestPongUnderFlood: Server: %s", err)
	}
	r := &floodRig{tc: wc.tokConn, client: client, limit: time.After(120 * time.Second)}
	defer func() {
		r.stop.Store(true)
		wc.Close()
		client.Close()
		server.Close()
		c2.Close()
	}()
	for range streams + 1 {
		s, err := client.OpenStream(ctx)
		if err != nil {
			t.Fatalf("TestPongUnderFlood: OpenStream: %s", err)
		}
		p, err := server.AcceptStream()
		if err != nil {
			t.Fatalf("TestPongUnderFlood: AcceptStream: %s", err)
		}
		if !context.Pool(ctx).Default().Submit(ctx, func() { _, _ = io.Copy(io.Discard, p) }) {
			t.Fatalf("TestPongUnderFlood: Submit refused the work")
		}
		r.streams = append(r.streams, s)
	}
	idle := r.streams[streams]
	r.streams = r.streams[:streams]
	wc.mu.Lock()
	wc.watch = idle.id
	wc.mu.Unlock()
	close(stopFree)
	<-freeDone
	flood := make([]byte, flood64)
	for i, s := range r.streams {
		if !context.Pool(ctx).Default().Submit(ctx, func() {
			for !r.stop.Load() {
				if write {
					if _, err := s.Write(flood); err != nil {
						return
					}
					continue
				}
				v, _ := ownedVec(ctx, head, flood64, byte(i))
				if err := s.WriteVec(v); err != nil {
					return
				}
			}
		}) {
			t.Fatalf("TestPongUnderFlood: Submit refused the work")
		}
	}

	for step := 0; step < every*(samples+2); step++ {
		r.quiet(t, "TestPongUnderFlood")
		if step >= every && step%every == 0 && len(pongAhead) < samples {
			t0, np, nw := wc.snapshot()
			if !context.Pool(ctx).Default().Submit(ctx, func() { _, _ = server.Ping() }) {
				t.Fatalf("TestPongUnderFlood: Submit refused the work")
			}
			if !context.Pool(ctx).Default().Submit(ctx, func() {
				v, _ := ownedVec(ctx, rpcHead, 16, 0xee)
				_ = idle.WriteVec(v)
			}) {
				t.Fatalf("TestPongUnderFlood: Submit refused the work")
			}
			for i := 0; i < 2000 && len(client.pongCh) == 0; i++ {
				runtime.Gosched()
			}
			for i := 0; i < 2000; i++ {
				runtime.Gosched()
			}
			for k := 0; k < 400; k++ {
				_, gp, gw := wc.snapshot()
				if gp > np && gw > nw {
					break
				}
				r.step(t, "TestPongUnderFlood")
			}
			wc.mu.Lock()
			if len(wc.pongs) > np {
				pongAhead = append(pongAhead, wc.pongs[np]-t0)
			}
			if len(wc.watchd) > nw {
				dataAhead = append(dataAhead, wc.watchd[nw]-t0)
			}
			wc.mu.Unlock()
		}
		r.step(t, "TestPongUnderFlood")
	}
	return pongAhead, dataAhead
}

// BenchmarkLoopbackThroughput: 4 streams write 1 MiB WriteVec messages over a TCP loopback session; the peer
// discards. b.SetBytes makes it MB/s; it is the fast-link cost of the batch cap (more writev calls per MiB).
func BenchmarkLoopbackThroughput(b *testing.B) {
	ctx := b.Context()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		b.Fatal(err)
	}
	defer ln.Close()
	accepted := make(chan net.Conn, 1)
	if !context.Pool(ctx).Default().Submit(ctx, func() {
		c, _ := ln.Accept()
		accepted <- c
	}) {
		b.Fatal("BenchmarkLoopbackThroughput: Submit refused the work")
	}
	c1, err := net.Dial("tcp", ln.Addr().String())
	if err != nil {
		b.Fatal(err)
	}
	c2 := <-accepted
	client, _ := Client(quietCtx, c1, quietConfig(), nil)
	server, _ := Server(quietCtx, c2, quietConfig(), nil)
	defer client.Close()
	defer server.Close()
	const streams, msg = 4, 1 << 20
	var ss []*Stream
	for range streams {
		s, _ := client.OpenStream(ctx)
		p, _ := server.AcceptStream()
		if !context.Pool(ctx).Default().Submit(ctx, func() { _, _ = io.Copy(io.Discard, p) }) {
			b.Fatal("BenchmarkLoopbackThroughput: Submit refused the work")
		}
		ss = append(ss, s)
	}
	b.SetBytes(msg)
	b.ResetTimer()
	g := context.Pool(ctx).Group()
	per := b.N / streams
	for i, s := range ss {
		n := per
		if i == 0 {
			n += b.N % streams
		}
		g.Go(ctx, func(ctx context.Context) error {
			for j := 0; j < n; j++ {
				v, _ := ownedVec(ctx, rpcHead, msg, 1)
				if err := s.WriteVec(v); err != nil {
					return err
				}
			}
			return nil
		})
	}
	if err := g.Wait(ctx); err != nil {
		b.Fatal(err)
	}
}

// TestOversizeFrame: a DATA frame larger than the batch cap (MaxMessageSize and the window raised to 1 MiB, 300 KiB
// frames) still goes out, alone: the peer reads every byte within a bound.
func TestOversizeFrame(t *testing.T) {
	t.Parallel()

	ctx := t.Context()
	cfg := func() *Config {
		c := quietConfig()
		c.MaxMessageSize = 1 << 20
		c.InitialStreamWindowSize = 1 << 20
		// The 300 KiB frames are over the default receive limit (256 KiB): the peer must accept them.
		c.MaxReceiveFrameSize = 1 << 20
		return c
	}
	c1, c2 := net.Pipe()
	client, err := Client(t.Context(), c1, cfg(), nil)
	if err != nil {
		t.Fatalf("TestOversizeFrame: Client: %s", err)
	}
	server, err := Server(t.Context(), c2, cfg(), nil)
	if err != nil {
		t.Fatalf("TestOversizeFrame: Server: %s", err)
	}
	t.Cleanup(func() { client.Close(); server.Close() })
	s, err := client.OpenStream(ctx)
	if err != nil {
		t.Fatalf("TestOversizeFrame: OpenStream: %s", err)
	}
	p, err := server.AcceptStream()
	if err != nil {
		t.Fatalf("TestOversizeFrame: AcceptStream: %s", err)
	}
	const frames, size = 3, 300 * 1024
	got := make(chan int64, 1)
	if !context.Pool(ctx).Default().Submit(ctx, func() {
		n, _ := io.CopyN(io.Discard, p, frames*size)
		got <- n
	}) {
		t.Fatalf("TestOversizeFrame: Submit refused the work")
	}
	for range frames {
		v, _ := ownedVec(ctx, 0, size, 7)
		if err := s.WriteVec(v); err != nil {
			t.Fatalf("TestOversizeFrame: WriteVec: got err == %s, want err == nil", err)
		}
	}
	select {
	case n := <-got:
		if n != frames*size {
			t.Errorf("TestOversizeFrame: peer read %d bytes, want %d", n, frames*size)
		}
	case <-time.After(10 * time.Second):
		t.Errorf("TestOversizeFrame: the peer did not read %d bytes within 10s", frames*size)
	}
}

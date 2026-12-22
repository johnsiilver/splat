package yamux

import (
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"fmt"
	"io"
	"math/big"
	"net"
	"runtime"
	"sync/atomic"
	"testing"
	"time"

	gsync "github.com/gostdlib/base/concurrency/sync"
	"github.com/gostdlib/base/context"
	"github.com/gostdlib/base/values/sizes"

	"github.com/johnsiilver/splat/buffers"
	"github.com/johnsiilver/splat/transport"
)

// benchHead is the head length of the small RPC-shaped frames the staged-write benchmarks send.
const benchHead = 16

// benchWriters is how many streams write concurrently in the staged-write benchmarks, so the send loop has a batch of
// small items to write at once.
const benchWriters = 8

// countConn is a net.Conn that counts its Write calls. It has no WriteBuffers, so a session over it (or a tls.Conn
// over it) takes the staging path.
type countConn struct {
	net.Conn
	writes atomic.Int64
}

func (c *countConn) Write(p []byte) (int, error) {
	c.writes.Add(1)
	return c.Conn.Write(p)
}

// benchCert is a self-signed ECDSA P-256 certificate for 127.0.0.1, made once for every TLS benchmark.
var benchCert = gsync.OnceValues(func() (tls.Certificate, error) {
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		return tls.Certificate{}, err
	}
	tmpl := &x509.Certificate{
		SerialNumber: big.NewInt(1),
		Subject:      pkix.Name{CommonName: "yamux bench"},
		NotBefore:    time.Now().Add(-time.Hour),
		NotAfter:     time.Now().Add(24 * time.Hour),
		IPAddresses:  []net.IP{net.IPv4(127, 0, 0, 1)},
	}
	der, err := x509.CreateCertificate(rand.Reader, tmpl, tmpl, &key.PublicKey, key)
	if err != nil {
		return tls.Certificate{}, err
	}
	return tls.Certificate{Certificate: [][]byte{der}, PrivateKey: key}, nil
})

// benchTCPPair returns both ends of one loopback TCP connection; the client end is wrapped in a countConn. Both ends
// close in b.Cleanup.
func benchTCPPair(b *testing.B) (client *countConn, server net.Conn) {
	b.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		b.Fatalf("%s: benchTCPPair: Listen: %s", b.Name(), err)
	}
	defer ln.Close()
	type accepted struct {
		conn net.Conn
		err  error
	}
	ch := make(chan accepted, 1)
	ctx := b.Context()
	if !context.Pool(ctx).Default().Submit(ctx, func() {
		c, err := ln.Accept()
		ch <- accepted{conn: c, err: err}
	}) {
		b.Fatalf("%s: benchTCPPair: the Default pool refused the accept", b.Name())
	}
	c, err := net.Dial("tcp", ln.Addr().String())
	if err != nil {
		b.Fatalf("%s: benchTCPPair: Dial: %s", b.Name(), err)
	}
	b.Cleanup(func() { c.Close() })
	a := <-ch
	if a.err != nil {
		b.Fatalf("%s: benchTCPPair: Accept: %s", b.Name(), a.err)
	}
	b.Cleanup(func() { a.conn.Close() })
	return &countConn{Conn: c}, a.conn
}

// benchStagedSessions returns a client and a server session over loopback TCP, with TLS on top when useTLS, and the
// countConn under the client's side: its Write count is the TCP writes the client's send loop caused. Neither side has a
// vectored writer. Both sessions close in b.Cleanup.
func benchStagedSessions(b *testing.B, useTLS bool) (client, server *Session, cc *countConn) {
	b.Helper()
	cc, sc := benchTCPPair(b)
	var cconn, sconn net.Conn = cc, sc
	if useTLS {
		cert, err := benchCert()
		if err != nil {
			b.Fatalf("%s: benchStagedSessions: certificate: %s", b.Name(), err)
		}
		cconn = tls.Client(cc, &tls.Config{InsecureSkipVerify: true, MinVersion: tls.VersionTLS13})
		sconn = tls.Server(sc, &tls.Config{Certificates: []tls.Certificate{cert}, MinVersion: tls.VersionTLS13})
	}
	client, err := Client(quietCtx, cconn, quietConfig(), nil)
	if err != nil {
		b.Fatalf("%s: benchStagedSessions: Client: %s", b.Name(), err)
	}
	b.Cleanup(func() { client.Close() })
	server, err = Server(quietCtx, sconn, quietConfig(), nil)
	if err != nil {
		b.Fatalf("%s: benchStagedSessions: Server: %s", b.Name(), err)
	}
	b.Cleanup(func() { server.Close() })
	if client.writev != nil {
		b.Fatalf("%s: benchStagedSessions: the client session has a vectored writer, want the staging path", b.Name())
	}
	return client, server, cc
}

// benchDiscard reads want bytes from r on the Default pool (it parks until the peer's bytes arrive) and returns the
// channel that gets the read's error.
func benchDiscard(b *testing.B, r io.Reader, want int64) <-chan error {
	b.Helper()
	ctx := b.Context()
	ch := make(chan error, 1)
	if !context.Pool(ctx).Default().Submit(ctx, func() {
		_, err := io.CopyN(io.Discard, r, want)
		ch <- err
	}) {
		b.Fatalf("%s: benchDiscard: the Default pool refused the reader", b.Name())
	}
	return ch
}

// countVecConn is a countConn that keeps the vectored write: its WriteBuffers counts one write and hands the buffers to
// net.Buffers.WriteTo on the conn it wraps (writev on a *net.UnixConn), so a session over it takes the vectored path.
type countVecConn struct {
	*countConn
}

func (c countVecConn) WriteBuffers(bufs *net.Buffers) (int64, error) {
	c.writes.Add(1)
	return bufs.WriteTo(c.Conn)
}

// benchVectoredSessions returns a client and a server session over one Unix connection, and the countConn under the
// client's side, wrapped so the client keeps its vectored writer: its write count is the writev calls the client's send
// loop made. Both sessions close in b.Cleanup.
func benchVectoredSessions(b *testing.B) (client, server *Session, cc *countConn) {
	b.Helper()
	c, sc := benchConnPair(b)
	cc = &countConn{Conn: c}
	client, err := Client(quietCtx, countVecConn{countConn: cc}, quietConfig(), nil)
	if err != nil {
		b.Fatalf("%s: benchVectoredSessions: Client: %s", b.Name(), err)
	}
	b.Cleanup(func() { client.Close() })
	server, err = Server(quietCtx, sc, quietConfig(), nil)
	if err != nil {
		b.Fatalf("%s: benchVectoredSessions: Server: %s", b.Name(), err)
	}
	b.Cleanup(func() { server.Close() })
	if client.writev == nil {
		b.Fatalf("%s: benchVectoredSessions: the client session has no vectored writer", b.Name())
	}
	return client, server, cc
}

// benchStagedWrite is benchSmallWrite over a session without vectored writes: over TLS when useTLS, else over loopback
// TCP behind a wrapper that hides WriteBuffers.
func benchStagedWrite(b *testing.B, useTLS, vec bool, body int) {
	client, server, cc := benchStagedSessions(b, useTLS)
	benchSmallWrite(b, client, server, cc, vec, body)
}

// benchSmallWrite runs b.N small messages (a benchHead-byte head and a body-byte body) split over benchWriters streams
// of client, with WriteVec when vec, else with Write of the same bytes, while server's streams read and discard. It
// stops the clock once the peer has read every byte, and reports cc's Write calls (the client's connection) per message
// as writes/op.
func benchSmallWrite(b *testing.B, client, server *Session, cc *countConn, vec bool, body int) {
	ctx := b.Context()
	msg := benchHead + body
	per := make([]int, benchWriters)
	for i := range per {
		per[i] = b.N / benchWriters
	}
	per[0] += b.N % benchWriters

	streams := make([]*Stream, benchWriters)
	done := make([]<-chan error, benchWriters)
	for i := range streams {
		s, err := client.OpenStream(ctx)
		if err != nil {
			b.Fatalf("%s: benchStagedWrite: OpenStream: %s", b.Name(), err)
		}
		p, err := server.AcceptStream()
		if err != nil {
			b.Fatalf("%s: benchStagedWrite: AcceptStream: %s", b.Name(), err)
		}
		streams[i] = s
		done[i] = benchDiscard(b, p, int64(per[i]*msg))
	}
	// Let the open's frames and the first RTT pings settle before counting writes.
	time.Sleep(10 * time.Millisecond)
	plain := make([]byte, msg)

	b.SetBytes(int64(msg))
	b.ReportAllocs()
	b.ResetTimer()
	before := cc.writes.Load()
	g := context.Pool(ctx).Group()
	for i, s := range streams {
		n := per[i]
		g.Go(ctx, func(ctx context.Context) error {
			for j := 0; j < n; j++ {
				if !vec {
					if _, err := s.Write(plain); err != nil {
						return err
					}
					continue
				}
				head := buffers.Get(ctx, gsync.NextOwner(), benchHead)
				bb := buffers.Get(ctx, gsync.NextOwner(), body)
				if err := s.WriteVec(transport.NewOwnedVec(head, bb, 0)); err != nil {
					return err
				}
			}
			return nil
		})
	}
	if err := g.Wait(ctx); err != nil {
		b.Fatalf("%s: benchSmallWrite: write: %s", b.Name(), err)
	}
	for _, ch := range done {
		if err := <-ch; err != nil {
			b.Fatalf("%s: benchSmallWrite: peer read: %s", b.Name(), err)
		}
	}
	b.StopTimer()
	b.ReportMetric(float64(cc.writes.Load()-before)/float64(b.N), "writes/op")
}

// BenchmarkVectoredWrite is BenchmarkStagedWrite over a Unix connection that keeps its vectored writer (the send loop's
// writev path, writeVectored). writes/op is the writev calls per message.
func BenchmarkVectoredWrite(b *testing.B) {
	for _, method := range []string{"writevec", "write"} {
		for _, body := range []int{64, 1024} {
			b.Run(fmt.Sprintf("conn=unix/method=%s/body=%d", method, body), func(b *testing.B) {
				client, server, cc := benchVectoredSessions(b)
				benchSmallWrite(b, client, server, cc, method == "writevec", body)
			})
		}
	}
}

// benchMultiSessions is how many sessions BenchmarkMultiSessionRecv runs at once: at least GOMAXPROCS, so every P has
// a receive loop that takes receive segments from, and returns them to, the process-wide buffer pools.
func benchMultiSessions() int {
	return max(runtime.GOMAXPROCS(0), 8)
}

// benchMultiSessionRecv runs benchMultiSessions() client/server session pairs, each over its own Unix connection with
// one stream, and has every client write its share of b.N messages of size bytes (one DATA frame each) while its
// server's reader drains them with Reads of a 32 KiB buffer, all concurrently. The clock stops once every reader has read
// every byte.
func benchMultiSessionRecv(b *testing.B, size int) {
	ctx := b.Context()
	n := benchMultiSessions()
	writers := make([]*Stream, n)
	readers := make([]*Stream, n)
	for i := 0; i < n; i++ {
		client, server := benchSessions(b)
		cs, err := client.OpenStream(ctx)
		if err != nil {
			b.Fatalf("%s: benchMultiSessionRecv: OpenStream: %s", b.Name(), err)
		}
		ss, err := server.AcceptStream()
		if err != nil {
			b.Fatalf("%s: benchMultiSessionRecv: AcceptStream: %s", b.Name(), err)
		}
		writers[i], readers[i] = cs, ss
	}
	per := make([]int, n)
	for i := range per {
		per[i] = b.N / n
	}
	per[0] += b.N % n
	msg := make([]byte, size)

	b.SetBytes(int64(size))
	b.ReportAllocs()
	b.ResetTimer()
	g := context.Pool(ctx).Default().Group()
	for i := 0; i < n; i++ {
		cs, ss, k := writers[i], readers[i], per[i]
		g.Go(ctx, func(ctx context.Context) error {
			for j := 0; j < k; j++ {
				if _, err := cs.Write(msg); err != nil {
					return err
				}
			}
			return nil
		})
		g.Go(ctx, func(ctx context.Context) error {
			buf := make([]byte, 32*sizes.KiB)
			want := int64(k) * int64(size)
			for got := int64(0); got < want; {
				m, err := ss.Read(buf)
				if err != nil {
					return err
				}
				got += int64(m)
			}
			return nil
		})
	}
	if err := g.Wait(ctx); err != nil {
		b.Fatalf("%s: benchMultiSessionRecv: %s", b.Name(), err)
	}
	b.StopTimer()
}

// BenchmarkMultiSessionRecv measures many sessions receiving a steady flow of DATA frames at once (512 B frames, which
// the receive buffer coalesces into shared 4 KiB segments, and 8 KiB frames, a pooled segment each): the cost of
// process-wide state every session shares, such as the buffer pools.
func BenchmarkMultiSessionRecv(b *testing.B) {
	for _, size := range []int{512, 8 * sizes.KiB} {
		b.Run(fmt.Sprintf("sessions=%d/size=%d", benchMultiSessions(), size), func(b *testing.B) { benchMultiSessionRecv(b, size) })
	}
}

// BenchmarkStagedWrite measures small RPC-shaped messages from benchWriters streams over a connection without
// vectored writes (the send loop's staging path, writeStaged): over TLS on loopback TCP, the production case, and over
// plain loopback TCP behind a wrapper that hides WriteBuffers. writes/op is the TCP Write calls per message under the
// client's session (under TLS each is one or more records).
func BenchmarkStagedWrite(b *testing.B) {
	for _, conn := range []string{"tls", "count"} {
		for _, method := range []string{"writevec", "write"} {
			for _, body := range []int{64, 256, 1024} {
				b.Run(fmt.Sprintf("conn=%s/method=%s/body=%d", conn, method, body), func(b *testing.B) {
					benchStagedWrite(b, conn == "tls", method == "writevec", body)
				})
			}
		}
	}
}

// benchReadSmall has the client write b.N messages of size bytes, each one DATA frame, on one stream over a Unix
// connection, while the server's reader drains them with Reads of a 32 KiB buffer. It reports the Read calls per MiB
// read as reads/MiB.
func benchReadSmall(b *testing.B, size int, keepalive bool) {
	ctx := b.Context()
	cc, sc := benchConnPair(b)
	conf := DefaultConfig()
	conf.EnableKeepAlive = keepalive
	client, err := Client(quietCtx, cc, conf, nil)
	if err != nil {
		b.Fatalf("%s: benchReadSmall: Client: %s", b.Name(), err)
	}
	b.Cleanup(func() { client.Close() })
	server, err := Server(quietCtx, sc, conf, nil)
	if err != nil {
		b.Fatalf("%s: benchReadSmall: Server: %s", b.Name(), err)
	}
	b.Cleanup(func() { server.Close() })
	cs, err := client.OpenStream(ctx)
	if err != nil {
		b.Fatalf("%s: benchReadSmall: OpenStream: %s", b.Name(), err)
	}
	ss, err := server.AcceptStream()
	if err != nil {
		b.Fatalf("%s: benchReadSmall: AcceptStream: %s", b.Name(), err)
	}
	msg := make([]byte, size)
	buf := make([]byte, 32*sizes.KiB)
	want := int64(b.N) * int64(size)

	b.SetBytes(int64(size))
	b.ReportAllocs()
	b.ResetTimer()
	g := context.Pool(ctx).Group()
	g.Go(ctx, func(ctx context.Context) error {
		for i := 0; i < b.N; i++ {
			if _, err := cs.Write(msg); err != nil {
				return err
			}
		}
		return nil
	})
	var got, reads int64
	for got < want {
		n, err := ss.Read(buf)
		if err != nil {
			b.Fatalf("%s: benchReadSmall: Read: %s", b.Name(), err)
		}
		got += int64(n)
		reads++
	}
	b.StopTimer()
	if err := g.Wait(ctx); err != nil {
		b.Fatalf("%s: benchReadSmall: write: %s", b.Name(), err)
	}
	b.ReportMetric(float64(reads)*float64(sizes.MiB)/float64(got), "reads/MiB")
}

// BenchmarkReadSmall measures receiving a long run of small DATA frames on one stream into a reader that reads with a
// 32 KiB buffer (segmentedBuffer.Read).
func BenchmarkReadSmall(b *testing.B) {
	for _, size := range []int{64, 512} {
		b.Run(fmt.Sprintf("size=%d", size), func(b *testing.B) { benchReadSmall(b, size, false) })
	}
}

// benchReadBuffered times only the reads of b.N messages of size bytes: the client writes them in batches of 128 KiB
// (half the stream window), each batch is fully buffered on the server's stream before the clock starts, then the
// reader drains it with Reads of a 32 KiB buffer. It isolates the receive buffer's read path (segmentedBuffer.Read and
// Stream.Read) from the sender, and reports the Read calls per MiB as reads/MiB.
func benchReadBuffered(b *testing.B, size int) {
	ctx := b.Context()
	client, server := benchSessions(b)
	cs, err := client.OpenStream(ctx)
	if err != nil {
		b.Fatalf("%s: benchReadBuffered: OpenStream: %s", b.Name(), err)
	}
	ss, err := server.AcceptStream()
	if err != nil {
		b.Fatalf("%s: benchReadBuffered: AcceptStream: %s", b.Name(), err)
	}
	msg := make([]byte, size)
	buf := make([]byte, 32*sizes.KiB)
	batch := 128 * sizes.KiB / size

	b.SetBytes(int64(size))
	b.ReportAllocs()
	b.ResetTimer()
	var got, reads int64
	for left := b.N; left > 0; left -= batch {
		k := min(uint32(left), uint32(batch))
		b.StopTimer()
		for i := uint32(0); i < k; i++ {
			if _, err := cs.Write(msg); err != nil {
				b.Fatalf("%s: benchReadBuffered: Write: %s", b.Name(), err)
			}
		}
		want := k * uint32(size)
		for ss.recvBuf.Len() < want {
			time.Sleep(10 * time.Microsecond)
		}
		b.StartTimer()
		for n := uint32(0); n < want; {
			m, err := ss.Read(buf)
			if err != nil {
				b.Fatalf("%s: benchReadBuffered: Read: %s", b.Name(), err)
			}
			n += uint32(m)
			got += int64(m)
			reads++
		}
	}
	b.StopTimer()
	b.ReportMetric(float64(reads)*float64(sizes.MiB)/float64(got), "reads/MiB")
}

// BenchmarkReadBuffered measures draining a stream's buffered run of small DATA frames with 32 KiB Reads, sender
// excluded.
func BenchmarkReadBuffered(b *testing.B) {
	for _, size := range []int{64, 512} {
		b.Run(fmt.Sprintf("size=%d", size), func(b *testing.B) { benchReadBuffered(b, size) })
	}
}

// BenchmarkRecvKeepalive is BenchmarkReadSmall for 64-byte frames with keepalive on and off, so the receive loop's
// per-frame keepalive work shows as the difference.
func BenchmarkRecvKeepalive(b *testing.B) {
	for _, on := range []bool{false, true} {
		b.Run(fmt.Sprintf("keepalive=%t", on), func(b *testing.B) { benchReadSmall(b, 64, on) })
	}
}

// headerConn is a net.Conn whose Read serves n copies of one frame header once start is closed, then io.EOF. Writes are
// discarded. It isolates the receive loop's per-header cost.
type headerConn struct {
	start  chan struct{}
	closed chan struct{}
	once   gsync.Once
	wire   []byte
	pos    int
	left   int
}

// newHeaderConn returns a headerConn that serves n copies of hdr.
func newHeaderConn(hdr header, n int) *headerConn {
	const copies = 4096
	wire := make([]byte, 0, copies*headerSize)
	for i := 0; i < copies; i++ {
		wire = append(wire, hdr[:]...)
	}
	return &headerConn{start: make(chan struct{}), closed: make(chan struct{}), wire: wire, left: n * headerSize}
}

func (c *headerConn) Read(p []byte) (int, error) {
	select {
	case <-c.start:
	case <-c.closed:
		return 0, net.ErrClosed
	}
	if c.left == 0 {
		return 0, io.EOF
	}
	if len(p) > c.left {
		p = p[:c.left]
	}
	n := copy(p, c.wire[c.pos:])
	c.pos = (c.pos + n) % len(c.wire)
	c.left -= n
	return n, nil
}

func (c *headerConn) Write(p []byte) (int, error) {
	select {
	case <-c.closed:
		return 0, net.ErrClosed
	default:
	}
	return len(p), nil
}

func (c *headerConn) Close() error {
	c.once.Do(func() { close(c.closed) })
	return nil
}

func (c *headerConn) LocalAddr() net.Addr              { return nil }
func (c *headerConn) RemoteAddr() net.Addr             { return nil }
func (c *headerConn) SetDeadline(time.Time) error      { return nil }
func (c *headerConn) SetReadDeadline(time.Time) error  { return nil }
func (c *headerConn) SetWriteDeadline(time.Time) error { return nil }

// BenchmarkRecvHeader measures the receive loop's cost per frame header, with keepalive on and off: the session reads
// b.N window updates for a stream it does not have (each is read, checked and dropped) and the clock stops when its
// receive loop reaches the end of the input.
func BenchmarkRecvHeader(b *testing.B) {
	for _, on := range []bool{false, true} {
		b.Run(fmt.Sprintf("keepalive=%t", on), func(b *testing.B) {
			conn := newHeaderConn(encode(typeWindowUpdate, 0, 999, 0), b.N)
			conf := DefaultConfig()
			conf.EnableKeepAlive = on
			sess, err := Client(quietCtx, conn, conf, nil)
			if err != nil {
				b.Fatalf("BenchmarkRecvHeader: Client: %s", err)
			}
			b.Cleanup(func() { sess.Close() })
			b.ReportAllocs()
			b.ResetTimer()
			close(conn.start)
			<-sess.recvDoneCh
			b.StopTimer()
		})
	}
}

// BenchmarkStagedWriteLarge is BenchmarkStagedWrite over TLS with WriteVec bodies between the stageBody candidates
// measured (1, 4 and 16 KiB), so the cost of copying a body into the stage can be weighed against a Write of its own.
func BenchmarkStagedWriteLarge(b *testing.B) {
	for _, body := range []int{2 * sizes.KiB, 6 * sizes.KiB, 12 * sizes.KiB} {
		b.Run(fmt.Sprintf("conn=tls/method=writevec/body=%d", body), func(b *testing.B) {
			benchStagedWrite(b, true, true, body)
		})
	}
}

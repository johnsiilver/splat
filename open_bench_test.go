package yamux

import (
	"io"
	"net"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/gostdlib/base/context"

	"github.com/johnsiilver/splat/errors"
)

// benchMsgSize is the size of each request and each reply in the benchmarks below.
const benchMsgSize = 64

// benchListener listens on a Unix socket in a short directory under /tmp, because b.TempDir() on macOS can make the
// socket path longer than the ~104 bytes a sun_path holds. The directory and the listener go away in b.Cleanup.
func benchListener(b *testing.B) (net.Listener, string) {
	b.Helper()
	dir, err := os.MkdirTemp("/tmp", "ymx")
	if err != nil {
		b.Fatalf("%s: benchListener: MkdirTemp: %s", b.Name(), err)
	}
	b.Cleanup(func() { os.RemoveAll(dir) })
	path := filepath.Join(dir, "s")
	ln, err := net.Listen("unix", path)
	if err != nil {
		b.Fatalf("%s: benchListener: Listen(%s): %s", b.Name(), path, err)
	}
	b.Cleanup(func() { ln.Close() })
	return ln, path
}

// benchConnPair returns both ends of one Unix connection. Both ends close in b.Cleanup.
func benchConnPair(b *testing.B) (client, server net.Conn) {
	b.Helper()
	ln, path := benchListener(b)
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
		b.Fatalf("%s: benchConnPair: the Default pool refused the accept", b.Name())
	}
	client, err := net.Dial("unix", path)
	if err != nil {
		b.Fatalf("%s: benchConnPair: Dial(%s): %s", b.Name(), path, err)
	}
	b.Cleanup(func() { client.Close() })
	a := <-ch
	if a.err != nil {
		b.Fatalf("%s: benchConnPair: Accept: %s", b.Name(), a.err)
	}
	b.Cleanup(func() { a.conn.Close() })
	return client, a.conn
}

// benchSessions returns a client and a server Session over one Unix connection. Keepalive is off so no ping runs
// during the measurement. Both sessions close in b.Cleanup.
func benchSessions(b *testing.B) (client, server *Session) {
	b.Helper()
	return benchSessionsWithConfig(b, DefaultConfig())
}

func benchSessionsWithConfig(b *testing.B, conf *Config) (client, server *Session) {
	b.Helper()
	cc, sc := benchConnPair(b)
	conf.EnableKeepAlive = false
	client, err := Client(quietCtx, cc, conf, nil)
	if err != nil {
		b.Fatalf("%s: benchSessions: Client: %s", b.Name(), err)
	}
	b.Cleanup(func() { client.Close() })
	server, err = Server(quietCtx, sc, conf, nil)
	if err != nil {
		b.Fatalf("%s: benchSessions: Server: %s", b.Name(), err)
	}
	b.Cleanup(func() { server.Close() })
	return client, server
}

// benchReply reads one request from rw and writes it back as the reply, and reports whether both succeeded. A failure
// is reported with b.Errorf unless the benchmark's context has ended (teardown closes the connections under it).
func benchReply(b *testing.B, rw io.ReadWriter, buf []byte) bool {
	if _, err := io.ReadFull(rw, buf); err != nil {
		if b.Context().Err() == nil {
			b.Errorf("%s: benchReply: read request: %s", b.Name(), err)
		}
		return false
	}
	if _, err := rw.Write(buf); err != nil {
		if b.Context().Err() == nil {
			b.Errorf("%s: benchReply: write reply: %s", b.Name(), err)
		}
		return false
	}
	return true
}

// benchRequest writes req to rw and reads the reply into reply.
func benchRequest(b *testing.B, rw io.ReadWriter, req, reply []byte) {
	if _, err := rw.Write(req); err != nil {
		b.Fatalf("%s: benchRequest: write request: %s", b.Name(), err)
	}
	if _, err := io.ReadFull(rw, reply); err != nil {
		b.Fatalf("%s: benchRequest: read reply: %s", b.Name(), err)
	}
}

// BenchmarkOpenStream measures one request/reply on a new stream per iteration over one already-established muxed
// Unix connection: open, 64-byte request, 64-byte reply, close on both sides.
func BenchmarkOpenStream(b *testing.B) {
	ctx := b.Context()
	client, server := benchSessions(b)
	p := context.Pool(ctx).Default()
	if !p.Submit(ctx, func() {
		for {
			st, err := server.AcceptStream()
			if err != nil {
				return
			}
			if !p.Submit(ctx, func() {
				defer st.Close()
				benchReply(b, st, make([]byte, benchMsgSize))
			}) {
				st.Close()
				return
			}
		}
	}) {
		b.Fatalf("BenchmarkOpenStream: the Default pool refused the accept loop")
	}

	req := make([]byte, benchMsgSize)
	reply := make([]byte, benchMsgSize)
	b.ReportAllocs()
	for b.Loop() {
		st, err := client.OpenStream(ctx)
		if err != nil {
			b.Fatalf("BenchmarkOpenStream: OpenStream: %s", err)
		}
		benchRequest(b, st, req, reply)
		if err := st.Close(); err != nil {
			b.Fatalf("BenchmarkOpenStream: Close: %s", err)
		}
	}
}

// BenchmarkDial is BenchmarkOpenStream without the muxer: a fresh Unix connection (Dial, Accept, close) per
// request/reply.
func BenchmarkDial(b *testing.B) {
	ctx := b.Context()
	ln, path := benchListener(b)
	p := context.Pool(ctx).Default()
	if !p.Submit(ctx, func() {
		for {
			c, err := ln.Accept()
			if err != nil {
				return
			}
			if !p.Submit(ctx, func() {
				defer c.Close()
				benchReply(b, c, make([]byte, benchMsgSize))
			}) {
				c.Close()
				return
			}
		}
	}) {
		b.Fatalf("BenchmarkDial: the Default pool refused the accept loop")
	}

	req := make([]byte, benchMsgSize)
	reply := make([]byte, benchMsgSize)
	b.ReportAllocs()
	for b.Loop() {
		c, err := net.Dial("unix", path)
		if err != nil {
			b.Fatalf("BenchmarkDial: Dial: %s", err)
		}
		benchRequest(b, c, req, reply)
		if err := c.Close(); err != nil {
			b.Fatalf("BenchmarkDial: Close: %s", err)
		}
	}
}

// benchEcho replies to every request on rw until a read or write fails, on the Default pool (it parks for the
// benchmark's life).
func benchEcho(b *testing.B, rw io.ReadWriter) {
	b.Helper()
	ctx := b.Context()
	if !context.Pool(ctx).Default().Submit(ctx, func() {
		buf := make([]byte, benchMsgSize)
		for benchReply(b, rw, buf) {
		}
	}) {
		b.Fatalf("%s: benchEcho: the Default pool refused the echo loop", b.Name())
	}
}

// BenchmarkStreamRoundTrip measures one 64-byte request and one 64-byte reply on one already-open muxed stream: the
// muxer's per-message overhead.
func BenchmarkStreamRoundTrip(b *testing.B) {
	benchStreamRoundTrip(b, false)
}

func BenchmarkStreamRoundTripDirectWrite(b *testing.B) {
	benchStreamRoundTrip(b, true)
}

func benchStreamRoundTrip(b *testing.B, direct bool) {
	b.Helper()
	ctx := b.Context()
	conf := DefaultConfig()
	conf.DirectWrite = direct
	client, server := benchSessionsWithConfig(b, conf)
	if direct && client.direct == nil {
		b.Skip("direct writes are unavailable on this socket")
	}
	cs, err := client.OpenStream(ctx)
	if err != nil {
		b.Fatalf("BenchmarkStreamRoundTrip: OpenStream: %s", err)
	}
	b.Cleanup(func() { cs.Close() })
	ss, err := server.AcceptStream()
	if err != nil {
		b.Fatalf("BenchmarkStreamRoundTrip: AcceptStream: %s", err)
	}
	b.Cleanup(func() { ss.Close() })
	benchEcho(b, ss)

	req := make([]byte, benchMsgSize)
	reply := make([]byte, benchMsgSize)
	b.ReportAllocs()
	for b.Loop() {
		benchRequest(b, cs, req, reply)
	}
}

// BenchmarkConnRoundTrip is BenchmarkStreamRoundTrip over one already-open plain Unix connection, no muxer.
func BenchmarkConnRoundTrip(b *testing.B) {
	cc, sc := benchConnPair(b)
	benchEcho(b, sc)

	req := make([]byte, benchMsgSize)
	reply := make([]byte, benchMsgSize)
	b.ReportAllocs()
	for b.Loop() {
		benchRequest(b, cc, req, reply)
	}
}

// BenchmarkReadDeadline measures a Read on an open stream whose read deadline has already passed: every Read returns
// ErrTimeout, the prebuilt sentinel, so the deadline path must allocate nothing for its error.
func BenchmarkReadDeadline(b *testing.B) {
	ctx := b.Context()
	client, server := benchSessions(b)
	cs, err := client.OpenStream(ctx)
	if err != nil {
		b.Fatalf("BenchmarkReadDeadline: OpenStream: %s", err)
	}
	b.Cleanup(func() { cs.Close() })
	ss, err := server.AcceptStream()
	if err != nil {
		b.Fatalf("BenchmarkReadDeadline: AcceptStream: %s", err)
	}
	b.Cleanup(func() { ss.Close() })
	if err := cs.SetReadDeadline(time.Now().Add(-time.Second)); err != nil {
		b.Fatalf("BenchmarkReadDeadline: SetReadDeadline: %s", err)
	}

	buf := make([]byte, benchMsgSize)
	b.ReportAllocs()
	for b.Loop() {
		if _, err := cs.Read(buf); !errors.Is(err, ErrTimeout) {
			b.Fatalf("BenchmarkReadDeadline: Read: got err == %v, want ErrTimeout", err)
		}
	}
}

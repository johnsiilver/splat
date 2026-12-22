//go:build darwin || linux

package yamux

import (
	"bytes"
	"io"
	"net"
	"os"
	"testing"
	"time"

	gsync "github.com/gostdlib/base/concurrency/sync"
	"golang.org/x/sys/unix"
)

func directSocketPair(t *testing.T) (net.Conn, net.Conn) {
	t.Helper()
	fds, err := unix.Socketpair(unix.AF_UNIX, unix.SOCK_STREAM, 0)
	if err != nil {
		t.Fatal(err)
	}
	files := [2]*os.File{os.NewFile(uintptr(fds[0]), "sender"), os.NewFile(uintptr(fds[1]), "peer")}
	defer files[0].Close()
	defer files[1].Close()
	var conns [2]net.Conn
	for i, f := range files {
		c, err := net.FileConn(f)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { c.Close() })
		conns[i] = c
	}
	return conns[0], conns[1]
}

func TestDirectWrite(t *testing.T) {
	tests := []struct {
		name        string
		firstWrite  int // negative writes the whole frame
		queueFirst  bool
		wantAttempt bool
		goAway      bool
	}{
		{name: "writes immediately", firstWrite: -1, wantAttempt: true},
		{name: "queues when socket would block", firstWrite: 0, wantAttempt: true},
		{name: "finishes a partial frame before ping or data", firstWrite: 5, wantAttempt: true},
		{name: "finishes a partial frame before final GoAway", firstWrite: 5, wantAttempt: true, goAway: true},
		{name: "does not pass the queue", queueFirst: true},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			conn, peer := directSocketPair(t)
			if err := peer.SetReadDeadline(time.Now().Add(5 * time.Second)); err != nil {
				t.Fatal(err)
			}
			d := directWriterFor(conn)
			if d == nil {
				t.Fatal("no direct writer for the Unix stream socket")
			}
			rawWrite := d.write
			attempted := false
			d.write = func(p []byte) (int, error) {
				attempted = true
				switch tt.firstWrite {
				case -1:
					return rawWrite(p)
				case 0:
					return 0, nil
				default:
					return rawWrite(p[:tt.firstWrite])
				}
			}
			s := &Session{
				config:     DefaultConfig(),
				ctx:        t.Context(),
				conn:       conn,
				queue:      newSendQueue(),
				direct:     d,
				writev:     vectorWriterFor(conn),
				sendOwner:  gsync.NextOwner(),
				pongCh:     make(chan uint32, 1),
				sendDoneCh: make(chan struct{}),
				shutdownCh: make(chan struct{}),
			}

			var want []byte
			send := func(body string) {
				t.Helper()
				hdr := encode(typeData, 0, 1, uint32(len(body)))
				if err := s.sendFrame(nil, hdr, []byte(body), true, true, nil, true); err != nil {
					t.Fatal(err)
				}
				want = append(want, hdr[:]...)
				want = append(want, body...)
			}
			if tt.queueFirst {
				d.mu.Lock()
				send("already queued")
				d.mu.Unlock()
			}
			send("first")
			if attempted != tt.wantAttempt {
				t.Fatalf("direct write attempted: got %v, want %v", attempted, tt.wantAttempt)
			}
			if tt.firstWrite == -1 {
				checkDirectBytes(t, peer, want)
				return
			}
			if tt.goAway {
				if err := peer.(*net.UnixConn).CloseWrite(); err != nil {
					t.Fatal(err)
				}
				s.recvDoneCh = make(chan struct{})
				close(s.recvDoneCh)
				close(s.shutdownCh)
				if err := s.sendLoop(); err != nil {
					t.Fatal(err)
				}
				s.finalGoAway(goAwayProtoErr)
				hdr := encode(typeGoAway, 0, 0, goAwayProtoErr)
				checkDirectBytes(t, peer, append(want, hdr[:]...))
				return
			}
			if tt.firstWrite > 0 {
				s.pongCh <- 7
				pong := encode(typePing, flagACK, 0, 7)
				want = append(want, pong[:]...)
			}
			send("second")

			done := make(chan error, 1)
			go func() { done <- s.sendLoop() }()
			t.Cleanup(func() {
				close(s.shutdownCh)
				if err := <-done; err != nil {
					t.Errorf("send loop: %v", err)
				}
				s.queue.drainAll(s.ctx)
			})
			checkDirectBytes(t, peer, want)
		})
	}
}

func checkDirectBytes(t *testing.T, peer io.Reader, want []byte) {
	t.Helper()
	got := make([]byte, len(want))
	if _, err := io.ReadFull(peer, got); err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(got, want) {
		t.Fatalf("bytes on socket: got %x, want %x", got, want)
	}
}

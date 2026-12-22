package yamux

import (
	"io"
	"net"
	"sync/atomic"
	"testing"
	"time"
)

// TestSendWindowUpdate pins that every byte of receive window the reader grants reaches the writer. When the RTT
// auto-tune grows the window, sendWindowUpdate grants twice (up to the old window, then up to the doubled one); a
// header that carried only the second grant left the writer's send window short of the reader's cap for good, and a
// writer waiting for a whole DATA frame's worth of window (plan R2-07) then waited for an update the reader never sent.
func TestSendWindowUpdate(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name string
		// maxWindow is the session's MaxStreamWindowSize: at the initial window the auto-tune cannot grow it, above it
		// the long RTT stored below puts every update inside the auto-tune epoch, so the window doubles.
		maxWindow uint32
	}{
		{name: "Success: a window that cannot grow is granted whole", maxWindow: initialStreamWindow},
		{name: "Success: an auto-tuned window grant reaches the writer whole", maxWindow: maxStreamWindow},
	}

	for _, test := range tests {
		clientConn, serverConn := net.Pipe()
		cfg := DefaultConfig()
		cfg.EnableKeepAlive = false
		cfg.MaxStreamWindowSize = test.maxWindow
		server, err := Server(t.Context(), serverConn, cfg, nil)
		if err != nil {
			t.Fatalf("TestSendWindowUpdate(%s): Server(t.Context(), ) got err == %s, want err == nil", test.name, err)
		}
		client, err := Client(t.Context(), clientConn, cfg, nil)
		if err != nil {
			t.Fatalf("TestSendWindowUpdate(%s): Client(t.Context(), ) got err == %s, want err == nil", test.name, err)
		}
		atomic.StoreInt64(&server.rtt, int64(time.Hour))

		cs, err := client.OpenStream(t.Context())
		if err != nil {
			t.Fatalf("TestSendWindowUpdate(%s): OpenStream() got err == %s, want err == nil", test.name, err)
		}
		const n = 200 << 10
		if _, err := cs.Write(make([]byte, n)); err != nil {
			t.Fatalf("TestSendWindowUpdate(%s): Write() got err == %s, want err == nil", test.name, err)
		}
		ss, err := server.AcceptStream()
		if err != nil {
			t.Fatalf("TestSendWindowUpdate(%s): AcceptStream() got err == %s, want err == nil", test.name, err)
		}
		if _, err := io.ReadFull(ss, make([]byte, n)); err != nil {
			t.Fatalf("TestSendWindowUpdate(%s): ReadFull() got err == %s, want err == nil", test.name, err)
		}

		// The update is in flight on the pipe; wait for the writer's window to settle on the reader's view.
		var got, want uint32
		for end := time.Now().Add(5 * time.Second); time.Now().Before(end); time.Sleep(time.Millisecond) {
			ss.recvBuf.bm.Lock()
			want = ss.recvBuf.cap + ss.recvBuf.len
			ss.recvBuf.bm.Unlock()
			got = atomic.LoadUint32(&cs.sendWindow)
			if got == want {
				break
			}
		}
		if got != want {
			t.Errorf("TestSendWindowUpdate(%s): writer send window = %d, want %d (the reader's cap + len)", test.name, got, want)
		}
		client.Close()
		server.Close()
	}
}

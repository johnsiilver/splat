package yamux_test

import (
	"io"
	"net"
	"testing"
	"time"

	"github.com/gostdlib/base/context"

	"github.com/johnsiilver/splat"
	"github.com/johnsiilver/splat/streamtest"
	"github.com/johnsiilver/splat/transport"
)

// eofPair returns a client stream whose peer, a yamux server over a net.Pipe, reads the stream until it ends and sends
// what ended the read on the returned channel (nil for io.EOF, which is what a FIN reads as).
func eofPair(t *testing.T) (*yamux.Stream, chan error) {
	t.Helper()

	conf := yamux.DefaultConfig()
	conf.EnableKeepAlive = false

	c1, c2 := net.Pipe()
	client, err := yamux.Client(t.Context(), c1, conf, nil)
	if err != nil {
		t.Fatalf("%s: eofPair: Client: %s", t.Name(), err)
	}
	server, err := yamux.Server(t.Context(), c2, conf, nil)
	if err != nil {
		t.Fatalf("%s: eofPair: Server: %s", t.Name(), err)
	}
	t.Cleanup(func() {
		client.Close()
		server.Close()
		c1.Close()
		c2.Close()
	})

	ended := make(chan error, 1)
	if !context.Pool(t.Context()).Default().Submit(t.Context(), func() {
		peer, err := server.AcceptStream()
		if err != nil {
			ended <- err
			return
		}
		_, err = io.Copy(io.Discard, peer)
		ended <- err
	}) {
		t.Fatalf("%s: eofPair: Submit refused the work", t.Name())
	}
	s, err := client.OpenStream(t.Context())
	if err != nil {
		t.Fatalf("%s: eofPair: OpenStream: %s", t.Name(), err)
	}
	return s, ended
}

func TestStreamClose(t *testing.T) {
	// Not parallel: every row asserts that a close returns within a wall-time bound.

	const (
		within = 300 * time.Millisecond
		bound  = transport.CloseTimeout + time.Second
	)

	tests := []struct {
		name string
		// stalled closes a stream whose session send queue is full behind a parked write; otherwise the peer reads.
		stalled bool
		// closeWithin closes with CloseWithin(now+within) instead of Close.
		closeWithin bool
		// pastWriteDeadline sets the user's write deadline to a time already past before the close.
		pastWriteDeadline bool
		wantErr           bool
	}{
		{
			name:        "Error: CloseWithin on a stalled session returns at its deadline",
			stalled:     true,
			closeWithin: true,
			wantErr:     true,
		},
		{
			name:        "Success: CloseWithin on a reading session sends FIN and the peer reads io.EOF",
			closeWithin: true,
		},
		{
			name:              "Success: an expired user write deadline still sends FIN on a plain Close",
			pastWriteDeadline: true,
		},
		{
			name:              "Success: an expired user write deadline still sends FIN on CloseWithin",
			closeWithin:       true,
			pastWriteDeadline: true,
		},
	}

	for _, test := range tests {
		var (
			s     *yamux.Stream
			ended chan error
		)
		switch {
		case test.stalled:
			st, cleanup, err := streamtest.Stalled(t.Context())
			if err != nil {
				t.Fatalf("TestStreamClose(%s): Stalled: %s", test.name, err)
			}
			t.Cleanup(cleanup)
			s = st
			// Fill the session's send queue: the FIN then has to wait for a slot that never frees.
			if !context.Pool(t.Context()).Default().Submit(t.Context(), func() { s.Write(make([]byte, streamtest.FullQueueWrite)) }) {
				t.Fatalf("TestStreamClose: Submit refused the work")
			}
			time.Sleep(50 * time.Millisecond)
		default:
			s, ended = eofPair(t)
		}
		if test.pastWriteDeadline {
			s.SetWriteDeadline(time.Now().Add(-time.Second))
		}

		res := make(chan error, 1)
		start := time.Now()
		if !context.Pool(t.Context()).Default().Submit(t.Context(), func() {
			switch {
			case test.closeWithin:
				res <- s.CloseWithin(time.Now().Add(within))
			default:
				res <- s.Close()
			}
		}) {
			t.Fatalf("TestStreamClose: Submit refused the work")
		}

		var err error
		select {
		case err = <-res:
		case <-time.After(bound):
			t.Errorf("TestStreamClose(%s): the close did not return within %v", test.name, bound)
			continue
		}
		if test.stalled && time.Since(start) < within/2 {
			t.Errorf("TestStreamClose(%s): the close returned after %v, before its deadline %v", test.name, time.Since(start), within)
		}

		switch {
		case err == nil && test.wantErr:
			t.Errorf("TestStreamClose(%s): got err == nil, want err != nil", test.name)
			continue
		case err != nil && !test.wantErr:
			t.Errorf("TestStreamClose(%s): got err == %s, want err == nil", test.name, err)
			continue
		case err != nil:
			continue
		}

		select {
		case readErr := <-ended:
			if readErr != nil {
				t.Errorf("TestStreamClose(%s): the peer's read ended with %v, want io.EOF (a FIN)", test.name, readErr)
			}
		case <-time.After(bound):
			t.Errorf("TestStreamClose(%s): the peer read no FIN within %v", test.name, bound)
		}
	}
}

// Package streamtest builds yamux streams for the white-box transport tests: a stream whose session can no longer send
// (to test what wakes a parked write) and a stream whose peer reads everything. It is internal to the transports and
// holds no production code.
package streamtest

import (
	"io"
	"net"

	"github.com/gostdlib/base/concurrency/worker"
	"github.com/gostdlib/base/context"

	"github.com/johnsiilver/splat"
)

// FullQueueWrite is a write length that fills a Stalled stream's session send queue and parks the write in the
// session's sendMsg: it is more than the queue's data lane holds (64 frames of 1036 wire bytes, MaxMessageSize plus a
// header: the lane fills by its 64-item cap at about 65 KiB, far below its 512 KiB byte budget) and less than the
// 256 KiB send window, so the write never parks on the window, which Close also wakes.
const FullQueueWrite = 128 * 1024

// config is the yamux config of both ends. Keepalive is off, so no ping competes with the test's frames.
//
// A write parks at one of two sites, and both are real in production: on the stream's send window first, when one busy
// stream outruns its peer; on the session's send queue first, when many streams share a stalled session. Close
// wakes a write parked on the window; only the write deadline wakes one parked on the send queue. MaxMessageSize is the
// smallest yamux allows, so FullQueueWrite fills the send queue's data lane by its 64-item cap (about 65 KiB of 1036-byte
// frames, well under the lane's byte budget) before the 256 KiB window empties: the send-queue state is deterministic.
// With the default 64 KiB frames the window empties after 4 frames, the write parks there, and a Close-only timer
// callback (mutant MB3) would survive BT5.
func config() *yamux.Config {
	c := yamux.DefaultConfig()
	c.EnableKeepAlive = false
	c.MaxMessageSize = 1024
	return c
}

// Stalled returns a client stream over a net.Pipe whose other end nothing reads. The session's send loop parks on its
// first pipe write, so frames queue in the session's send queue until it is full. Call cleanup when done: it closes
// the session and both pipe ends, which wakes every parked call.
func Stalled(ctx context.Context) (s *yamux.Stream, cleanup func(), err error) {
	c1, c2 := net.Pipe()
	sess, err := yamux.Client(ctx, c1, config(), nil)
	if err != nil {
		c1.Close()
		c2.Close()
		return nil, nil, err
	}
	cleanup = func() {
		sess.Close()
		c1.Close()
		c2.Close()
	}
	// OpenStream returns once its SYN frame is queued; it does not wait for an ACK.
	s, err = sess.OpenStream(ctx)
	if err != nil {
		cleanup()
		return nil, nil, err
	}
	return s, cleanup, nil
}

// Reading returns a client stream over a net.Pipe whose peer is a yamux server that accepts the stream and copies it
// to io.Discard on the default worker pool. Call cleanup when done.
func Reading(ctx context.Context) (s *yamux.Stream, cleanup func(), err error) {
	c1, c2 := net.Pipe()
	client, err := yamux.Client(ctx, c1, config(), nil)
	if err != nil {
		c1.Close()
		c2.Close()
		return nil, nil, err
	}
	server, err := yamux.Server(ctx, c2, config(), nil)
	if err != nil {
		client.Close()
		c1.Close()
		c2.Close()
		return nil, nil, err
	}
	cleanup = func() {
		client.Close()
		server.Close()
		c1.Close()
		c2.Close()
	}
	// The peer parks (AcceptStream, then io.Copy until the stream ends), so it runs on the default worker pool, which
	// has no limit, not on a pool set on ctx, which may be Limited. Not a named Sub: that would make a set of metric
	// instruments per call of a test helper.
	worker.Default().Submit(ctx, func() {
		peer, err := server.AcceptStream()
		if err != nil {
			return
		}
		io.Copy(io.Discard, peer)
	})
	s, err = client.OpenStream(ctx)
	if err != nil {
		cleanup()
		return nil, nil, err
	}
	return s, cleanup, nil
}

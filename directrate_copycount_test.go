//go:build copycount

package yamux

import (
	"encoding/binary"
	"io"
	"net"
	"testing"

	gsync "github.com/gostdlib/base/concurrency/sync"
	"github.com/gostdlib/base/context"
	"github.com/gostdlib/base/values/sizes"

	"github.com/johnsiilver/splat/buffers"
	"github.com/johnsiilver/splat/copycount"
)

// TestDirectHitRate measures, with a timing-controlled pipe, the share of payload bytes that land straight in a parked
// reader's buffer (plan Z0 baseline, Z4a direct delivery, D4-a). The reader reads the way the RPC layer does: an 8-byte
// head, then the frame with ReadDirect into one owned buffer handed round from call to call, each call bounded by the
// bytes the frame has left. The writer sends the head as a DATA frame of its own, as the Z3
// chunker does (plan R1-09), and the body only once the reader is parked for it, so arrival never races the reader. It
// records the rate; it asserts nothing about it. It runs sequentially: the copycount counters are process-wide.
func TestDirectHitRate(t *testing.T) {
	// Not parallel: the copycount counters are process-wide, and another test's DATA frames would count here.
	ctx := t.Context()
	for _, p := range []int{64 * sizes.KiB, sizes.MiB} {
		c1, c2 := net.Pipe()
		config := DefaultConfig()
		config.EnableKeepAlive = false
		client, err := Client(t.Context(), c1, config, nil)
		if err != nil {
			t.Fatalf("TestDirectHitRate: Client: %s", err)
		}
		server, err := Server(t.Context(), c2, config, nil)
		if err != nil {
			t.Fatalf("TestDirectHitRate: Server: %s", err)
		}
		out, err := client.OpenStream(ctx)
		if err != nil {
			t.Fatalf("TestDirectHitRate: OpenStream: %s", err)
		}
		in, err := server.AcceptStream()
		if err != nil {
			t.Fatalf("TestDirectHitRate: AcceptStream: %s", err)
		}

		const frames = 20
		frame := make([]byte, 8+p)
		binary.LittleEndian.PutUint64(frame, uint64(p))
		g := context.Pool(ctx).Group()
		g.Go(ctx, func(ctx context.Context) error {
			head := make([]byte, 8)
			body := buffers.Get(ctx, gsync.NextOwner(), p)
			defer func() { body.Release(ctx) }()
			for i := 0; i < frames; i++ {
				if _, err := io.ReadFull(in, head); err != nil {
					return err
				}
				// The stream keeps no message boundaries: the send window can split the body's end into several frames
				// of at most coalesceMax bytes, which share a receive segment with the next head, and a ReadDirect
				// returns a whole segment. So each ReadDirect is bounded by the bytes left in this frame: body's length
				// is cut to them (its array keeps capacity p). ReadDirect fills from offset 0 each call; this reader
				// discards the bytes.
				for got := 0; got < p; {
					body.XXXSetBytes(body.Bytes()[:p-got])
					n, out, err := in.ReadDirect(body)
					// out is the zero Buffer only after an abandonment, which this reader (no deadline) never does.
					body = out
					if err != nil {
						return err
					}
					got += n
				}
			}
			return nil
		})

		before := copycount.Snapshot()
		for i := 0; i < frames; i++ {
			if _, err := out.Write(frame[:8]); err != nil {
				t.Fatalf("TestDirectHitRate: Write: %s", err)
			}
			waitFor(t, "the reader to park", func() bool { return slotParked(in) })
			if _, err := out.Write(frame[8:]); err != nil {
				t.Fatalf("TestDirectHitRate: Write: %s", err)
			}
		}
		if err := g.Wait(ctx); err != nil {
			t.Fatalf("TestDirectHitRate: reader: %s", err)
		}
		d := copycount.Snapshot().Sub(before)
		rate := 0.0
		if d.DataBytes > 0 {
			rate = float64(d.DirectBytes) / float64(d.DataBytes)
		}
		t.Logf("TestDirectHitRate: payload %d: %.3f of %d DATA bytes would land direct", p, rate, d.DataBytes)
		client.Close()
		server.Close()
	}
}

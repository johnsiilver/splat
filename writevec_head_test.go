package yamux

import (
	"bytes"
	"io"
	"testing"

	"github.com/gostdlib/base/values/sizes"

	"github.com/johnsiilver/splat/transport"
)

// TestWriteVecLargeHead pins that no DATA frame WriteVec queues is longer than MaxMessageSize - headerSize, also when
// the head alone is longer: the RPC runtime sends control messages (an Open with large metadata) as a head-only Vec.
func TestWriteVecLargeHead(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name    string
		headLen int
		bodyLen int
	}{
		{name: "Success: a small head-only frame is one DATA frame", headLen: 300, bodyLen: 0},
		{name: "Success: a head-only frame larger than one DATA frame is cut", headLen: 100 * sizes.KiB, bodyLen: 0},
		{name: "Success: a large head with a small body is cut", headLen: 100 * sizes.KiB, bodyLen: 1 * sizes.KiB},
		{name: "Success: a large head with a large body is cut", headLen: 70 * sizes.KiB, bodyLen: 64 * sizes.KiB},
	}

	for _, test := range tests {
		p := newPair(t, true, false)
		ctx := t.Context()
		v, body := ownedVec(ctx, test.headLen, test.bodyLen, 3)
		var c counter
		v = transport.XXXWithReleaseHook(v, c.hook(p.conn))
		want := wantFrameBytes(test.headLen, body)

		errCh := background(ctx, func() error { return p.stream.WriteVec(v) })
		got := make([]byte, len(want))
		readErr := background(ctx, func() error {
			_, err := io.ReadFull(p.peer, got)
			return err
		})
		if err, ok := waitErr(readErr); !ok || err != nil {
			t.Errorf("TestWriteVecLargeHead(%s): peer read got err == %v (done %v), want err == nil", test.name, err, ok)
			continue
		}
		if err, ok := waitErr(errCh); !ok || err != nil {
			t.Errorf("TestWriteVecLargeHead(%s): WriteVec got err == %v (done %v), want err == nil", test.name, err, ok)
			continue
		}
		if !bytes.Equal(got, want) {
			t.Errorf("TestWriteVecLargeHead(%s): peer read bytes differ from the frame", test.name)
		}
		lens, _ := dataLengths(p.conn.logged(), p.stream.id)
		for _, l := range lens {
			if l > int(p.client.config.MaxMessageSize-headerSize) {
				t.Errorf("TestWriteVecLargeHead(%s): DATA frame of %d bytes, want <= %d (lengths %v)", test.name, l, p.client.config.MaxMessageSize-headerSize, lens)
				break
			}
		}
		waitFor(t, "the release", func() bool { return c.n.Load() == 1 })
	}
}

package yamux

import (
	"fmt"
	"io"
	"testing"

	"github.com/gostdlib/base/values/sizes"

	"github.com/johnsiilver/splat/buffers"
	"github.com/johnsiilver/splat/copycount"
	"github.com/johnsiilver/splat/transport"
)

// BenchmarkPayloadPaths varies the send and receive APIs independently on an already-open Unix stream. An operation
// ends when the peer has consumed one whole payload, so queueing alone does not count as throughput. Use -cpuprofile
// on one row at a time for CPU attribution and -tags=copycount separately to see bytes copied by splat. The owned
// rows report how often ReadOwned succeeds instead of falling back to Read when the send window splits a payload.
func BenchmarkPayloadPaths(b *testing.B) {
	for _, size := range []int{8 * sizes.KiB, 128 * sizes.KiB} {
		for _, send := range []string{"write", "writevec"} {
			for _, recv := range []string{"read", "owned"} {
				b.Run(fmt.Sprintf("size=%d/send=%s/recv=%s", size, send, recv), func(b *testing.B) {
					benchPayload(b, size, send == "writevec", recv == "owned")
				})
			}
		}
	}
}

func benchPayload(b *testing.B, size int, vectored, owned bool) {
	b.Helper()
	conf := DefaultConfig()
	conf.MaxMessageSize = 256 * sizes.KiB
	conf.MaxReceiveFrameSize = conf.MaxMessageSize
	conf.InitialStreamWindowSize = 16 * sizes.MiB
	conf.MaxStreamWindowSize = conf.InitialStreamWindowSize
	client, server := benchSessionsWithConfig(b, conf)
	writer, err := client.OpenStream(b.Context())
	if err != nil {
		b.Fatal(err)
	}
	reader, err := server.AcceptStream()
	if err != nil {
		b.Fatal(err)
	}

	body := make([]byte, size)
	send := func() error {
		_, err := writer.Write(body)
		return err
	}
	if vectored {
		// The body is immutable and shared across writes; no per-message allocation or copy at the benchmark boundary.
		send = func() error {
			return writer.WriteVec(transport.NewBorrowedVec(buffers.Buffer{}, body, func() {}, 0))
		}
	}
	dst := make([]byte, size)
	read := func() error {
		_, err := io.ReadFull(reader, dst)
		return err
	}
	recv := read
	ownedReads := 0
	if owned {
		recv = func() error {
			buf, err := reader.ReadOwned(size)
			if err != nil {
				return err
			}
			if buf.IsZero() {
				return read()
			}
			buf.Release(quietCtx)
			ownedReads++
			return nil
		}
	}

	b.SetBytes(int64(size))
	b.ReportAllocs()
	if copycount.Enabled {
		copycount.Start(1)
		defer copycount.Start(0)
	}
	before := copycount.Snapshot()
	for b.Loop() {
		if err := send(); err != nil {
			b.Fatal(err)
		}
		if err := recv(); err != nil {
			b.Fatal(err)
		}
	}
	if owned {
		b.ReportMetric(100*float64(ownedReads)/float64(b.N), "owned-%")
	}
	if copycount.Enabled {
		d := copycount.Snapshot().Sub(before)
		b.ReportMetric(float64(d.Bytes[copycount.YamuxSend])/float64(b.N), "send-copy-B/op")
		b.ReportMetric(float64(d.Bytes[copycount.SegmentRead])/float64(b.N), "recv-copy-B/op")
	}
}

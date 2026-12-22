package yamux

import (
	"bytes"
	"net"
	"testing"

	gsync "github.com/gostdlib/base/concurrency/sync"
	"github.com/gostdlib/base/context"
	"github.com/gostdlib/base/values/sizes"
	"github.com/kylelemons/godebug/pretty"

	"github.com/johnsiilver/splat/buffers"
)

// writeLog is a net.Conn that keeps each Write's bytes. Only Write is used.
type writeLog struct {
	net.Conn
	writes [][]byte
}

func (w *writeLog) Write(p []byte) (int, error) {
	w.writes = append(w.writes, bytes.Clone(p))
	return len(p), nil
}

// stagedPart describes one item of a TestWriteStaged row: a copied frame of frame bytes when frame > 0, else a WriteVec
// DATA frame of a head, a body and a pad of the given lengths.
type stagedPart struct {
	frame, head, body, pad int
}

// TestWriteStaged pins the staging path's write pattern: what writeStaged copies into its stage and what it writes on
// its own, and that the stage never outgrows stageCap.
func TestWriteStaged(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name  string
		items []stagedPart
		// wantWrites is the length of each Write, in order.
		wantWrites []int
	}{
		{
			name:       "Success: several small WriteVec frames are staged with their headers and written in one Write",
			items:      []stagedPart{{head: 16, body: 64}, {head: 16, body: 256}, {head: 16, body: 1024}},
			wantWrites: []int{3*headerSize + 3*16 + 64 + 256 + 1024},
		},
		{
			// stageBody is stageCap, so the staged body fills the stage: it is written on either side of it.
			name:       "Success: a body of exactly stageBody bytes is staged, and the stage is written around it as it fills",
			items:      []stagedPart{{head: 16, body: stageBody}, {head: 16, body: 64}},
			wantWrites: []int{headerSize + 16, stageBody, headerSize + 16 + 64},
		},
		{
			name:       "Success: a body just over stageBody is written on its own between the staged bytes around it",
			items:      []stagedPart{{head: 16, body: 64}, {head: 16, body: stageBody + 1}, {head: 16, body: 64}},
			wantWrites: []int{2*headerSize + 2*16 + 64, stageBody + 1, headerSize + 16 + 64},
		},
		{
			name:       "Success: the pad of a staged body is staged behind it",
			items:      []stagedPart{{head: 16, body: 61, pad: 3}, {head: 16, body: 64}},
			wantWrites: []int{2*headerSize + 2*16 + 61 + 3 + 64},
		},
		{
			name:       "Success: the pad of a body written on its own is staged and goes out with the next frame's header",
			items:      []stagedPart{{head: 16, body: stageBody + 5, pad: 3}, {head: 16, body: 64}},
			wantWrites: []int{headerSize + 16, stageBody + 5, 3 + headerSize + 16 + 64},
		},
		{
			name:       "Success: a pad left staged when the batch ends is written last",
			items:      []stagedPart{{head: 16, body: stageBody + 5, pad: 3}},
			wantWrites: []int{headerSize + 16, stageBody + 5, 3},
		},
		{
			name:  "Success: the stage is written before a part would take it past stageCap",
			items: []stagedPart{{body: 4 * sizes.KiB}, {body: 4 * sizes.KiB}, {body: 4 * sizes.KiB}, {body: 4 * sizes.KiB}, {body: 64}},
			// Three frames of headerSize + 4 KiB nearly fill the 16 KiB stage; the fourth frame's body would pass
			// stageCap, so the stage holding its header is written first.
			wantWrites: []int{4*headerSize + 3*4*sizes.KiB, 4*sizes.KiB + headerSize + 64},
		},
		{
			name:       "Success: copied frames of at most stageBody bytes are staged with the WriteVec frames around them",
			items:      []stagedPart{{frame: headerSize}, {head: 16, body: 64}, {frame: headerSize + 1024}},
			wantWrites: []int{headerSize + headerSize + 16 + 64 + headerSize + 1024},
		},
		{
			name:       "Success: a copied frame just over stageBody is written on its own",
			items:      []stagedPart{{frame: headerSize}, {frame: stageBody + 1}, {frame: headerSize}},
			wantWrites: []int{headerSize, stageBody + 1, headerSize},
		},
	}

	ctx := t.Context()
	for _, test := range tests {
		conn := &writeLog{}
		s := &Session{conn: conn, stage: make([]byte, 0, stageCap)}
		items, want := stagedItems(ctx, test.items)

		if err := s.writeStaged(items); err != nil {
			t.Errorf("TestWriteStaged(%s): got err == %s, want err == nil", test.name, err)
			continue
		}
		for _, it := range items {
			if !it.frame.IsZero() {
				it.frame.Release(ctx)
			}
		}
		var lens []int
		var got []byte
		for _, w := range conn.writes {
			lens = append(lens, len(w))
			got = append(got, w...)
		}
		if diff := pretty.Compare(test.wantWrites, lens); diff != "" {
			t.Errorf("TestWriteStaged(%s): Write lengths: -want +got:\n%s", test.name, diff)
		}
		if !bytes.Equal(got, want) {
			t.Errorf("TestWriteStaged(%s): the bytes written are not the items' bytes in order", test.name)
		}
		if cap(s.stage) != stageCap {
			t.Errorf("TestWriteStaged(%s): stage capacity %d after the batch, want %d", test.name, cap(s.stage), stageCap)
		}
	}
}

// stagedItems builds the send items parts describes, each part filled with its own pattern, and returns them with the
// bytes they put on the wire, in order.
func stagedItems(ctx context.Context, parts []stagedPart) ([]sendItem, []byte) {
	var items []sendItem
	var wire []byte
	for i, p := range parts {
		seed := byte(i * 16)
		if p.frame > 0 {
			buf := buffers.Get(ctx, gsync.NextOwner(), p.frame)
			copy(buf.Bytes(), pattern(p.frame, seed))
			items = append(items, sendItem{frame: buf, wire: p.frame})
			wire = append(wire, buf.Bytes()...)
			continue
		}
		it := sendItem{head: pattern(p.head, seed+1), body: pattern(p.body, seed+2), pad: make([]byte, p.pad)}
		it.hdr = encode(typeData, 0, 1, uint32(p.head+p.body+p.pad))
		items = append(items, it)
		wire = append(wire, it.hdr[:]...)
		wire = append(wire, it.head...)
		wire = append(wire, it.body...)
		wire = append(wire, it.pad...)
	}
	return items, wire
}

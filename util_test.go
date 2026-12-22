package yamux

import (
	"bytes"
	"io"
	"testing"
	"time"

	"github.com/gostdlib/base/values/sizes"
	"github.com/kylelemons/godebug/pretty"
)

// segState is what a segmentedBuffer holds: the length of each unread segment, and its len and cap counters.
type segState struct {
	Segs []int
	Len  uint32
	Cap  uint32
}

// stateOf returns s's segState.
func stateOf(s *segmentedBuffer) segState {
	s.bm.Lock()
	defer s.bm.Unlock()
	st := segState{Len: s.len, Cap: s.cap}
	for i := s.bPos; i < len(s.b); i++ {
		st.Segs = append(st.Segs, len(s.b[i].Bytes())-segOffset(s, i))
	}
	return st
}

// segOffset is the bytes of segment i already read: readPos for the segment being read, else 0.
func segOffset(s *segmentedBuffer, i int) int {
	if i == s.bPos {
		return s.readPos
	}
	return 0
}

// segHeld returns the number of unread segments of s and the capacity their arrays hold.
func segHeld(s *segmentedBuffer) (segs, held int) {
	s.bm.Lock()
	defer s.bm.Unlock()
	for i := s.bPos; i < len(s.b); i++ {
		segs++
		held += cap(s.b[i].Bytes())
	}
	return segs, held
}

func TestAppend(t *testing.T) {
	t.Parallel()

	const window = initialStreamWindow
	frame := func(n int) []byte { return pattern(n, byte(n)) }

	tests := []struct {
		name string
		// prior are frames appended before the one under test.
		prior [][]byte
		// drain reads every prior byte before the frame under test arrives.
		drain bool
		// frame is the frame under test; input, when set, is what the connection holds of it (a short read).
		frame []byte
		input []byte
		// window is the receive window; 0 means initialStreamWindow.
		window  uint32
		wantErr bool
		want    segState
	}{
		{
			name:  "Success: a small frame is appended into the tail segment that has room",
			prior: [][]byte{frame(100)},
			frame: frame(200),
			want:  segState{Segs: []int{300}, Len: 300, Cap: window - 300},
		},
		{
			name:  "Success: a small frame starts a new segment when the tail segment has no room",
			prior: [][]byte{frame(sizes.KiB), frame(sizes.KiB), frame(sizes.KiB), frame(sizes.KiB)},
			frame: frame(1),
			want:  segState{Segs: []int{coalesceSeg, 1}, Len: coalesceSeg + 1, Cap: window - coalesceSeg - 1},
		},
		{
			name:  "Success: a small frame after the tail segment was fully read starts a new segment",
			prior: [][]byte{frame(100)},
			drain: true,
			frame: frame(50),
			want:  segState{Segs: []int{50}, Len: 50, Cap: window - 150},
		},
		{
			name:  "Success: a frame larger than coalesceMax gets a segment of its own of exactly its length",
			prior: [][]byte{frame(100)},
			frame: frame(2000),
			want:  segState{Segs: []int{100, 2000}, Len: 2100, Cap: window - 2100},
		},
		{
			name:  "Success: a small frame after a large frame's segment starts a new segment",
			prior: [][]byte{frame(2000)},
			frame: frame(10),
			want:  segState{Segs: []int{2000, 10}, Len: 2010, Cap: window - 2010},
		},
		{
			name:    "Error: a frame larger than the receive window is refused and nothing is buffered",
			frame:   frame(2000),
			window:  1000,
			wantErr: true,
			want:    segState{Len: 0, Cap: 1000},
		},
		{
			name:    "Error: a short read of a small frame keeps and accounts the bytes it got",
			frame:   frame(200),
			input:   frame(200)[:120],
			wantErr: true,
			want:    segState{Segs: []int{120}, Len: 120, Cap: window - 120},
		},
		{
			name:    "Error: a short read of a large frame keeps and accounts the bytes it got",
			frame:   frame(2000),
			input:   frame(2000)[:1500],
			wantErr: true,
			want:    segState{Segs: []int{1500}, Len: 1500, Cap: window - 1500},
		},
	}

	for _, test := range tests {
		w := test.window
		if w == 0 {
			w = window
		}
		s := newSegmentedBuffer(w)
		var scratch [coalesceMax]byte
		var wantBytes []byte
		for _, p := range test.prior {
			if err := s.Append(t.Context(), bytes.NewReader(p), uint32(len(p)), scratch[:]); err != nil {
				t.Fatalf("TestAppend(%s): prior Append: got err == %s, want err == nil", test.name, err)
			}
			wantBytes = append(wantBytes, p...)
		}
		if test.drain {
			got := make([]byte, len(wantBytes))
			for off := 0; off < len(got); {
				n, err := s.Read(t.Context(), got[off:])
				if err != nil {
					t.Fatalf("TestAppend(%s): drain Read: got err == %s, want err == nil", test.name, err)
				}
				off += n
			}
			wantBytes = nil
		}
		input := test.input
		if input == nil {
			input = test.frame
		}

		err := s.Append(t.Context(), bytes.NewReader(input), uint32(len(test.frame)), scratch[:])
		switch {
		case err == nil && test.wantErr:
			t.Errorf("TestAppend(%s): got err == nil, want err != nil", test.name)
		case err != nil && !test.wantErr:
			t.Errorf("TestAppend(%s): got err == %s, want err == nil", test.name, err)
			continue
		}
		if diff := pretty.Compare(test.want, stateOf(&s)); diff != "" {
			t.Errorf("TestAppend(%s): buffer state: -want +got:\n%s", test.name, diff)
			continue
		}

		// The buffer holds the unread prior bytes, then as much of the frame as was read (all, part, or none if refused).
		wantBytes = append(wantBytes, input[:int(test.want.Len)-len(wantBytes)]...)
		got := make([]byte, 0, len(wantBytes))
		p := make([]byte, 512)
		for {
			n, err := s.Read(t.Context(), p)
			if err == io.EOF {
				break
			}
			got = append(got, p[:n]...)
		}
		if !bytes.Equal(got, wantBytes) {
			t.Errorf("TestAppend(%s): the buffered bytes differ from the frames appended", test.name)
		}
	}
}

// TestReadData pins that small DATA frames do not amplify memory: a whole receive window of tiny frames is held in
// window/coalesceSeg shared segments, where one pooled buffer per frame held a 256-byte class array per byte charged
// (73 MiB for one 256 KiB window of one-byte frames).
func TestReadData(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name string
		size int
	}{
		{name: "Success: a window of one-byte DATA frames is held in window/coalesceSeg segments of coalesceSeg bytes", size: 1},
		{name: "Success: a window of coalesceMax-byte DATA frames is held in window/coalesceSeg segments of coalesceSeg bytes", size: coalesceMax},
	}

	for _, test := range tests {
		p := newRawPeer(t)
		frames := initialStreamWindow / test.size
		body := pattern(test.size, 1)
		hdr := encode(typeData, 0, 1, uint32(test.size))
		wire := make([]byte, 0, frames*(headerSize+test.size))
		for i := 0; i < frames; i++ {
			wire = append(wire, hdr[:]...)
			wire = append(wire, body...)
		}
		if _, err := p.conn.Write(wire); err != nil {
			t.Fatalf("TestReadData(%s): peer write: %s", test.name, err)
		}
		if !within(10*time.Second, func() bool { return p.stream.recvBuf.Len() == initialStreamWindow }) {
			t.Errorf("TestReadData(%s): got %d bytes buffered, want %d", test.name, p.stream.recvBuf.Len(), initialStreamWindow)
			continue
		}
		segs, held := segHeld(&p.stream.recvBuf)
		if want := initialStreamWindow / coalesceSeg; segs != want {
			t.Errorf("TestReadData(%s): got %d segments, want %d", test.name, segs, want)
		}
		if held != initialStreamWindow {
			t.Errorf("TestReadData(%s): segments hold %d bytes of capacity, want %d (the window)", test.name, held, initialStreamWindow)
		}
	}
}

// TestSegmentRead pins segmentedBuffer.Read (TestRead is Stream.Read's): one call fills the caller's buffer across as
// many queued segments as fit, releases each segment it reads to the end, keeps the read position in a segment it stops
// inside, and clears tailOpen when it released the tail segment. readSegment (ReadDirect's) stops at a segment's end.
func TestSegmentRead(t *testing.T) {
	t.Parallel()

	const window = initialStreamWindow
	frame := func(n int) []byte { return pattern(n, byte(n)) }

	tests := []struct {
		name string
		// frames are appended before the Read; buf is the Read's buffer length. segment reads with readSegment.
		frames  [][]byte
		buf     int
		segment bool
		wantErr bool
		wantN   int
		want    segState
		// wantTailOpen is tailOpen after the Read.
		wantTailOpen bool
	}{
		{
			name:   "Success: a read spans several segments and releases each one",
			frames: [][]byte{frame(2000), frame(3000), frame(2500)},
			buf:    32 * sizes.KiB,
			wantN:  7500,
			want:   segState{Len: 0, Cap: window - 7500},
		},
		{
			name:   "Success: a read ending mid-segment keeps the rest of that segment",
			frames: [][]byte{frame(2000), frame(3000), frame(2500)},
			buf:    3500,
			wantN:  3500,
			want:   segState{Segs: []int{1500, 2500}, Len: 4000, Cap: window - 7500},
		},
		{
			name:   "Success: a read that drains exactly to a segment boundary leaves the next segment whole",
			frames: [][]byte{frame(2000), frame(3000), frame(2500)},
			buf:    5000,
			wantN:  5000,
			want:   segState{Segs: []int{2500}, Len: 2500, Cap: window - 7500},
		},
		{
			name:         "Success: a read that stops inside the coalesced tail segment leaves it open",
			frames:       [][]byte{frame(2000), frame(100), frame(200)},
			buf:          2100,
			wantN:        2100,
			want:         segState{Segs: []int{200}, Len: 200, Cap: window - 2300},
			wantTailOpen: true,
		},
		{
			name:   "Success: a read that releases the coalesced tail segment clears tailOpen",
			frames: [][]byte{frame(2000), frame(100), frame(200)},
			buf:    32 * sizes.KiB,
			wantN:  2300,
			want:   segState{Len: 0, Cap: window - 2300},
		},
		{
			name:    "Success: readSegment stops at the end of the segment it reads, however large the buffer",
			frames:  [][]byte{frame(2000), frame(3000), frame(2500)},
			buf:     32 * sizes.KiB,
			segment: true,
			wantN:   2000,
			want:    segState{Segs: []int{3000, 2500}, Len: 5500, Cap: window - 7500},
		},
		{
			name:    "Error: a read of an empty buffer returns io.EOF",
			buf:     32 * sizes.KiB,
			wantErr: true,
			want:    segState{Len: 0, Cap: window},
		},
	}

	for _, test := range tests {
		s := newSegmentedBuffer(window)
		var scratch [coalesceMax]byte
		var all []byte
		for _, f := range test.frames {
			if err := s.Append(t.Context(), bytes.NewReader(f), uint32(len(f)), scratch[:]); err != nil {
				t.Fatalf("TestSegmentRead(%s): Append: got err == %s, want err == nil", test.name, err)
			}
			all = append(all, f...)
		}

		got := make([]byte, test.buf)
		read := s.Read
		if test.segment {
			read = s.readSegment
		}
		n, err := read(t.Context(), got)
		switch {
		case err == nil && test.wantErr:
			t.Errorf("TestSegmentRead(%s): got err == nil, want err != nil", test.name)
			continue
		case err != nil && !test.wantErr:
			t.Errorf("TestSegmentRead(%s): got err == %s, want err == nil", test.name, err)
			continue
		}
		if n != test.wantN {
			t.Errorf("TestSegmentRead(%s): got n == %d, want %d", test.name, n, test.wantN)
			continue
		}
		if !bytes.Equal(got[:n], all[:n]) {
			t.Errorf("TestSegmentRead(%s): the bytes read are not the first %d bytes appended", test.name, n)
		}
		if diff := pretty.Compare(test.want, stateOf(&s)); diff != "" {
			t.Errorf("TestSegmentRead(%s): buffer state: -want +got:\n%s", test.name, diff)
		}
		s.bm.Lock()
		tailOpen := s.tailOpen
		s.bm.Unlock()
		if tailOpen != test.wantTailOpen {
			t.Errorf("TestSegmentRead(%s): got tailOpen == %t, want %t", test.name, tailOpen, test.wantTailOpen)
		}
	}
}

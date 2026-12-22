package yamux

import (
	"fmt"
	"runtime"
	"sync/atomic"
	"testing"
	"time"

	"github.com/gostdlib/base/context"
)

// writeLen is the length of every Write in TestWrite: past three DATA frames at atomicMaxMsg, so each Write is cut
// into four chunks.
const writeLen = 3500

// atomicMaxMsg is the MaxMessageSize of TestWrite's sessions, the smallest VerifyConfig takes: 1012 data bytes a frame.
const atomicMaxMsg = 1024

// uniformFill returns the byte b holds at every position and true, or false when b is empty or holds two values.
func uniformFill(b []byte) (byte, bool) {
	if len(b) == 0 {
		return 0, false
	}
	for _, c := range b[1:] {
		if c != b[0] {
			return 0, false
		}
	}
	return b[0], true
}

// writeRuns reads stream id's DATA frames off log. A frame whose body holds only one byte value that is a key of want
// belongs to the Write with that fill byte; every other frame (a WriteVec's, a front's) belongs to none. It returns the
// bytes on the wire per fill byte and how many runs of back-to-back frames each fill byte's frames form.
func writeRuns(log []byte, id uint32, want map[byte]int) (got, runs map[byte]int) {
	got, runs = map[byte]int{}, map[byte]int{}
	var cur byte
	inRun := false
	for _, f := range parseFrames(log) {
		if f.typ != typeData || f.stream != id || f.length == 0 {
			continue
		}
		fill, ok := uniformFill(f.body)
		if !ok || want[fill] == 0 {
			inRun = false
			continue
		}
		if !inRun || cur != fill {
			runs[fill]++
		}
		cur, inRun = fill, true
		got[fill] += len(f.body)
	}
	return got, runs
}

// TestWrite checks that a Write larger than one DATA frame is one unbroken run of DATA frames on the wire: no frame of
// a concurrent Write, WriteVec or TryWriteFront on the same stream lands between its chunks. Each Write fills its
// buffer with a fill byte no other Write uses, so its frames are found on the wire by their bodies.
func TestWrite(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name string
		// writers is how many goroutines write on the stream at once; each does perWriter Writes of writeLen bytes.
		writers, perWriter int
		// vecs and fronts add a goroutine doing small WriteVecs, and one offering front items, until the Writes end.
		vecs, fronts bool
	}{
		{name: "Success: two goroutines' multi-frame Writes on one stream each arrive as one run", writers: 2, perWriter: 60},
		{name: "Success: no WriteVec frame or front item lands inside a multi-frame Write", writers: 1, perWriter: 60, vecs: true, fronts: true},
	}

	for _, test := range tests {
		ctx := t.Context()
		stream := drainedPair(t, atomicMaxMsg)
		conn := stream.session.conn.(*recConn)

		want := map[byte]int{}
		for i := 0; i < test.writers*test.perWriter; i++ {
			// 1..n: never 0 (a pad byte) or 0xAA (ownedVec's head byte).
			want[byte(i+1)] = writeLen
		}

		var writing atomic.Int32
		writing.Store(int32(test.writers))
		g := context.Pool(ctx).Group()
		for w := 0; w < test.writers; w++ {
			g.Go(ctx, func(ctx context.Context) error {
				defer writing.Add(-1)
				buf := make([]byte, writeLen)
				for i := 0; i < test.perWriter; i++ {
					fill := byte(w*test.perWriter + i + 1)
					for k := range buf {
						buf[k] = fill
					}
					if n, err := stream.Write(buf); err != nil {
						return fmt.Errorf("Write %#x: got (%d, %w), want (%d, nil)", fill, n, err, writeLen)
					}
				}
				return nil
			})
		}
		if test.vecs {
			g.Go(ctx, func(ctx context.Context) error {
				for seed := byte(0); writing.Load() > 0; seed++ {
					v, _ := ownedVec(ctx, 16, 100, seed)
					if err := stream.WriteVec(v); err != nil {
						return fmt.Errorf("WriteVec: %w", err)
					}
				}
				return nil
			})
		}
		if test.fronts {
			g.Go(ctx, func(ctx context.Context) error {
				for writing.Load() > 0 {
					tryFront(ctx, stream)
					runtime.Gosched()
				}
				return nil
			})
		}
		if err := g.Wait(ctx); err != nil {
			t.Errorf("TestWrite(%s): %s", test.name, err)
			continue
		}

		complete := func() bool {
			got, _ := writeRuns(conn.logged(), stream.id, want)
			for fill, n := range want {
				if got[fill] < n {
					return false
				}
			}
			return true
		}
		waitFor(t, "every Write on the wire", complete)
		got, runs := writeRuns(conn.logged(), stream.id, want)
		for fill, n := range want {
			if got[fill] != n || runs[fill] != 1 {
				t.Errorf("TestWrite(%s): Write %#x: %d bytes on the wire in %d runs, want %d bytes in 1 run", test.name, fill, got[fill], runs[fill], n)
			}
		}
	}
}

// TestWriteClose checks a Close or CloseWrite racing a Write that holds sendMu across its chunks: the close's sendMu
// fence ends at once (the Write sees the half-closed state, or the expired write deadline, at its next chunk at the
// latest), and the Write either finishes or fails with a short count. A failed Write whose stream Close finished leaves
// its queued chunks and then the FIN on the wire, as a net.Conn would; with CloseWrite alone the failed Write resets the
// stream, so an RST goes too.
func TestWriteClose(t *testing.T) {
	// Not parallel: every row asserts that the close and the Write return within a wall-time bound.

	const bound = 2 * time.Second

	tests := []struct {
		name   string
		closer func(s *Stream) error
		// drain makes the peer read everything, so the Write is in flight, not parked, when the close lands; it may
		// then finish before the close does, so either result is right.
		drain   bool
		wantErr bool
		wantRST bool
	}{
		{
			name:    "Error: Close ends a Write parked on the send window mid-buffer, and the FIN follows its queued chunks",
			closer:  (*Stream).Close,
			wantErr: true,
		},
		{
			name:    "Error: CloseWrite alone ends a Write parked on the send window mid-buffer, which resets the stream",
			closer:  (*Stream).CloseWrite,
			wantErr: true,
			wantRST: true,
		},
		{
			name:   "Success: Close racing a Write in flight returns at once, and the Write finishes or fails short",
			closer: (*Stream).Close,
			drain:  true,
		},
	}

	for _, test := range tests {
		ctx := t.Context()
		var stream *Stream
		var size int
		switch {
		case test.drain:
			stream = drainedPair(t, atomicMaxMsg)
			size = 4 << 20
		default:
			stream = newPair(t, false, false).stream
			size = 2 * initialStreamWindow
		}
		conn := stream.session.conn.(*recConn)

		type result struct {
			n   int
			err error
		}
		done := make(chan result, 1)
		context.Pool(ctx).Default().Submit(ctx, func() {
			n, err := stream.Write(make([]byte, size))
			done <- result{n, err}
		})
		switch {
		case test.drain:
			waitFor(t, "the Write in flight", func() bool { return conn.loggedLen() > 64<<10 })
		default:
			waitFor(t, "the Write parked on the window", func() bool { return atomic.LoadUint32(&stream.sendWindow) <= frontReserve })
		}

		closed := make(chan error, 1)
		context.Pool(ctx).Default().Submit(ctx, func() { closed <- test.closer(stream) })
		select {
		case <-closed:
		case <-time.After(bound):
			t.Fatalf("TestWriteClose(%s): the close still waits on sendMu %s after it started", test.name, bound)
		}
		var got result
		select {
		case got = <-done:
		case <-time.After(bound):
			t.Fatalf("TestWriteClose(%s): the Write still runs %s after the close returned", test.name, bound)
		}
		switch {
		case got.err == nil && test.wantErr:
			t.Errorf("TestWriteClose(%s): got err == nil, want err != nil", test.name)
		case got.err == nil && got.n != size:
			t.Errorf("TestWriteClose(%s): got (%d, nil), want (%d, nil)", test.name, got.n, size)
		case got.err != nil && (got.n == 0 || got.n >= size):
			t.Errorf("TestWriteClose(%s): got (%d, %s), want a count in (0, %d)", test.name, got.n, got.err, size)
		}

		// A RST, when there is one, is queued before the close's fence passes, so before the FIN.
		var frames []string
		waitFor(t, "the FIN on the wire", func() bool {
			frames = streamFrames(conn.logged(), stream.id)
			for _, f := range frames {
				if f == "fin" {
					return true
				}
			}
			return false
		})
		hasRST := false
		for _, f := range frames {
			if f == "rst" {
				hasRST = true
			}
		}
		if hasRST != test.wantRST {
			t.Errorf("TestWriteClose(%s): RST on the wire = %v, want %v (stream frames %v)", test.name, hasRST, test.wantRST, frames)
		}
	}
}

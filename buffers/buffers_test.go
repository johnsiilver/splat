package buffers

import (
	"bytes"
	"fmt"
	"strconv"
	"sync/atomic"
	"testing"
	"unsafe"

	"github.com/gostdlib/base/concurrency/sync"
	"github.com/gostdlib/base/concurrency/sync/reset"
	"github.com/gostdlib/base/context"
	"github.com/gostdlib/base/values/sizes"
	"github.com/kylelemons/godebug/pretty"

	"github.com/johnsiilver/splat/pooled"
)

// panicked runs f and reports whether it panicked. The panic value is never inspected: a panic means "die", and which
// check fired is not something a row classifies.
func panicked(f func()) (did bool) {
	defer func() {
		did = recover() != nil
	}()
	f()
	return false
}

// checkShape checks a Buffer for a row's setup: its length, its capacity and the class that Release files it under. A
// mismatch fails the row.
func checkShape(t *testing.T, row string, b Buffer, length, capacity, class int) {
	t.Helper()

	got := []int{len(b.Bytes()), cap(b.Bytes()), releaseIndex(cap(b.Bytes()))}
	if diff := pretty.Compare([]int{length, capacity, class}, got); diff != "" {
		t.Errorf("TestBufferOwnership(%s): [len, cap, class]: -want +got:\n%s", row, diff)
	}
}

// shapeRow returns a TestBufferOwnership row that Gets a Buffer of size, checks its shape in setup, and Releases it as
// the row's one operation.
func shapeRow(t *testing.T, size, capacity, class int) bufferOwnershipRow {
	name := fmt.Sprintf("Success: Get of size %d has capacity %d, is filed under class %d, and Releases", size, capacity, class)
	return bufferOwnershipRow{
		name: name,
		setup: func(ctx context.Context) func() {
			b := Get(ctx, sync.NextOwner(), size)
			checkShape(t, name, b, size, capacity, class)
			return func() { b.Release(ctx) }
		},
	}
}

// bufferOwnershipRow is one TestBufferOwnership row.
type bufferOwnershipRow struct {
	name string
	// setup does a valid setup and returns the one operation that the row checks.
	setup     func(ctx context.Context) func()
	wantPanic bool
}

func TestBufferOwnership(t *testing.T) {
	t.Parallel()

	tests := []bufferOwnershipRow{
		shapeRow(t, 1, 1, 0),
		shapeRow(t, 12, 16, 4),
		shapeRow(t, 16, 16, 4),
		shapeRow(t, 17, 32, 5),
		// A full send frame (MaxMessageSize, header included) and a received payload of a full frame (MaxMessageSize -
		// 12) both stay in the 64 KiB class: the class must not double.
		shapeRow(t, 64*sizes.KiB, 64*sizes.KiB, 16),
		shapeRow(t, 64*sizes.KiB-12, 64*sizes.KiB, 16),
		shapeRow(t, 64*sizes.KiB+1, 128*sizes.KiB, 17),
		{
			name: "Success: Get of size 0 returns a non-zero Buffer of length 0 that Releases",
			setup: func(ctx context.Context) func() {
				b := Get(ctx, sync.NextOwner(), 0)
				if b.IsZero() || len(b.Bytes()) != 0 {
					t.Errorf("TestBufferOwnership(Success: Get of size 0 returns a non-zero Buffer of length 0 that Releases): got IsZero %t, len %d, want false, 0", b.IsZero(), len(b.Bytes()))
				}
				return func() { b.Release(ctx) }
			},
		},
		{
			name: "Success: the zero Buffer's Bytes is nil and its Release does nothing",
			setup: func(ctx context.Context) func() {
				var b Buffer
				if b.Bytes() != nil {
					t.Errorf("TestBufferOwnership(Success: the zero Buffer's Bytes is nil and its Release does nothing): got non-nil Bytes, want nil")
				}
				return func() { b.Release(ctx) }
			},
		},
		{
			name: "Error: a second Release through a copy panics",
			setup: func(ctx context.Context) func() {
				b := Get(ctx, sync.NextOwner(), 16)
				c := b
				b.Release(ctx)
				return func() { c.Release(ctx) }
			},
			wantPanic: true,
		},
		{
			name: "Error: Bytes after Release panics",
			setup: func(ctx context.Context) func() {
				b := Get(ctx, sync.NextOwner(), 16)
				b.Release(ctx)
				return func() { b.Bytes() }
			},
			wantPanic: true,
		},
		{
			name: "Error: XXXSetBytes after Release panics",
			setup: func(ctx context.Context) func() {
				b := Get(ctx, sync.NextOwner(), 16)
				b.Release(ctx)
				return func() { b.XXXSetBytes(nil) }
			},
			wantPanic: true,
		},
		{
			name: "Success: XXXSetBytes to a shorter slice of the array keeps the capacity and the class",
			setup: func(ctx context.Context) func() {
				b := Get(ctx, sync.NextOwner(), 17)
				b.XXXSetBytes(b.Bytes()[:3])
				checkShape(t, "Success: XXXSetBytes to a shorter slice of the array keeps the capacity and the class", b, 3, 32, 5)
				return func() { b.Release(ctx) }
			},
		},
		{
			name: "Success: XXXSetBytes to a larger array files the Buffer under the larger array's class",
			setup: func(ctx context.Context) func() {
				b := Get(ctx, sync.NextOwner(), 16)
				b.XXXSetBytes(make([]byte, 100, 200))
				checkShape(t, "Success: XXXSetBytes to a larger array files the Buffer under the larger array's class", b, 100, 200, 7)
				return func() { b.Release(ctx) }
			},
		},
		{
			name: "Success: Transfer to a new owner, then Release through the new handle, works",
			setup: func(ctx context.Context) func() {
				b := Get(ctx, sync.NextOwner(), 16)
				return func() { b.Transfer(sync.NextOwner()).Release(ctx) }
			},
		},
		{
			name: "Error: Release through the handle from before Transfer panics",
			setup: func(ctx context.Context) func() {
				b := Get(ctx, sync.NextOwner(), 16)
				b.Transfer(sync.NextOwner())
				return func() { b.Release(ctx) }
			},
			wantPanic: true,
		},
		{
			name: "Error: Transfer of the zero Buffer panics",
			setup: func(ctx context.Context) func() {
				var b Buffer
				return func() { b.Transfer(sync.NextOwner()) }
			},
			wantPanic: true,
		},
		{
			name: "Error: Get with owner 0 panics",
			setup: func(ctx context.Context) func() {
				return func() { Get(ctx, 0, 16) }
			},
			wantPanic: true,
		},
	}

	for _, test := range tests {
		did := panicked(test.setup(t.Context()))
		switch {
		case did && !test.wantPanic:
			t.Errorf("TestBufferOwnership(%s): got panic, want no panic", test.name)
		case !did && test.wantPanic:
			t.Errorf("TestBufferOwnership(%s): got no panic, want panic", test.name)
		}
	}
}

func TestXXXOwned(t *testing.T) {
	t.Parallel()

	ctx := t.Context()
	tests := []struct {
		name string
		// buf returns the handle whose XXXOwned the row asks.
		buf  func() Buffer
		want bool
	}{
		{name: "Success: a Buffer from Get owns its buffer", buf: func() Buffer { return Get(ctx, sync.NextOwner(), 8) }, want: true},
		{
			name: "Success: a Buffer does not own its buffer after Release",
			buf: func() Buffer {
				b := Get(ctx, sync.NextOwner(), 8)
				b.Release(ctx)
				return b
			},
		},
		{
			name: "Success: a Buffer does not own its buffer after Transfer",
			buf: func() Buffer {
				b := Get(ctx, sync.NextOwner(), 8)
				b.Transfer(sync.NextOwner())
				return b
			},
		},
		{name: "Success: the zero Buffer owns nothing", buf: func() Buffer { return Buffer{} }},
	}

	for _, test := range tests {
		if got := test.buf().XXXOwned(); got != test.want {
			t.Errorf("TestXXXOwned(%s): got %t, want %t", test.name, got, test.want)
		}
	}
}

func TestKeepArray(t *testing.T) {
	t.Parallel()

	// Capacities are numbers: an array of MaxLength + 1 bytes is 2 GiB.
	tests := []struct {
		name string
		// capacity is an int64 so the table compiles on a 32-bit platform, where a row over MaxLength skips.
		capacity int64
		want     bool
	}{
		{name: "Success: keepArray keeps a capacity of MaxLength", capacity: MaxLength, want: true},
		{name: "Success: keepArray drops a capacity of MaxLength + 1", capacity: MaxLength + 1, want: false},
	}

	for _, test := range tests {
		if strconv.IntSize == 32 && test.capacity > MaxLength {
			continue // a capacity over MaxLength (math.MaxInt32) does not fit in a 32-bit int
		}
		if got := keepArray(int(test.capacity)); got != test.want {
			t.Errorf("TestKeepArray(%s): got %t, want %t", test.name, got, test.want)
		}
	}
}

func TestBlockReset(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name string
		// direct runs the direct check; otherwise the row runs reset.Validate.
		direct bool
	}{
		{
			name:   "Success: Reset keeps the array and empties it",
			direct: true,
		},
		{
			// reset.Validate sets data before Reset and expects the same value after it, so it cannot see "length 0,
			// capacity kept" (a no-op Reset passes it). It does catch a Reset that sets the slice to nil or zeroes
			// another field. The direct row covers the rest.
			name: "Success: reset.Validate accepts Reset",
		},
	}

	for _, test := range tests {
		if !test.direct {
			if err := reset.Validate[*block](reset.Fields{HasValue: map[string]any{"data": []byte{}}}); err != nil {
				t.Errorf("TestBlockReset(%s): got err == %s, want err == nil", test.name, err)
			}
			continue
		}
		b := &block{data: make([]byte, 5, 8)}
		before := unsafe.SliceData(b.data)
		b.Reset()
		if diff := pretty.Compare([]int{0, 8}, []int{len(b.data), cap(b.data)}); diff != "" {
			t.Errorf("TestBlockReset(%s): [len, cap] after Reset: -want +got:\n%s", test.name, diff)
		}
		if unsafe.SliceData(b.data) != before {
			t.Errorf("TestBlockReset(%s): Reset changed the array, want the same array", test.name)
		}
	}
}

func TestReleaseOverMax(t *testing.T) {
	// Not parallel: swaps the package-level class pools (safe: parallel tests resume after it; nothing runs in the background).
	if strconv.IntSize == 32 {
		t.Skip("a size over MaxLength (math.MaxInt32) does not fit in a 32-bit int")
	}
	if pooled.PoisonEnabled {
		t.Skip("a clawpoison build writes all 2 GiB of the array on Release; TestKeepArray is the direct row")
	}

	ctx := t.Context()

	tests := []struct {
		name string
		// size is an int64 so the table compiles on a 32-bit platform, where the row skips.
		size int64
		// wantClass is the class that Release files the handle under, and wantCap the capacity of the array it holds.
		wantClass int
		wantCap   int
	}{
		{
			name:      "Success: a size over MaxLength is served, and Release files its handle with no array under class 0",
			size:      MaxLength + 1,
			wantClass: 0,
			wantCap:   0,
		},
	}

	saved := classes
	t.Cleanup(func() { classes = saved })

	for _, test := range tests {
		// Each class is a fresh pool with a buffer of 1. The buffer is a channel, not per P like sync.Pool, so the
		// released handle is in exactly one buffer whatever P the test runs on, and neither GC nor -race drops it.
		// news counts the misses of each class: a Take that does not bump its class's count is the released handle.
		var news [numClasses]atomic.Int64
		for i := 0; i < numClasses; i++ {
			classes[i] = sync.NewOwnedPool[block](ctx, "test", func() block { news[i].Add(1); return block{} }, sync.WithBuffer(1))
		}

		size := int(test.size)
		b := Get(ctx, sync.NextOwner(), size)
		if got := len(b.Bytes()); got != size {
			t.Errorf("TestReleaseOverMax(%s): got length %d, want %d", test.name, got, size)
			continue
		}
		b.Release(ctx)

		// [-1, -1] means no class gave the handle back, so the row cannot pass by finding nothing.
		gotClass, gotCap := -1, -1
		for i := 0; i < numClasses; i++ {
			before := news[i].Load()
			h := pooled.Take(ctx, classes[i], sync.NextOwner())
			if news[i].Load() == before {
				gotClass, gotCap = i, cap(h.Ptr().data)
			}
			h.Put(ctx, classes[i])
		}
		if diff := pretty.Compare([]int{test.wantClass, test.wantCap}, []int{gotClass, gotCap}); diff != "" {
			t.Errorf("TestReleaseOverMax(%s): [class, cap] of the released handle: -want +got:\n%s", test.name, diff)
		}
	}
}

func TestReleasePoison(t *testing.T) {
	// Not parallel: another test can take the released array before the read.

	ctx := t.Context()

	tests := []struct {
		name string
		size int
	}{
		{
			name: "Success: a released Buffer reads PoisonByte through a view kept before Release in a clawpoison build, and is unchanged without the tag",
			size: 17,
		},
	}

	for _, test := range tests {
		b := Get(ctx, sync.NextOwner(), test.size)
		view := b.Bytes()
		view = view[:cap(view)]
		for i := range view {
			view[i] = 7
		}
		want := bytes.Clone(view)
		if pooled.PoisonEnabled {
			want = bytes.Repeat([]byte{pooled.PoisonByte}, len(view))
		}
		b.Release(ctx)
		if diff := pretty.Compare(want, view); diff != "" {
			t.Errorf("TestReleasePoison(%s): array after Release: -want +got:\n%s", test.name, diff)
		}
	}
}

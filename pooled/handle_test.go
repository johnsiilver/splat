package pooled

import (
	"testing"

	"github.com/gostdlib/base/concurrency/sync"
	"github.com/gostdlib/base/context"
	"github.com/kylelemons/godebug/pretty"
)

// block is the element type of the test pools. Reset keeps the array and sets the length to 0.
type block struct {
	data []byte
}

// Reset implements sync.Resetter.
func (b *block) Reset() { b.data = b.data[:0] }

func newBlockPool(t *testing.T) *sync.OwnedPool[block] {
	return sync.NewOwnedPool[block](t.Context(), "pooled.test", func() block { return block{data: make([]byte, 0, 16)} })
}

// panicked runs f and reports whether it panicked. The panic value is never inspected: a panic means "die", and which
// check fired is not something a row classifies.
func panicked(f func()) (did bool) {
	defer func() {
		did = recover() != nil
	}()
	f()
	return false
}

func TestHandle(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name string
		// setup does a valid setup with its own pools and returns the one operation that the row checks.
		setup     func(ctx context.Context, p, q *sync.OwnedPool[block]) func()
		wantPanic bool
	}{
		{
			name: "Success: Take, Ptr and Put work, and Put into a different pool than the lender works",
			setup: func(ctx context.Context, p, q *sync.OwnedPool[block]) func() {
				h := Take(ctx, p, sync.NextOwner())
				h.Ptr().data = append(h.Ptr().data, "abc"...)
				if diff := pretty.Compare([]byte("abc"), h.Ptr().data); diff != "" {
					t.Errorf("TestHandle(Success: Take, Ptr and Put work, and Put into a different pool than the lender works): data through Ptr: -want +got:\n%s", diff)
				}
				return func() { h.Put(ctx, q) }
			},
		},
		{
			name: "Success: Put of a zero Handle does nothing",
			setup: func(ctx context.Context, p, q *sync.OwnedPool[block]) func() {
				var h Handle[block]
				return func() { h.Put(ctx, p) }
			},
		},
		{
			name: "Error: Ptr after Put panics",
			setup: func(ctx context.Context, p, q *sync.OwnedPool[block]) func() {
				h := Take(ctx, p, sync.NextOwner())
				h.Put(ctx, p)
				return func() { h.Ptr() }
			},
			wantPanic: true,
		},
		{
			name: "Error: a second Put through a copy panics",
			setup: func(ctx context.Context, p, q *sync.OwnedPool[block]) func() {
				h := Take(ctx, p, sync.NextOwner())
				c := h
				h.Put(ctx, p)
				return func() { c.Put(ctx, p) }
			},
			wantPanic: true,
		},
		{
			name: "Error: Ptr through the handle from before Transfer panics",
			setup: func(ctx context.Context, p, q *sync.OwnedPool[block]) func() {
				h := Take(ctx, p, sync.NextOwner())
				h.Transfer(sync.NextOwner())
				return func() { h.Ptr() }
			},
			wantPanic: true,
		},
		{
			name: "Error: Take with owner 0 panics",
			setup: func(ctx context.Context, p, q *sync.OwnedPool[block]) func() {
				return func() { Take(ctx, p, 0) }
			},
			wantPanic: true,
		},
	}

	for _, test := range tests {
		f := test.setup(t.Context(), newBlockPool(t), newBlockPool(t))
		did := panicked(f)
		switch {
		case did && !test.wantPanic:
			t.Errorf("TestHandle(%s): got panic, want no panic", test.name)
		case !did && test.wantPanic:
			t.Errorf("TestHandle(%s): got no panic, want panic", test.name)
		}
	}
}

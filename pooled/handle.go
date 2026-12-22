// Package pooled is the one shape a pool of byte buffers has in claw: a sync.OwnedPool, and a Handle on each value
// that the pool lends. It also holds the clawpoison hook (Poison), a no-op here. Copied from claw
// (languages/go/internal/pooled) for the goproc yamux copy.
package pooled

import (
	"github.com/gostdlib/base/concurrency/sync"
	"github.com/gostdlib/base/context"
)

// Handle is the capability to use and return one value that a sync.OwnedPool lent. It records the owner that the value
// was lent to, and every use checks that owner: a use after Put, a second Put, or a Put through a stale handle panics.
// Copies of a Handle are one capability: release it (Put) once. A second Put, or a read after Put, through any copy
// panics.
type Handle[T any] struct {
	o     *sync.Owned[T]
	owner sync.OwnerID
}

// Take lends a value from p to owner. owner comes from sync.NextOwner, or from a holder that drew one. 0 panics.
func Take[T any](ctx context.Context, p *sync.OwnedPool[T], owner sync.OwnerID) Handle[T] {
	return Handle[T]{o: p.Get(ctx, owner), owner: owner}
}

// IsZero reports whether h holds no value.
func (h Handle[T]) IsZero() bool { return h.o == nil }

// Owner returns the owner that h acts for.
func (h Handle[T]) Owner() sync.OwnerID { return h.owner }

// Ptr returns the value, to read or to change in place. It panics when h does not own the value. Call Ptr at each use
// and never keep the result: a pointer kept past Put or Transfer is not detected. Ptr on a zero Handle is a nil
// dereference; check IsZero first wherever a zero Handle is legal.
func (h Handle[T]) Ptr() *T { return h.o.Ptr(h.owner) }

// Validate panics when h does not own its value: after Put, or after Transfer moved the value to another owner. It is
// the check Ptr makes, without handing out the value. Validate on a zero Handle is a nil dereference.
func (h Handle[T]) Validate() { h.o.Validate(h.owner) }

// XXXOwnedBy reports whether h still owns its value: false after Put, after Transfer moved the value to another owner,
// and for a zero Handle. It never panics.
//
// Deprecated: Not deprecated, but internal: buffers.Buffer.XXXOwned asks it, for the RPC runtime's release-iff-owned
// rule.
func (h Handle[T]) XXXOwnedBy() bool { return h.o != nil && h.o.OwnedBy(h.owner) }

// Transfer gives the value to newOwner and returns the handle of newOwner. After Transfer, h and every copy of h panic
// on use.
func (h Handle[T]) Transfer(newOwner sync.OwnerID) Handle[T] {
	h.o.Transfer(h.owner, newOwner)
	return Handle[T]{o: h.o, owner: newOwner}
}

// Put returns the value to p. p can be a different pool than the pool that lent the value: an Owned is not tied to a
// pool. A zero Handle does nothing.
func (h Handle[T]) Put(ctx context.Context, p *sync.OwnedPool[T]) {
	if h.o == nil {
		return
	}
	p.Put(ctx, h.owner, h.o)
}

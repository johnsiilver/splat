package pooled

import "sync/atomic"

// PoisonEnabled reports that this build does not poison released buffers. The goproc copy has no clawpoison variant.
const PoisonEnabled = false

// Poison does nothing without the clawpoison build tag.
func Poison(b []byte) {}

// WatchRelease returns a flag that is never set: only a clawpoison build sees releases (see the clawpoison version).
func WatchRelease(b []byte) *atomic.Bool { return &atomic.Bool{} }

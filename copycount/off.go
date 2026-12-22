//go:build !copycount

package copycount

// Enabled reports a copycount build; in this build the hooks count nothing.
const Enabled = false

// Start does nothing outside a copycount build.
func Start(min int) {}

// Get does nothing outside a copycount build.
func Get(length int) {}

// Copy does nothing outside a copycount build.
func Copy(site Site, n int) {}

// Arrival does nothing outside a copycount build.
func Arrival(length int) {}

// Direct does nothing outside a copycount build.
func Direct(n int) {}

// Owned does nothing outside a copycount build.
func Owned(n int) {}

// Snapshot returns the zero Counts outside a copycount build.
func Snapshot() Counts { return Counts{} }

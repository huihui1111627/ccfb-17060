package engine

import (
	"sync"
	"time"
)

// DiskGate models a bandwidth-limited physical disk. On a machine whose RAM
// caches the whole table, repeated pread() calls return from the page cache
// and cost almost nothing, hiding the I/O contention that shared scans exist
// to remove. The gate makes every physical read occupy a configurable amount
// of wall time proportional to its bytes, as a real spinning disk would.
//
// It is opt-in: a nil/zero-rate gate is a no-op, leaving production reads and
// the byte/read counters unchanged. The gate serializes the charging step so
// the modeled device has a single aggregate throughput, like one disk head.
type DiskGate struct {
	bytesPerSecond float64
	mu             sync.Mutex
	// availableAt is the earliest time at which the next read can complete,
	// i.e. the device's virtual schedule tail.
	availableAt time.Time
}

// NewDiskGate builds a gate capped at mbps megabytes per second. A
// non-positive rate yields a disabled gate.
func NewDiskGate(mbps int) *DiskGate {
	if mbps <= 0 {
		return &DiskGate{}
	}
	return &DiskGate{bytesPerSecond: float64(mbps) * 1024 * 1024}
}

// Enabled reports whether the gate imposes any delay.
func (g *DiskGate) Enabled() bool { return g != nil && g.bytesPerSecond > 0 }

// charge blocks until the modeled disk has serviced n bytes. Reads are
// appended to a single virtual schedule, so concurrent reads share one
// aggregate bandwidth limit.
func (g *DiskGate) charge(n int) {
	if !g.Enabled() || n <= 0 {
		return
	}
	g.mu.Lock()
	now := time.Now()
	start := now
	if g.availableAt.After(now) {
		start = g.availableAt
	}
	dur := time.Duration(float64(n) / g.bytesPerSecond * float64(time.Second))
	g.availableAt = start.Add(dur)
	wait := start.Sub(now)
	g.mu.Unlock()
	if wait > 0 {
		time.Sleep(wait)
	}
}

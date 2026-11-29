// Package workload builds deterministic query workloads for the shared-scan
// engine: fixed-seed random queries, random submission intervals and random
// cancellation, all reproducible across process runs.
package workload

// RNG is a deterministic splitmix64 stream. It deliberately mirrors the
// generator's stream so test data and queries are reproducible from one seed.
type RNG struct{ state uint64 }

// NewRNG seeds a stream. Seed 0 is remapped so a zero-value config still
// produces a non-degenerate sequence.
func NewRNG(seed int64) *RNG {
	if seed == 0 {
		return &RNG{state: 0x9e3779b97f4a7c15}
	}
	return &RNG{state: uint64(seed)}
}

func fmix64(k uint64) uint64 {
	k ^= k >> 33
	k *= 0xff51afd7ed558ccd
	k ^= k >> 33
	k *= 0xc4ceb9fe1a85ec53
	k ^= k >> 33
	return k
}

// Uint64 returns the next pseudo-random uint64.
func (r *RNG) Uint64() uint64 {
	r.state += 0x9e3779b97f4a7c15
	return fmix64(r.state)
}

// Intn returns a pseudo-random int in [0, n). n must be positive.
func (r *RNG) Intn(n int) int {
	if n <= 0 {
		panic("Intn with non-positive bound")
	}
	return int(r.Uint64() % uint64(n))
}

// IntBetween returns a pseudo-random int in [lo, hi].
func (r *RNG) IntBetween(lo, hi int) int {
	if hi < lo {
		lo, hi = hi, lo
	}
	return lo + r.Intn(hi-lo+1)
}

// Float64 returns a pseudo-random float in [0, 1).
func (r *RNG) Float64() float64 {
	return float64(r.Uint64()>>11) / float64(uint64(1)<<53)
}

// FloatBetween returns a pseudo-random float in [lo, hi).
func (r *RNG) FloatBetween(lo, hi float64) float64 {
	return lo + (hi-lo)*r.Float64()
}

// Chance reports true with probability p (p in [0,1]).
func (r *RNG) Chance(p float64) bool { return r.Float64() < p }

// DurationBetween returns a random duration in [lo, hi].
func (r *RNG) DurationBetween(lo, hi int64) Duration {
	return Duration(lo + int64(r.Float64()*float64(hi-lo)))
}

// Perm returns a permutation of the integers [0, n).
func (r *RNG) Perm(n int) []int {
	p := make([]int, n)
	for i := 0; i < n; i++ {
		p[i] = i
	}
	r.Shuffle(p)
	return p
}

// Shuffle randomizes the order of a in place with Fisher–Yates.
func (r *RNG) Shuffle(a []int) {
	for i := len(a) - 1; i > 0; i-- {
		j := r.Intn(i + 1)
		a[i], a[j] = a[j], a[i]
	}
}

// Duration is a thin alias so callers do not import time into config code.
type Duration int64

// Millis converts millisecond counts to a time.Duration at the call site.
func (d Duration) Millis() int64 { return int64(d) }

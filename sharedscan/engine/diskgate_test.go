package engine

import (
	"testing"
	"time"
)

func TestDiskGateDisabled(t *testing.T) {
	g := NewDiskGate(0)
	if g.Enabled() {
		t.Fatal("zero-rate gate must be disabled")
	}
	start := time.Now()
	g.charge(1 << 30)
	if time.Since(start) > 10*time.Millisecond {
		t.Fatal("disabled gate must not block")
	}
	var nilGate *DiskGate
	nilGate.charge(100) // must not panic on nil receiver
}

func TestDiskGateChargesProportionally(t *testing.T) {
	// 100 MB/s: 50 MB should cost ~0.5s of virtual schedule.
	g := NewDiskGate(100)
	if !g.Enabled() {
		t.Fatal("gate should be enabled at 100 MB/s")
	}
	fiftyMB := 50 * 1024 * 1024
	start := time.Now()
	g.charge(fiftyMB)
	elapsed := time.Since(start)
	// First charge: schedule tail is now, so no wait, but subsequent serial
	// charges must queue. Check the cumulative serial delay instead.
	g.charge(fiftyMB)
	total := time.Since(start)
	if total < 450*time.Millisecond {
		t.Fatalf("two 50MB reads at 100MB/s took %v, want ~0.5s queued", total)
	}
	if elapsed > 100*time.Millisecond {
		t.Fatalf("first charge should not block, took %v", elapsed)
	}
}

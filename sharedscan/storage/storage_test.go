package storage

import (
	"math"
	"os"
	"path/filepath"
	"testing"
)

func TestGenerateDeterministicAndRoundTrip(t *testing.T) {
	dir := t.TempDir()
	m, err := Generate(GenConfig{
		Dir: dir, TotalRows: 12345, RowsPerBlock: 1000, Seed: 99, Schema: DefaultSchema(),
	})
	if err != nil {
		t.Fatal(err)
	}
	if m.NumBlocks() != 13 { // 12 full + 1 partial
		t.Fatalf("NumBlocks=%d want 13", m.NumBlocks())
	}
	if got := m.BlockRows(12); got != 345 {
		t.Fatalf("last block rows=%d want 345", got)
	}

	// Reopen the manifest from disk.
	reopened, err := OpenManifest(dir)
	if err != nil {
		t.Fatal(err)
	}
	if reopened.TotalRows != m.TotalRows || reopened.RowsPerBlock != m.RowsPerBlock {
		t.Fatalf("manifest mismatch: %+v vs %+v", reopened, m)
	}

	// Read back a subset of columns; values must be stable across processes
	// because generation is a pure function of (seed, block, column).
	cols := []int{0, 2, 7}
	data, n, err := ReadBlockColumnRegions(dir, m, 3, cols)
	if err != nil {
		t.Fatal(err)
	}
	if data.NumRows != 1000 {
		t.Fatalf("rows=%d", data.NumRows)
	}
	if len(data.IntCols[0]) != 1000 || len(data.FltCols[2]) != 1000 || len(data.IntCols[7]) != 1000 {
		t.Fatal("column slices have wrong length")
	}
	// Unrequested columns must be absent (nil), proving column pruning.
	if data.FltCols[3] != nil || data.IntCols[1] != nil {
		t.Fatal("unrequested column was loaded")
	}
	// Header (32) + three 8-byte-wide columns over 1000 rows.
	if want := 32 + 3*8*1000; n != want {
		t.Fatalf("bytesRead=%d want %d", n, want)
	}

	// Generated ranges: temperature (col 2) in [8,22).
	for i := 0; i < data.NumRows; i++ {
		temp := data.FltCols[2][i]
		if math.IsNaN(temp) || temp < 8 || temp >= 22 {
			t.Fatalf("temperature out of range at %d: %v", i, temp)
		}
	}
}

func TestTwoGenerationsIdentical(t *testing.T) {
	d1, d2 := t.TempDir(), t.TempDir()
	cfg := func(dir string) GenConfig {
		return GenConfig{Dir: dir, TotalRows: 5000, RowsPerBlock: 1000, Seed: 7, Schema: DefaultSchema()}
	}
	m1, _ := Generate(cfg(d1))
	if _, err := Generate(cfg(d2)); err != nil {
		t.Fatal(err)
	}
	for b := 0; b < m1.NumBlocks(); b++ {
		a, err := os.ReadFile(filepath.Join(d1, blockDir, blockFileName(b)))
		if err != nil {
			t.Fatal(err)
		}
		c, err := os.ReadFile(filepath.Join(d2, blockDir, blockFileName(b)))
		if err != nil {
			t.Fatal(err)
		}
		if string(a) != string(c) {
			t.Fatalf("block %d differs between two seeded generations", b)
		}
	}
}

func blockFileName(i int) string {
	// Reuse the same naming as BlockPath without the directory join.
	return filepath.Base(BlockPath("", i))
}

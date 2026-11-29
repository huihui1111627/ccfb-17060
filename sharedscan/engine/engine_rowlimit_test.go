package engine

import (
	"context"
	"sync"
	"testing"

	"sharedscan/storage"
)

// TestRowLimitAcrossBlocks verifies the global RowLimit caps total emitted
// rows across multiple blocks, not just within a single block. This is the
// primitive the canceled-prefix verification relies on.
func TestRowLimitAcrossBlocks(t *testing.T) {
	dir := t.TempDir()
	genTestTable(t, dir, 20000, 5000) // 4 blocks
	e := New(4)
	if err := e.RegisterTable("t", dir); err != nil {
		t.Fatal(err)
	}
	schema := storage.DefaultSchema()

	// A filter that matches every row (quality >= 0 given generated range 0..9),
	// so the only thing bounding output is RowLimit.
	q := &Query{
		ID:       "limited",
		Table:    "t",
		Blocks:   []int{0, 1, 2, 3},
		Columns:  []string{schema.Columns[7].Name},
		Filters:  []Filter{{Col: "quality", Op: OpGe, IntVal: 0}},
		RowLimit: 7777,
	}

	var mu sync.Mutex
	var count int64
	emit := func(_ *Query, _, _ int, _ Row) {
		mu.Lock()
		count++
		mu.Unlock()
	}
	e.SetSharing(true)
	if _, err := e.Submit(context.Background(), q, 0, emit); err != nil {
		t.Fatal(err)
	}
	e.WaitForDone(1)

	if count != 7777 {
		t.Fatalf("emitted %d rows, want exact RowLimit 7777", count)
	}
	snap := e.Snapshot()
	if len(snap.Queries) != 1 || snap.Queries[0].RowsEmitted != 7777 {
		t.Fatalf("runner rowsEmitted not 7777: %+v", snap.Queries)
	}
}

// TestRowLimitSmallerThanOneBlock ensures a limit within the first block
// still stops cleanly and releases the block reference.
func TestRowLimitSmallerThanOneBlock(t *testing.T) {
	dir := t.TempDir()
	genTestTable(t, dir, 10000, 5000)
	e := New(2)
	if err := e.RegisterTable("t", dir); err != nil {
		t.Fatal(err)
	}
	schema := storage.DefaultSchema()
	q := &Query{
		ID:       "tiny",
		Table:    "t",
		Blocks:   []int{0, 1},
		Columns:  []string{schema.Columns[0].Name},
		RowLimit: 10,
	}
	var count int64
	var mu sync.Mutex
	emit := func(_ *Query, _, _ int, _ Row) {
		mu.Lock()
		count++
		mu.Unlock()
	}
	if _, err := e.Submit(context.Background(), q, 0, emit); err != nil {
		t.Fatal(err)
	}
	e.WaitForDone(1)
	if count != 10 {
		t.Fatalf("emitted %d, want 10", count)
	}

	// Reference count must be balanced after the early stop.
	tbl, _ := e.Table("t")
	tbl.mu.Lock()
	for idx, bs := range tbl.blocks {
		bs.mu.Lock()
		if bs.refs != 0 {
			t.Errorf("block %d refs=%d, want 0 (leak after RowLimit stop)", idx, bs.refs)
		}
		bs.mu.Unlock()
	}
	tbl.mu.Unlock()
}

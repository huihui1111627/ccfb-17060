package engine

import (
	"context"
	"reflect"
	"sync"
	"testing"
	"time"

	"sharedscan/storage"
)

// capturedRow records one emitted row with its deterministic position.
type capturedRow struct {
	block int
	row   int
	ints  map[string]int64
	flts  map[string]float64
}

func captureEmitter(mu *sync.Mutex, sink map[string][]capturedRow) EmitFunc {
	return func(q *Query, blockIdx, rowIdx int, row Row) {
		mu.Lock()
		sink[q.ID] = append(sink[q.ID], capturedRow{
			block: blockIdx, row: rowIdx,
			ints: cloneIntMap(row.Ints), flts: cloneFltMap(row.Floats),
		})
		mu.Unlock()
	}
}

func cloneIntMap(m map[string]int64) map[string]int64 {
	out := make(map[string]int64, len(m))
	for k, v := range m {
		out[k] = v
	}
	return out
}
func cloneFltMap(m map[string]float64) map[string]float64 {
	out := make(map[string]float64, len(m))
	for k, v := range m {
		out[k] = v
	}
	return out
}

// buildDiverseQueries makes queries with varied column subsets, block ranges
// and filters so sharing, supplemental column loads and pruning all occur.
func buildDiverseQueries(schema *storage.Schema) []*Query {
	cols := schema.Columns
	qs := []*Query{
		{ID: "A", Table: "t", Blocks: []int{0, 1, 2}, Columns: []string{cols[0].Name, cols[2].Name}},
		{ID: "B", Table: "t", Blocks: []int{1, 2, 3}, Columns: []string{cols[2].Name, cols[3].Name, cols[5].Name},
			Filters: []Filter{{Col: "temperature", Op: OpGt, FltVal: 15}}},
		{ID: "C", Table: "t", Blocks: []int{0, 1, 2, 3}, Columns: []string{cols[1].Name, cols[7].Name},
			Filters: []Filter{{Col: "cellar_id", Op: OpLt, IntVal: 4}, {Col: "quality", Op: OpGe, IntVal: 3}}},
		{ID: "D", Table: "t", Blocks: []int{2}, Columns: []string{cols[4].Name}},
		{ID: "E", Table: "t", Blocks: []int{0, 1, 2, 3}, Columns: []string{cols[0].Name, cols[2].Name, cols[6].Name, cols[7].Name}},
		{ID: "F", Table: "t", Blocks: []int{3, 2, 1}, Columns: []string{cols[2].Name}}, // unsorted on purpose
	}
	return qs
}

func runMode(t *testing.T, e *Engine, qs []*Query, sharing bool) map[string][]capturedRow {
	t.Helper()
	e.SetSharing(sharing)
	e.Reset()
	var mu sync.Mutex
	sink := make(map[string][]capturedRow)
	emitter := captureEmitter(&mu, sink)

	var wg sync.WaitGroup
	for _, q := range qs {
		wg.Add(1)
		go func(q *Query) {
			defer wg.Done()
			if _, err := e.Submit(context.Background(), q, 0, emitter); err != nil {
				t.Errorf("submit %s: %v", q.ID, err)
			}
		}(q)
	}
	wg.Wait()
	e.WaitForDone(len(qs))
	return sink
}

// TestSharedEqualsSoloRowByRow is the core correctness contract (req 7):
// shared concurrent execution must emit exactly the same rows, in exactly the
// same order, as fully independent execution.
func TestSharedEqualsSoloRowByRow(t *testing.T) {
	dir := t.TempDir()
	genTestTable(t, dir, 20000, 5000)
	e := New(8)
	if err := e.RegisterTable("t", dir); err != nil {
		t.Fatal(err)
	}
	schema := storage.DefaultSchema()
	qs := buildDiverseQueries(schema)

	// Normalize F's blocks to ascending for a fair ordered comparison; the
	// engine requires sorted blocks, so sort a dedicated copy for both runs.
	for _, q := range qs {
		sortBlocksAsc(q.Blocks)
	}

	solo := runMode(t, e, qs, false)
	shared := runMode(t, e, qs, true)

	if len(solo) != len(shared) {
		t.Fatalf("query set differs: solo=%d shared=%d", len(solo), len(shared))
	}
	for id, soloRows := range solo {
		sharedRows, ok := shared[id]
		if !ok {
			t.Fatalf("query %s missing from shared run", id)
		}
		if !reflect.DeepEqual(soloRows, sharedRows) {
			t.Fatalf("query %s row mismatch: solo=%d rows shared=%d rows", id, len(soloRows), len(sharedRows))
		}
		// Requirement 4: emitted positions must be ascending block then row.
		for i := 1; i < len(sharedRows); i++ {
			prev, cur := sharedRows[i-1], sharedRows[i]
			if cur.block < prev.block || (cur.block == prev.block && cur.row <= prev.row) {
				t.Fatalf("query %s order violation at %d: (%d,%d) after (%d,%d)",
					id, i, cur.block, cur.row, prev.block, prev.row)
			}
		}
	}
}

// TestSharingToggleChangesPhysicalReads verifies requirement 8: turning
// sharing off makes every query do its own physical read; turning it on
// coalesces them.
func TestSharingToggleChangesPhysicalReads(t *testing.T) {
	dir := t.TempDir()
	genTestTable(t, dir, 10000, 5000)
	e := New(8)
	if err := e.RegisterTable("t", dir); err != nil {
		t.Fatal(err)
	}
	schema := storage.DefaultSchema()
	qs := []*Query{
		{ID: "x1", Table: "t", Blocks: []int{0, 1}, Columns: []string{schema.Columns[2].Name}},
		{ID: "x2", Table: "t", Blocks: []int{0, 1}, Columns: []string{schema.Columns[2].Name}},
		{ID: "x3", Table: "t", Blocks: []int{0, 1}, Columns: []string{schema.Columns[2].Name}},
	}

	solo := runMode(t, e, qs, false)
	soloReads := e.Stats().PhysicalReads.Load()
	shared := runMode(t, e, qs, true)
	sharedReads := e.Stats().PhysicalReads.Load()

	if soloReads <= sharedReads {
		t.Fatalf("expected solo reads (%d) > shared reads (%d)", soloReads, sharedReads)
	}
	// All three queries must still return identical data.
	if !reflect.DeepEqual(solo["x1"], shared["x1"]) ||
		!reflect.DeepEqual(solo["x2"], shared["x2"]) ||
		!reflect.DeepEqual(solo["x3"], shared["x3"]) {
		t.Fatal("row content differs between modes for identical queries")
	}
	// Three identical queries over two blocks: solo should read 3x, shared
	// should coalesce toward one read per block.
	if sharedReads >= soloReads/2 {
		t.Fatalf("sharing did not coalesce enough: shared=%d solo=%d", sharedReads, soloReads)
	}
}

func sortBlocksAsc(b []int) {
	for i := 1; i < len(b); i++ {
		for j := i; j > 0 && b[j-1] > b[j]; j-- {
			b[j-1], b[j] = b[j], b[j-1]
		}
	}
}

// TestColumnUnionRead verifies requirement 3: when queries sharing a block
// need different columns, the physical read covers only their union, and a
// column nobody requests is never read.
func TestColumnUnionRead(t *testing.T) {
	dir := t.TempDir()
	genTestTable(t, dir, 5000, 5000)
	e := New(4)
	if err := e.RegisterTable("t", dir); err != nil {
		t.Fatal(err)
	}
	tbl, _ := e.Table("t")
	schema := storage.DefaultSchema()

	// Two queries on block 0: one needs col 0, another needs col 2.
	q1 := &Query{ID: "u1", Table: "t", Blocks: []int{0}, Columns: []string{schema.Columns[0].Name}}
	q2 := &Query{ID: "u2", Table: "t", Blocks: []int{0}, Columns: []string{schema.Columns[2].Name}}

	// Deterministic two-phase setup. A holder query blocks inside its emitter
	// (after acquiring block 0 but before releasing it), so the block stays
	// resident with refs>=1 for the whole test — no transient eviction window.
	gate := make(chan struct{})
	hold := &Query{ID: "hold", Table: "t", Blocks: []int{0}, Columns: []string{schema.Columns[0].Name}}
	holdCtx, holdCancel := context.WithCancel(context.Background())
	defer holdCancel()

	e.SetSharing(true)
	e.Reset()

	// Phase 1: establish a resident block that never gets released.
	holdEmitter := func(_ *Query, _, _ int, _ Row) { <-gate }
	if _, err := e.Submit(holdCtx, hold, 0, holdEmitter); err != nil {
		t.Fatal(err)
	}
	deadline := time.Now().Add(5 * time.Second)
	for {
		tbl.mu.Lock()
		bs := tbl.blocks[0]
		tbl.mu.Unlock()
		if bs != nil {
			bs.mu.Lock()
			refs, phase := bs.refs, bs.phase
			bs.mu.Unlock()
			if refs >= 1 && phase == blockReady {
				break
			}
		}
		if time.Now().After(deadline) {
			close(gate)
			t.Fatal("holder never established a resident block")
		}
		time.Sleep(2 * time.Millisecond)
	}

	// Phase 2: run the two union-column queries and let them finish. The
	// holder keeps block 0 resident, so inspection afterward is deterministic.
	var mu sync.Mutex
	sink := map[string][]capturedRow{}
	emitter := captureEmitter(&mu, sink)
	var wg sync.WaitGroup
	for _, q := range []*Query{q1, q2} {
		wg.Add(1)
		go func(q *Query) {
			defer wg.Done()
			if _, err := e.Submit(context.Background(), q, 0, emitter); err != nil {
				t.Errorf("submit %s: %v", q.ID, err)
			}
		}(q)
	}
	wg.Wait()
	e.WaitForDone(2)

	// Block 0 is still resident thanks to the holder; inspect its column set.
	tbl.mu.Lock()
	bs := tbl.blocks[0]
	tbl.mu.Unlock()
	bs.mu.Lock()
	loaded := make(map[int]bool, len(bs.loaded))
	for c := range bs.loaded {
		loaded[c] = true
	}
	served, refs := bs.served, bs.refs
	bs.mu.Unlock()

	if !loaded[0] || !loaded[2] {
		close(gate)
		t.Fatalf("union columns not resident: %v", loaded)
	}
	for ci := range schema.Columns {
		if ci != 0 && ci != 2 && loaded[ci] {
			close(gate)
			t.Fatalf("unrequested column %d was read into the shared block", ci)
		}
	}
	if served < 2 {
		close(gate)
		t.Fatalf("block served=%d, expected at least 2 queries", served)
	}
	if refs < 1 {
		close(gate)
		t.Fatalf("holder refs=%d, block should still be pinned", refs)
	}

	// Release the holder and let it finish cleanly.
	close(gate)
	e.WaitForDone(3)
}

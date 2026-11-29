package workload

import (
	"testing"
	"time"

	"sharedscan/engine"
	"sharedscan/storage"
)

func TestGenerateDeterministic(t *testing.T) {
	cfg := Config{
		Seed: 123, NumQueries: 50, NumBlocks: 40,
		Schema: storage.DefaultSchema(), Table: "t",
		MinBlockSpan: 1, MaxBlockSpan: 10, MinColumns: 1, MaxColumns: 7,
		MaxFilters: 3, SlowFilterFraction: 0.2, SlowFilterMicros: 5,
		SubmitMinMs: 1, SubmitMaxMs: 50,
		CancelFraction: 0.3, CancelMinMs: 10, CancelMaxMs: 200,
	}
	a, err := Generate(cfg)
	if err != nil {
		t.Fatal(err)
	}
	b, err := Generate(cfg)
	if err != nil {
		t.Fatal(err)
	}
	if len(a) != 50 || len(b) != 50 {
		t.Fatalf("len=%d/%d", len(a), len(b))
	}
	for i := range a {
		qa, qb := a[i].Query, b[i].Query
		if qa.ID != qb.ID || len(qa.Blocks) != len(qb.Blocks) || len(qa.Columns) != len(qb.Columns) {
			t.Fatalf("query %d shape differs", i)
		}
		for j := range qa.Blocks {
			if qa.Blocks[j] != qb.Blocks[j] {
				t.Fatalf("query %d block %d differs", i, j)
			}
		}
		for j := range qa.Columns {
			if qa.Columns[j] != qb.Columns[j] {
				t.Fatalf("query %d column %d differs", i, j)
			}
		}
		if len(qa.Filters) != len(qb.Filters) {
			t.Fatalf("query %d filter count differs", i)
		}
		if a[i].Delay != b[i].Delay || a[i].CancelAfter != b[i].CancelAfter || a[i].WillCancel != b[i].WillCancel {
			t.Fatalf("query %d schedule differs", i)
		}
	}
}

func TestGenerateInvariants(t *testing.T) {
	schema := storage.DefaultSchema()
	cfg := Config{
		Seed: 1, NumQueries: 200, NumBlocks: 30, Schema: schema, Table: "t",
		MinBlockSpan: 2, MaxBlockSpan: 8, MinColumns: 1, MaxColumns: 6, MaxFilters: 2,
	}
	specs, err := Generate(cfg)
	if err != nil {
		t.Fatal(err)
	}
	for _, s := range specs {
		q := s.Query
		if len(q.Blocks) < 2 || len(q.Blocks) > 8 {
			t.Fatalf("%s span %d out of bounds", q.ID, len(q.Blocks))
		}
		// Blocks must be sorted ascending and contiguous.
		for j := 1; j < len(q.Blocks); j++ {
			if q.Blocks[j] != q.Blocks[j-1]+1 {
				t.Fatalf("%s blocks not contiguous/sorted", q.ID)
			}
		}
		if q.Blocks[0] < 0 || q.Blocks[len(q.Blocks)-1] >= 30 {
			t.Fatalf("%s block range out of table", q.ID)
		}
		if len(q.Columns) < 1 || len(q.Columns) > 6 {
			t.Fatalf("%s column count %d", q.ID, len(q.Columns))
		}
		// Columns kept in schema order, no duplicates.
		seen := map[string]bool{}
		prevIdx := -1
		for _, name := range q.Columns {
			ci := schema.Index(name)
			if ci <= prevIdx {
				t.Fatalf("%s columns not schema-ordered", q.ID)
			}
			prevIdx = ci
			if seen[name] {
				t.Fatalf("%s duplicate column %s", q.ID, name)
			}
			seen[name] = true
		}
		for _, f := range q.Filters {
			if schema.Index(f.Col) < 0 {
				t.Fatalf("%s filter on unknown column %s", q.ID, f.Col)
			}
			switch f.Op {
			case engine.OpEq, engine.OpNe, engine.OpLt, engine.OpLe, engine.OpGt, engine.OpGe:
			default:
				t.Fatalf("%s bad op %s", q.ID, f.Op)
			}
		}
		if s.Delay < time.Duration(cfg.SubmitMinMs)*time.Millisecond {
			t.Fatalf("%s delay below minimum", q.ID)
		}
	}
}

func TestRNGDistribution(t *testing.T) {
	r := NewRNG(2026)
	const buckets = 10
	counts := make([]int, buckets)
	const n = 100000
	for i := 0; i < n; i++ {
		counts[r.Intn(buckets)]++
	}
	// Each bucket should be within ±15% of the uniform expectation.
	want := n / buckets
	for b, c := range counts {
		dev := float64(c-want) / float64(want)
		if dev > 0.15 || dev < -0.15 {
			t.Fatalf("bucket %d count %d deviates %.2f from uniform", b, c, dev)
		}
	}
	// Determinism of the stream.
	r1, r2 := NewRNG(777), NewRNG(777)
	for i := 0; i < 100; i++ {
		if r1.Uint64() != r2.Uint64() {
			t.Fatal("same seed produced different streams")
		}
	}
}

package engine

import (
	"context"
	"fmt"
	"sync"
	"testing"
	"time"

	"sharedscan/storage"
)

// TestSharedScanHighConcurrency hammers one small table with many queries
// that request different column subsets and block ranges, forcing repeated
// supplemental column loads and evictions concurrently. Run with -race.
func TestSharedScanHighConcurrency(t *testing.T) {
	dir := t.TempDir()
	genTestTable(t, dir, 30000, 3000) // 10 blocks
	e := New(8)
	if err := e.RegisterTable("t", dir); err != nil {
		t.Fatal(err)
	}
	schema := storage.DefaultSchema()
	allCols := make([]string, len(schema.Columns))
	for i, c := range schema.Columns {
		allCols[i] = c.Name
	}

	const n = 80
	var wg sync.WaitGroup
	for i := 0; i < n; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			// Distinct column subsets so supplemental loads are common.
			ncol := 1 + (i % len(allCols))
			cols := append([]string(nil), allCols[:ncol]...)
			lo := i % 8
			hi := lo + 1 + (i % 3)
			if hi > 10 {
				hi = 10
			}
			blocks := make([]int, 0, hi-lo)
			for b := lo; b < hi; b++ {
				blocks = append(blocks, b)
			}
			q := &Query{
				ID:      fmt.Sprintf("hc%d", i),
				Table:   "t",
				Blocks:  blocks,
				Columns: cols,
			}
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			if i%6 == 0 {
				go func() { time.Sleep(time.Duration(i%5) * time.Millisecond); cancel() }()
			}
			if _, err := e.Submit(ctx, q, 0, nil); err != nil {
				t.Errorf("submit %d: %v", i, err)
			}
		}(i)
	}
	wg.Wait()
	e.WaitForDone(n)

	// Every block that was used should either be evicted (empty) or have
	// balanced refs; assert no references leaked.
	for _, tbl := range []string{"t"} {
		tab, err := e.Table(tbl)
		if err != nil {
			t.Fatal(err)
		}
		tab.mu.Lock()
		for idx, bs := range tab.blocks {
			bs.mu.Lock()
			if bs.refs != 0 {
				t.Errorf("block %d leaked refs=%d", idx, bs.refs)
			}
			bs.mu.Unlock()
		}
		tab.mu.Unlock()
	}
}

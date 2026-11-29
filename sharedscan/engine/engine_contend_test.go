package engine

import (
	"context"
	"runtime"
	"sync"
	"testing"
	"time"

	"sharedscan/storage"
)

func TestSharedScanContended(t *testing.T) {
	dir := t.TempDir()
	genTestTable(t, dir, 40000, 5000) // 8 blocks
	e := New(4)
	if err := e.RegisterTable("t", dir); err != nil {
		t.Fatal(err)
	}
	schema := storage.DefaultSchema()
	cols := []string{schema.Columns[0].Name, schema.Columns[2].Name, schema.Columns[3].Name}

	const n = 24
	var wg sync.WaitGroup
	timeout := time.After(15 * time.Second)
	finished := make(chan struct{}, n)

	for i := 0; i < n; i++ {
		wg.Add(1)
		q := &Query{
			ID:      "q",
			Table:   "t",
			Blocks:  []int{0, 1, 2, 3, 4, 5, 6, 7},
			Columns: cols,
		}
		if i%5 == 0 {
			q.Filters = []Filter{{Col: "temperature", Op: OpGt, FltVal: 10, Slow: 2 * time.Microsecond}}
			q.SlowFilter = true
		}
		ctx, cancel := context.WithCancel(context.Background())
		if i%7 == 0 {
			go func(c context.CancelFunc) { time.Sleep(5 * time.Millisecond); c() }(cancel)
		} else {
			defer cancel()
		}
		go func() {
			defer wg.Done()
			_, _ = e.Submit(ctx, q, 0, nil)
		}()
		go func() { e.WaitForDone(1); finished <- struct{}{} }()
	}

	got := 0
	for got < n {
		select {
		case <-finished:
			got++
		case <-timeout:
			buf := make([]byte, 1<<20)
			m := runtime.Stack(buf, true)
			t.Fatalf("TIMEOUT after %d/%d — goroutine dump:\n%s", got, n, buf[:m])
		}
	}
	wg.Wait()
}

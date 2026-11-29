package engine

import (
	"context"
	"runtime"
	"testing"
	"time"

	"sharedscan/storage"
)

func genTestTable(t *testing.T, dir string, rows, blockRows int) *storage.Manifest {
	t.Helper()
	m, err := storage.Generate(storage.GenConfig{
		Dir: dir, TotalRows: rows, RowsPerBlock: blockRows,
		Seed: 1, Schema: storage.DefaultSchema(),
	})
	if err != nil {
		t.Fatalf("generate: %v", err)
	}
	return m
}

func TestSharedScanMini(t *testing.T) {
	dir := t.TempDir()
	genTestTable(t, dir, 20000, 5000)
	e := New(4)
	if err := e.RegisterTable("t", dir); err != nil {
		t.Fatal(err)
	}
	schema := storage.DefaultSchema()
	cols := []string{schema.Columns[0].Name, schema.Columns[2].Name}

	done := make(chan error, 8)
	for i := 0; i < 6; i++ {
		q := &Query{
			ID:      "q" + string(rune('a'+i)),
			Table:   "t",
			Blocks:  []int{0, 1, 2, 3},
			Columns: cols,
		}
		go func() {
			_, err := e.Submit(context.Background(), q, 0, nil)
			if err != nil {
				done <- err
				return
			}
			done <- nil
		}()
	}

	timeout := time.After(5 * time.Second)
	for i := 0; i < 6; i++ {
		select {
		case err := <-done:
			if err != nil {
				t.Fatalf("query %d: %v", i, err)
			}
		case <-timeout:
			buf := make([]byte, 1<<20)
			n := runtime.Stack(buf, true)
			t.Fatalf("TIMEOUT — goroutine dump:\n%s", buf[:n])
		}
	}
	e.WaitForDone(6)
}

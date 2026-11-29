package harness

import (
	"runtime"
	"testing"
	"time"

	"sharedscan/engine"
	"sharedscan/storage"
	"sharedscan/workload"
)

func TestHarnessSmoke(t *testing.T) {
	dir := t.TempDir()
	_, err := storage.Generate(storage.GenConfig{
		Dir: dir, TotalRows: 400000, RowsPerBlock: 50000,
		Seed: 20261130, Schema: storage.DefaultSchema(),
	})
	if err != nil {
		t.Fatal(err)
	}
	eng := engine.New(4)
	if err := eng.RegisterTable("sensor_history", dir); err != nil {
		t.Fatal(err)
	}
	tbl, _ := eng.Table("sensor_history")

	specs, err := workload.Generate(workload.Config{
		Seed: 42, NumQueries: 24, NumBlocks: tbl.Manifest().NumBlocks(),
		Schema: storage.DefaultSchema(), Table: "sensor_history",
		MinBlockSpan: 1, MaxBlockSpan: 6, MinColumns: 2, MaxColumns: 5, MaxFilters: 2,
		SlowFilterFraction: 0.15, SlowFilterMicros: 2,
		SubmitMinMs: 5, SubmitMaxMs: 40,
		CancelFraction: 0.2, CancelMinMs: 20, CancelMaxMs: 300,
	})
	if err != nil {
		t.Fatal(err)
	}

	done := make(chan struct{})
	var rep *RoundReport
	go func() {
		rep, err = Run(eng, specs, RunConfig{Mode: ModeSharedConcurrent})
		close(done)
	}()

	select {
	case <-done:
	case <-time.After(20 * time.Second):
		buf := make([]byte, 1<<20)
		n := runtime.Stack(buf, true)
		t.Fatalf("HARNESS HANG — goroutines:\n%s", buf[:n])
	}
	if err != nil {
		t.Fatal(err)
	}
	t.Logf("shared round: finished=%d canceled=%d failed=%d physical=%d logical=%d",
		rep.Finished, rep.Canceled, rep.Failed, rep.PhysicalBytes, rep.LogicalBytes)
}

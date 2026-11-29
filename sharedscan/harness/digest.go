// Package harness drives deterministic workloads through the engine in
// different modes, collects per-query result digests and timing, and compares
// shared execution against fully solo execution.
package harness

import (
	"context"
	"encoding/binary"
	"hash/fnv"
	"math"
	"sync"
	"time"

	"sharedscan/engine"
)

func floatToBits(v float64) uint64 { return math.Float64bits(v) }

// QueryDigest is the compact fingerprint of one query's emitted result set.
// Because rows are emitted in deterministic order (block then row index), a
// rolling hash plus a row count is an exact row-by-row equality witness:
// equal count and hash means identical ordered rows for these fixed-width
// values, and the harness additionally re-checks prefixes on cancellation.
type QueryDigest struct {
	QueryID string
	Rows    int64
	Hash    uint64
}

// digestState accumulates one query's rolling hash without retaining rows.
type digestState struct {
	mu   sync.Mutex
	h    uint64
	rows int64
}

func newDigestState() *digestState {
	return &digestState{h: fnv.New64a().Sum64()}
}

// fold mixes one materialized row, in query column order, into the hash.
func (d *digestState) fold(q *engine.Query, row engine.Row) {
	d.mu.Lock()
	defer d.mu.Unlock()
	var buf [8]byte
	h := d.h
	for _, name := range q.Columns {
		if v, ok := row.Ints[name]; ok {
			binary.LittleEndian.PutUint64(buf[:], uint64(v))
		} else if v, ok := row.Floats[name]; ok {
			binary.LittleEndian.PutUint64(buf[:], floatToBits(v))
		} else {
			// Column absent from this row type; fold a fixed marker.
			binary.LittleEndian.PutUint64(buf[:], 0xdeadbeefdeadbeef)
		}
		for _, b := range buf {
			h ^= uint64(b)
			h *= 0x100000001b3
		}
	}
	d.h = h
	d.rows++
}

func (d *digestState) snapshot() QueryDigest {
	d.mu.Lock()
	defer d.mu.Unlock()
	return QueryDigest{Rows: d.rows, Hash: d.h}
}

// QueryResult pairs a digest with the runner's final timing snapshot.
type QueryResult struct {
	Digest       QueryDigest
	Status       string
	ElapsedMs    int64
	TotalMs      int64
	WaitForFirst int64
	EstimatedMs  int64
	BlocksTotal  int
	BlocksDone   int
	FromCache    int
	FromDisk     int
	RowsEmitted  int64
	Err          string
}

// RoundReport is everything measured in one execution mode.
type RoundReport struct {
	Mode            string
	Sharing         bool
	Concurrent      bool
	WallTime        time.Duration
	LogicalBytes    int64
	PhysicalBytes   int64
	PhysicalReads   int64
	BlocksServed    int64
	Results         map[string]QueryResult
	Digests         map[string]QueryDigest
	MaxWaitForFirst time.Duration
	MaxTotalLatency time.Duration
	Submitted       int
	Finished        int
	Canceled        int
	Failed          int
}

// Estimator predicts solo wall time from logical bytes using a calibrated
// per-byte throughput measured on an idle disk.
type Estimator struct {
	bytesPerSecond float64
	// fixedCost covers per-query overhead unrelated to bytes.
	fixedCost time.Duration
}

// Calibrate times a dedicated scan to derive throughput. It temporarily
// disables sharing so the measurement reflects raw solo I/O.
func Calibrate(e *engine.Engine, tableName string, sampleBlocks []int) (*Estimator, error) {
	t, err := e.Table(tableName)
	if err != nil {
		return nil, err
	}
	allCols := make([]string, len(t.Manifest().Schema.Columns))
	for i, c := range t.Manifest().Schema.Columns {
		allCols[i] = c.Name
	}
	q := &engine.Query{
		ID:      "calibration",
		Table:   tableName,
		Blocks:  sampleBlocks,
		Columns: allCols,
	}

	prevSharing := e.Sharing()
	e.SetSharing(false)
	defer e.SetSharing(prevSharing)
	e.Reset()

	ctx := context.Background()
	var logical int64
	start := time.Now()
	r, err := e.Submit(ctx, q, 0, nil)
	if err != nil {
		return nil, err
	}
	e.WaitForDone(1)
	elapsed := time.Since(start)
	logical = e.Stats().LogicalReadBytes.Load()
	_ = r
	if elapsed <= 0 || logical <= 0 {
		return &Estimator{bytesPerSecond: 1, fixedCost: time.Millisecond}, nil
	}
	return &Estimator{
		bytesPerSecond: float64(logical) / elapsed.Seconds(),
		fixedCost:      2 * time.Millisecond,
	}, nil
}

// Estimate returns the predicted solo duration for a logical byte volume.
func (es *Estimator) Estimate(logicalBytes int64) time.Duration {
	if es == nil || es.bytesPerSecond <= 0 {
		return 0
	}
	secs := float64(logicalBytes) / es.bytesPerSecond
	return es.fixedCost + time.Duration(secs*float64(time.Second))
}

// LogicalBytes computes what a query would read alone from table metadata.
func LogicalBytes(t *engine.Table, q *engine.Query) int64 {
	schema := t.Manifest().Schema
	width := 0
	for _, name := range q.Columns {
		ci := schema.Index(name)
		if ci < 0 {
			return 0
		}
		width += schema.Columns[ci].Width()
	}
	var n int64
	for _, b := range q.Blocks {
		n += int64(32 + t.Manifest().BlockRows(b)*width)
	}
	return n
}

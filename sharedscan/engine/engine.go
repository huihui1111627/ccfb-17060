// Package engine implements the shared-scan execution layer.
//
// Multiple concurrent queries over the same table are coalesced at block
// granularity: when a query needs a block that another query is already
// loading, it joins the in-flight read instead of issuing its own. Loaded
// blocks stay resident while queries still reference them, and each query
// keeps its own ordered processing loop so neither ordering nor filters are
// shared between queries.
package engine

import (
	"context"
	"fmt"
	"sync"
	"sync/atomic"
	"time"

	"sharedscan/storage"
)

// Op is a filter comparison operator.
type Op string

const (
	OpEq Op = "eq"
	OpLt Op = "lt"
	OpGt Op = "gt"
	OpLe Op = "le"
	OpGe Op = "ge"
	OpNe Op = "ne"
)

// Filter is one query-local predicate. Filters are never shared: every query
// evaluates its own against its own processing loop.
type Filter struct {
	Col    string
	Op     Op
	IntVal int64
	FltVal float64
	// Slow, when > 0, makes evaluation sleep for this duration per row. It
	// simulates an expensive predicate and must not slow other queries in
	// the same shared scan.
	Slow time.Duration
}

// Query describes one scan request: a contiguous block range, a set of
// columns, and query-local filters.
type Query struct {
	ID      string
	Table   string
	Blocks  []int // sorted ascending
	Columns []string
	Filters []Filter
	// SlowFilter marks this query as carrying a deliberately slow predicate.
	SlowFilter bool
	// RowLimit, when > 0, stops the scan after this many rows are emitted.
	// It exists so the test harness can reproduce the exact prefix of a query
	// that was canceled partway through.
	RowLimit int64
}

// Row is one emitted result row, materialized in query column order.
type Row struct {
	Ints   map[string]int64
	Floats map[string]float64
}

// EmitFunc receives result rows in deterministic order: ascending block
// index, then ascending row index within each block.
type EmitFunc func(q *Query, blockIdx, rowIdx int, row Row)

// Stats are engine-wide counters, safe for concurrent reads.
type Stats struct {
	LogicalReadBytes  atomic.Int64
	PhysicalReadBytes atomic.Int64
	PhysicalReads     atomic.Int64
	BlocksLoaded      atomic.Int64
	BlocksServed      atomic.Int64
}

// Engine owns tables and their block-sharing state.
type Engine struct {
	mu      sync.Mutex
	tables  map[string]*Table
	runners map[int]*Runner
	sharing atomic.Bool
	stats   Stats
	ioSem   chan struct{} // bounds concurrent physical reads

	// gate optionally models a bandwidth-limited physical disk so I/O
	// contention is visible even when the OS page cache holds the table.
	gate *DiskGate

	runnerSerial atomic.Int64
	runnersDone  atomic.Int64

	now func() time.Time
}

// New creates an engine. ioConcurrency bounds how many block reads hit the
// disk simultaneously; non-positive values default to 4.
func New(ioConcurrency int) *Engine {
	if ioConcurrency <= 0 {
		ioConcurrency = 4
	}
	e := &Engine{
		tables:  make(map[string]*Table),
		runners: make(map[int]*Runner),
		ioSem:   make(chan struct{}, ioConcurrency),
		gate:    NewDiskGate(0),
		now:     time.Now,
	}
	e.sharing.Store(true)
	return e
}

// SetDiskGate installs (or clears) a bandwidth-modeling disk gate. Passing a
// disabled gate restores unmodeled I/O.
func (e *Engine) SetDiskGate(g *DiskGate) {
	if g == nil {
		g = NewDiskGate(0)
	}
	e.gate = g
}

// Stats exposes engine counters.
func (e *Engine) Stats() *Stats { return &e.stats }

// SetSharing turns block sharing on or off globally. With sharing off every
// query performs its own physical reads, which is the comparison baseline.
func (e *Engine) SetSharing(on bool) { e.sharing.Store(on) }

// Sharing reports the current mode.
func (e *Engine) Sharing() bool { return e.sharing.Load() }

// RegisterTable opens a table directory and makes it available for queries.
func (e *Engine) RegisterTable(name, dir string) error {
	m, err := storage.OpenManifest(dir)
	if err != nil {
		return err
	}
	t := &Table{
		name:     name,
		dir:      dir,
		manifest: m,
		blocks:   make(map[int]*blockState),
		engine:   e,
	}
	e.mu.Lock()
	e.tables[name] = t
	e.mu.Unlock()
	return nil
}

// Table returns a registered table.
func (e *Engine) Table(name string) (*Table, error) {
	e.mu.Lock()
	defer e.mu.Unlock()
	t, ok := e.tables[name]
	if !ok {
		return nil, fmt.Errorf("unknown table %q", name)
	}
	return t, nil
}

// Manifest exposes the table's on-disk metadata.
func (t *Table) Manifest() *storage.Manifest { return t.manifest }

// Table is one open historical table.
type Table struct {
	name     string
	dir      string
	manifest *storage.Manifest
	engine   *Engine

	mu     sync.Mutex
	blocks map[int]*blockState
}

// blockPhase tracks the lifecycle of a shared block.
type blockPhase uint8

const (
	blockEmpty blockPhase = iota
	blockLoading
	blockReady
)

// blockState is the per-block coordination point for all queries sharing it.
type blockState struct {
	idx int

	mu      sync.Mutex
	phase   blockPhase
	loaded  map[int]bool // schema column indexes currently resident
	data    *storage.BlockData
	refs    int
	waiters map[*waiter]struct{}
	served  int // total query hand-offs since creation
	// loadCount counts physical loads (initial + supplemental column reads).
	loadCount int
	// lastServed holds recent consumer serials for the dashboard.
	lastServed []int
}

func newBlockState(idx int) *blockState {
	return &blockState{
		idx:        idx,
		phase:      blockEmpty,
		loaded:     make(map[int]bool),
		waiters:    make(map[*waiter]struct{}),
		lastServed: make([]int, 0, 8),
	}
}

func (bs *blockState) recordServed(qSerial int) {
	bs.served++
	bs.lastServed = append(bs.lastServed, qSerial)
	if len(bs.lastServed) > 8 {
		bs.lastServed = bs.lastServed[len(bs.lastServed)-8:]
	}
}

// logicalBytes is what one query alone would read for these columns of one
// block: the header plus each requested column region.
func (t *Table) logicalBytes(blockIdx int, colIdxs []int) int64 {
	rows := t.manifest.BlockRows(blockIdx)
	n := int64(storage.HeaderSize())
	for _, ci := range colIdxs {
		n += int64(rows * t.manifest.Schema.Columns[ci].Width())
	}
	return n
}

// acquire hands the caller block data containing at least the requested
// columns. When sharing is enabled it joins an in-flight read or serves from
// the resident copy; otherwise it performs a dedicated physical read. The
// bool is true when this hand-off came from a resident shared copy (no new
// physical read was charged to this query). The returned release must be
// called once when the caller finishes with data.
func (t *Table) acquire(ctx context.Context, blockIdx, qSerial int, colIdxs []int) (*storage.BlockData, func(), bool, error) {
	eng := t.engine
	eng.stats.LogicalReadBytes.Add(t.logicalBytes(blockIdx, colIdxs))

	if !eng.sharing.Load() {
		data, rel, err := t.acquireSolo(ctx, blockIdx, colIdxs)
		return data, rel, false, err
	}
	return t.acquireShared(ctx, blockIdx, qSerial, colIdxs)
}

// acquireSolo performs an isolated physical read with no shared state.
func (t *Table) acquireSolo(ctx context.Context, blockIdx int, colIdxs []int) (*storage.BlockData, func(), error) {
	eng := t.engine
	if err := eng.acquireIOWorker(ctx); err != nil {
		return nil, nil, err
	}
	data, n, err := storage.ReadBlockColumnRegions(t.dir, t.manifest, blockIdx, colIdxs)
	eng.releaseIOWorker()
	if err != nil {
		return nil, nil, err
	}
	eng.gate.charge(n)
	eng.stats.PhysicalReadBytes.Add(int64(n))
	eng.stats.PhysicalReads.Add(1)
	eng.stats.BlocksLoaded.Add(1)
	eng.stats.BlocksServed.Add(1)
	release := func() {}
	return data, release, nil
}

// acquireIOWorker blocks until an I/O worker slot is free. It is cancellable
// via ctx so a query canceled while queued does not hold up the disk.
func (e *Engine) acquireIOWorker(ctx context.Context) error {
	select {
	case e.ioSem <- struct{}{}:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

// releaseIOWorker returns an I/O worker slot.
func (e *Engine) releaseIOWorker() {
	<-e.ioSem
}

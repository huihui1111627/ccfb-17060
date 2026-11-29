package engine

import (
	"context"
	"sync"
	"time"

	"sharedscan/storage"
)

// QueryStatus is the lifecycle state of a submitted query.
type QueryStatus string

const (
	StatusQueued   QueryStatus = "queued"
	StatusRunning  QueryStatus = "running"
	StatusFinished QueryStatus = "finished"
	StatusCanceled QueryStatus = "canceled"
	StatusFailed   QueryStatus = "failed"
)

// Runner holds all runtime and bookkeeping state for one query. It is the
// unit shown on the dashboard and compared between shared and solo runs.
type Runner struct {
	Query  *Query
	Serial int

	mu sync.Mutex

	status       QueryStatus
	blocksTotal  int
	blocksDone   int
	currentBlock int
	rowsEmitted  int64
	rowsScanned  int64

	submitTime time.Time
	startTime  time.Time
	endTime    time.Time

	// estimatedSolo is the calibrated wall-clock estimate if this query ran
	// alone on an idle disk.
	estimatedSolo time.Duration
	// waitForFirst is time from submit to first acquired block; bounded so
	// the report can show the worst scheduling wait under contention.
	waitForFirst time.Duration
	firstBlockAt time.Time

	// blocksShared counts blocks handed from a resident/in-flight shared
	// read vs. blocks this query itself pulled from disk.
	blocksFromCache  int
	blocksFromDisk   int
	blocksCanceledAt int

	lastErr string
}

func (r *Runner) snapshot() RunnerSnapshot {
	r.mu.Lock()
	defer r.mu.Unlock()
	s := RunnerSnapshot{
		ID:              r.Query.ID,
		Serial:          r.Serial,
		Table:           r.Query.Table,
		Status:          string(r.status),
		BlocksTotal:     r.blocksTotal,
		BlocksDone:      r.blocksDone,
		CurrentBlock:    r.currentBlock,
		RowsEmitted:     r.rowsEmitted,
		RowsScanned:     r.rowsScanned,
		EstimatedSoloMs: r.estimatedSolo.Milliseconds(),
		WaitForFirstMs:  r.waitForFirst.Milliseconds(),
		BlocksFromCache: r.blocksFromCache,
		BlocksFromDisk:  r.blocksFromDisk,
		SlowFilter:      r.Query.SlowFilter,
		Columns:         append([]string(nil), r.Query.Columns...),
		BlockRange:      blockRangeLabel(r.Query.Blocks),
		FilterCount:     len(r.Query.Filters),
	}
	if !r.submitTime.IsZero() {
		s.SubmitMs = r.submitTime.UnixMilli()
	}
	if !r.startTime.IsZero() {
		s.StartMs = r.startTime.UnixMilli()
	}
	switch r.status {
	case StatusFinished, StatusCanceled, StatusFailed:
		s.ElapsedMs = r.endTime.Sub(r.startTime).Milliseconds()
		s.TotalMs = r.endTime.Sub(r.submitTime).Milliseconds()
	default:
		now := time.Now()
		s.ElapsedMs = now.Sub(r.startTime).Milliseconds()
		s.TotalMs = now.Sub(r.submitTime).Milliseconds()
	}
	s.Err = r.lastErr
	return s
}

// RunnerSnapshot is the immutable dashboard view of one query.
type RunnerSnapshot struct {
	ID              string   `json:"id"`
	Serial          int      `json:"serial"`
	Table           string   `json:"table"`
	Status          string   `json:"status"`
	BlocksTotal     int      `json:"blocksTotal"`
	BlocksDone      int      `json:"blocksDone"`
	CurrentBlock    int      `json:"currentBlock"`
	RowsEmitted     int64    `json:"rowsEmitted"`
	RowsScanned     int64    `json:"rowsScanned"`
	EstimatedSoloMs int64    `json:"estimatedSoloMs"`
	ElapsedMs       int64    `json:"elapsedMs"`
	TotalMs         int64    `json:"totalMs"`
	WaitForFirstMs  int64    `json:"waitForFirstMs"`
	BlocksFromCache int      `json:"blocksFromCache"`
	BlocksFromDisk  int      `json:"blocksFromDisk"`
	SlowFilter      bool     `json:"slowFilter"`
	Columns         []string `json:"columns"`
	BlockRange      string   `json:"blockRange"`
	FilterCount     int      `json:"filterCount"`
	SubmitMs        int64    `json:"submitMs"`
	StartMs         int64    `json:"startMs"`
	Err             string   `json:"err,omitempty"`
}

func blockRangeLabel(blocks []int) string {
	if len(blocks) == 0 {
		return "-"
	}
	return formatRange(blocks[0], blocks[len(blocks)-1])
}

func formatRange(lo, hi int) string {
	if lo == hi {
		return intToStr(lo)
	}
	return intToStr(lo) + "–" + intToStr(hi)
}

func intToStr(v int) string {
	if v == 0 {
		return "0"
	}
	neg := v < 0
	if neg {
		v = -v
	}
	var b [20]byte
	i := len(b)
	for v > 0 {
		i--
		b[i] = byte('0' + v%10)
		v /= 10
	}
	if neg {
		i--
		b[i] = '-'
	}
	return string(b[i:])
}

// run executes one query. It processes blocks strictly in ascending order and
// rows ascending within each block, so emitted order is identical to a solo
// execution over the same blocks. Filters run in this query's own goroutine;
// a slow predicate delays only this query's next acquire, never the shared
// physical read or any other query.
func (e *Engine) run(ctx context.Context, r *Runner, emit EmitFunc) error {
	t, err := e.Table(r.Query.Table)
	if err != nil {
		return err
	}
	schema := t.manifest.Schema

	colIdxs := make([]int, 0, len(r.Query.Columns))
	for _, name := range r.Query.Columns {
		ci := schema.Index(name)
		if ci < 0 {
			return &unknownColumnError{col: name}
		}
		colIdxs = append(colIdxs, ci)
	}
	filters, err := compileFilters(schema, r.Query.Filters)
	if err != nil {
		return err
	}

	r.mu.Lock()
	r.status = StatusRunning
	r.startTime = e.now()
	r.blocksTotal = len(r.Query.Blocks)
	r.mu.Unlock()

	// Local running totals avoid touching the runner mutex per row; they are
	// published into the runner once per block.
	var totalScanned, totalEmitted int64

	for blockOrd, blockIdx := range r.Query.Blocks {
		if err := ctx.Err(); err != nil {
			return err
		}
		r.mu.Lock()
		r.currentBlock = blockIdx
		r.mu.Unlock()

		data, release, fromCache, err := t.acquire(ctx, blockIdx, r.Serial, colIdxs)
		if err != nil {
			if ctx.Err() != nil {
				return ctx.Err()
			}
			return err
		}

		r.mu.Lock()
		if r.firstBlockAt.IsZero() {
			r.firstBlockAt = e.now()
			r.waitForFirst = r.firstBlockAt.Sub(r.submitTime)
		}
		if fromCache {
			r.blocksFromCache++
		} else {
			r.blocksFromDisk++
		}
		r.mu.Unlock()

		// Filter and emit. This work is fully query-local. Per-row mutex
		// traffic would contend heavily across concurrent queries on large
		// blocks, so scan/emit counts are accumulated locally and folded into
		// the runner once per block.
		hitLimit := false
		var scanned, emittedDelta int64
		for rowIdx := 0; rowIdx < data.NumRows; rowIdx++ {
			scanned++
			if filters.keep(schema, data, rowIdx) {
				row := materializeRow(schema, r.Query.Columns, data, rowIdx)
				emittedDelta++
				if emit != nil {
					emit(r.Query, blockIdx, rowIdx, row)
				}
				// RowLimit is a global cap across all blocks; compare against
				// the running total including this block's local delta.
				if r.Query.RowLimit > 0 && totalEmitted+emittedDelta >= r.Query.RowLimit {
					hitLimit = true
					break
				}
			}
		}
		totalScanned += scanned
		totalEmitted += emittedDelta
		r.mu.Lock()
		r.rowsScanned = totalScanned
		r.rowsEmitted = totalEmitted
		r.mu.Unlock()
		release()
		if hitLimit {
			return nil
		}

		r.mu.Lock()
		r.blocksDone = blockOrd + 1
		r.blocksCanceledAt = blockOrd + 1
		r.mu.Unlock()
	}
	return nil
}

// unknownColumnError is returned when a query names a missing column.
type unknownColumnError struct{ col string }

func (e *unknownColumnError) Error() string { return "unknown column: " + e.col }

// compiledFilter binds a filter to its schema column index and type.
type compiledFilter struct {
	colIdx  int
	isFloat bool
	op      Op
	intVal  int64
	fltVal  float64
	slow    time.Duration
}

type compiledFilters []compiledFilter

func compileFilters(schema *storage.Schema, fs []Filter) (compiledFilters, error) {
	out := make(compiledFilters, 0, len(fs))
	for _, f := range fs {
		ci := schema.Index(f.Col)
		if ci < 0 {
			return nil, &unknownColumnError{col: f.Col}
		}
		out = append(out, compiledFilter{
			colIdx:  ci,
			isFloat: schema.Columns[ci].Type == storage.ColFloat,
			op:      f.Op,
			intVal:  f.IntVal,
			fltVal:  f.FltVal,
			slow:    f.Slow,
		})
	}
	return out, nil
}

// keep evaluates every predicate against one row. All predicates are ANDed.
func (cfs compiledFilters) keep(schema *storage.Schema, b *storage.BlockData, rowIdx int) bool {
	for _, f := range cfs {
		if f.slow > 0 {
			time.Sleep(f.slow)
		}
		var ok bool
		if f.isFloat {
			v := b.FltCols[f.colIdx][rowIdx]
			switch f.op {
			case OpEq:
				ok = v == f.fltVal
			case OpNe:
				ok = v != f.fltVal
			case OpLt:
				ok = v < f.fltVal
			case OpLe:
				ok = v <= f.fltVal
			case OpGt:
				ok = v > f.fltVal
			case OpGe:
				ok = v >= f.fltVal
			}
		} else {
			v := b.IntCols[f.colIdx][rowIdx]
			switch f.op {
			case OpEq:
				ok = v == f.intVal
			case OpNe:
				ok = v != f.intVal
			case OpLt:
				ok = v < f.intVal
			case OpLe:
				ok = v <= f.intVal
			case OpGt:
				ok = v > f.intVal
			case OpGe:
				ok = v >= f.intVal
			}
		}
		if !ok {
			return false
		}
	}
	return true
}

func materializeRow(schema *storage.Schema, cols []string, b *storage.BlockData, rowIdx int) Row {
	row := Row{
		Ints:   make(map[string]int64, len(cols)),
		Floats: make(map[string]float64, len(cols)),
	}
	for _, name := range cols {
		ci := schema.Index(name)
		switch schema.Columns[ci].Type {
		case storage.ColInt64:
			row.Ints[name] = b.IntCols[ci][rowIdx]
		case storage.ColFloat:
			row.Floats[name] = b.FltCols[ci][rowIdx]
		}
	}
	return row
}

// Submit registers a query and runs it in its own goroutine. The returned
// Runner is immediately available for dashboard snapshots.
func (e *Engine) Submit(ctx context.Context, q *Query, estSolo time.Duration, emit EmitFunc) (*Runner, error) {
	if len(q.Blocks) == 0 {
		return nil, errEmptyBlocks
	}
	t, err := e.Table(q.Table)
	if err != nil {
		return nil, err
	}
	// Validate columns up front so malformed queries fail synchronously.
	for _, name := range q.Columns {
		if t.manifest.Schema.Index(name) < 0 {
			return nil, &unknownColumnError{col: name}
		}
	}

	serial := int(e.runnerSerial.Add(1))
	r := &Runner{
		Query:         q,
		Serial:        serial,
		status:        StatusQueued,
		blocksTotal:   len(q.Blocks),
		currentBlock:  q.Blocks[0],
		estimatedSolo: estSolo,
		submitTime:    e.now(),
	}

	e.mu.Lock()
	e.runners[serial] = r
	e.mu.Unlock()

	go func() {
		err := e.run(ctx, r, emit)
		r.mu.Lock()
		r.endTime = e.now()
		switch {
		case err == nil:
			r.status = StatusFinished
		case ctx.Err() != nil:
			r.status = StatusCanceled
			r.lastErr = ctx.Err().Error()
		default:
			r.status = StatusFailed
			r.lastErr = err.Error()
		}
		r.mu.Unlock()
		e.runnersDone.Add(1)
	}()
	return r, nil
}

var errEmptyBlocks = &simpleError{"query must request at least one block"}

type simpleError struct{ s string }

func (e *simpleError) Error() string { return e.s }

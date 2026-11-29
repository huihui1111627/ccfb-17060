package harness

import (
	"context"
	"sort"
	"sync"
	"time"

	"sharedscan/engine"
	"sharedscan/workload"
)

// Mode selects how a workload round is executed.
type Mode int

const (
	// ModeSharedConcurrent: sharing on, all queries submitted concurrently
	// on the random schedule, with random cancellation.
	ModeSharedConcurrent Mode = iota
	// ModeSoloConcurrent: sharing off, same random submission schedule, no
	// cancellation. This is the "each query scans for itself" baseline under
	// the same arrival pattern.
	ModeSoloConcurrent
	// ModeSoloSequential: sharing off, one query at a time with no overlap.
	// Gives the true single-query solo duration and the contention-free wall.
	ModeSoloSequential
)

// RunConfig parameterizes one round.
type RunConfig struct {
	Mode      Mode
	Estimator *Estimator
}

// Run executes every spec through the engine and returns a full report.
// The engine is reset and its sharing flag configured before the round.
func Run(e *engine.Engine, specs []workload.Spec, cfg RunConfig) (*RoundReport, error) {
	concurrent := cfg.Mode != ModeSoloSequential
	sharing := cfg.Mode == ModeSharedConcurrent
	e.SetSharing(sharing)
	e.Reset()

	report := &RoundReport{
		Mode:       modeName(cfg.Mode),
		Sharing:    sharing,
		Concurrent: concurrent,
		Results:    make(map[string]QueryResult, len(specs)),
		Digests:    make(map[string]QueryDigest, len(specs)),
	}

	digests := make(map[string]*digestState, len(specs))
	for _, s := range specs {
		digests[s.Query.ID] = newDigestState()
	}

	emitFor := func(q *engine.Query) engine.EmitFunc {
		d := digests[q.ID]
		return func(q2 *engine.Query, _, _ int, row engine.Row) {
			d.fold(q2, row)
		}
	}

	wallStart := time.Now()
	if !concurrent {
		if err := runSequential(e, specs, digests, cfg, emitFor); err != nil {
			return nil, err
		}
	} else {
		if err := runConcurrent(e, specs, digests, cfg, emitFor); err != nil {
			return nil, err
		}
	}
	report.WallTime = time.Since(wallStart)

	// Collect per-query outcomes from the engine's runner bookkeeping.
	snap := e.Snapshot()
	for _, rs := range snap.Queries {
		d := digests[rs.ID].snapshot()
		d.QueryID = rs.ID
		report.Digests[rs.ID] = d
		res := QueryResult{
			Digest:       d,
			Status:       rs.Status,
			ElapsedMs:    rs.ElapsedMs,
			TotalMs:      rs.TotalMs,
			WaitForFirst: rs.WaitForFirstMs,
			EstimatedMs:  rs.EstimatedSoloMs,
			BlocksTotal:  rs.BlocksTotal,
			BlocksDone:   rs.BlocksDone,
			FromCache:    rs.BlocksFromCache,
			FromDisk:     rs.BlocksFromDisk,
			RowsEmitted:  rs.RowsEmitted,
			Err:          rs.Err,
		}
		report.Results[rs.ID] = res
		switch engine.QueryStatus(rs.Status) {
		case engine.StatusFinished:
			report.Finished++
		case engine.StatusCanceled:
			report.Canceled++
		case engine.StatusFailed:
			report.Failed++
		}
		report.Submitted++
		if w := time.Duration(rs.WaitForFirstMs) * time.Millisecond; w > report.MaxWaitForFirst {
			report.MaxWaitForFirst = w
		}
		if tl := time.Duration(rs.TotalMs) * time.Millisecond; tl > report.MaxTotalLatency {
			report.MaxTotalLatency = tl
		}
	}

	st := e.Stats()
	report.LogicalBytes = st.LogicalReadBytes.Load()
	report.PhysicalBytes = st.PhysicalReadBytes.Load()
	report.PhysicalReads = st.PhysicalReads.Load()
	report.BlocksServed = st.BlocksServed.Load()
	return report, nil
}

// estimateFor computes the predicted solo duration for one query.
func estimateFor(e *engine.Engine, q *engine.Query, est *Estimator) time.Duration {
	if est == nil {
		return 0
	}
	t, err := e.Table(q.Table)
	if err != nil {
		return 0
	}
	return est.Estimate(LogicalBytes(t, q))
}

func runConcurrent(e *engine.Engine, specs []workload.Spec, digests map[string]*digestState, cfg RunConfig, emitFor func(*engine.Query) engine.EmitFunc) error {
	var wg sync.WaitGroup
	cancels := make(map[string]context.CancelFunc)
	var cancelMu sync.Mutex

	// Per-query goroutine waits its random delay, then submits. In shared
	// mode a random fraction gets a deadline timer that cancels its context.
	for _, spec := range specs {
		wg.Add(1)
		go func(s workload.Spec) {
			defer wg.Done()
			if s.Delay > 0 {
				time.Sleep(s.Delay)
			}
			ctx, cancel := context.WithCancel(context.Background())
			cancelMu.Lock()
			cancels[s.Query.ID] = cancel
			cancelMu.Unlock()

			// Round-local copy so specs stay pristine across the three runs.
			q := cloneSpecQuery(s.Query)
			est := estimateFor(e, q, cfg.Estimator)
			if _, err := e.Submit(ctx, q, est, emitFor(q)); err != nil {
				// Synchronous validation failure: release the context and let
				// the report surface a missing result rather than panic.
				cancel()
				return
			}

			if cfg.Mode == ModeSharedConcurrent && s.WillCancel {
				time.AfterFunc(s.CancelAfter, cancel)
			}
		}(spec)
	}
	wg.Wait()
	e.WaitForDone(len(specs))

	// After all runners finish, contexts can be released.
	cancelMu.Lock()
	for _, c := range cancels {
		c()
	}
	cancelMu.Unlock()
	return nil
}

func runSequential(e *engine.Engine, specs []workload.Spec, digests map[string]*digestState, cfg RunConfig, emitFor func(*engine.Query) engine.EmitFunc) error {
	for _, spec := range specs {
		ctx := context.Background()
		// Clone per round so a RowLimit or other mutation applied during
		// verification never leaks into a later measured round.
		q := cloneSpecQuery(spec.Query)
		est := estimateFor(e, q, cfg.Estimator)
		if _, err := e.Submit(ctx, q, est, emitFor(q)); err != nil {
			return err
		}
		e.WaitForDoneDelta(1)
	}
	return nil
}

// cloneSpecQuery returns a round-local copy of a query so the workload's
// original spec objects are never mutated by execution or verification.
func cloneSpecQuery(q *engine.Query) *engine.Query {
	cp := *q
	cp.Blocks = append([]int(nil), q.Blocks...)
	cp.Columns = append([]string(nil), q.Columns...)
	if len(q.Filters) > 0 {
		cp.Filters = append([]engine.Filter(nil), q.Filters...)
	}
	cp.RowLimit = 0
	return &cp
}

// Mismatch describes one query whose shared result diverged from solo.
type Mismatch struct {
	QueryID    string
	SharedRows int64
	SoloRows   int64
	SharedHash uint64
	SoloHash   uint64
	SharedStat string
	SoloStat   string
}

// Compare checks every non-canceled shared query against the solo digest.
// Canceled shared queries are checked separately via VerifyCanceledPrefix.
func Compare(shared, solo *RoundReport) []Mismatch {
	var out []Mismatch
	ids := make([]string, 0, len(shared.Digests))
	for id := range shared.Digests {
		ids = append(ids, id)
	}
	sort.Strings(ids)
	for _, id := range ids {
		sr := shared.Results[id]
		if sr.Status == string(engine.StatusCanceled) {
			continue // prefix-validated separately
		}
		sd, sok := solo.Digests[id]
		hd, hok := shared.Digests[id]
		if !sok || !hok {
			out = append(out, Mismatch{QueryID: id, SharedStat: sr.Status, SoloStat: "missing"})
			continue
		}
		if sd.Rows != hd.Rows || sd.Hash != hd.Hash {
			out = append(out, Mismatch{
				QueryID:    id,
				SharedRows: hd.Rows,
				SoloRows:   sd.Rows,
				SharedHash: hd.Hash,
				SoloHash:   sd.Hash,
				SharedStat: sr.Status,
				SoloStat:   solo.Results[id].Status,
			})
		}
	}
	return out
}

func modeName(m Mode) string {
	switch m {
	case ModeSharedConcurrent:
		return "shared-concurrent"
	case ModeSoloConcurrent:
		return "solo-concurrent"
	case ModeSoloSequential:
		return "solo-sequential"
	default:
		return "unknown"
	}
}

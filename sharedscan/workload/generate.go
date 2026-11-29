package workload

import (
	"fmt"
	"time"

	"sharedscan/engine"
	"sharedscan/storage"
)

// Config controls deterministic workload generation.
type Config struct {
	Seed       int64
	NumQueries int
	NumBlocks  int // total blocks in the table
	Schema     *storage.Schema
	Table      string
	// MaxBlockSpan bounds how many contiguous blocks one query scans.
	MaxBlockSpan int
	// MinBlockSpan / MaxBlockSpan bound the range length.
	MinBlockSpan int
	// MaxColumns bounds how many columns one query selects (>=1).
	MaxColumns int
	MinColumns int
	// MaxFilters bounds the number of ANDed predicates per query.
	MaxFilters int
	// SlowFilterFraction is the fraction of queries carrying an expensive
	// predicate, to demonstrate query-local filter isolation.
	SlowFilterFraction float64
	// SlowFilterMicros is the per-row evaluation cost of a slow predicate.
	// It stays in the microsecond range deliberately: multiplied by the rows
	// a query scans, a millisecond-per-row predicate would dominate the run
	// and hide the I/O behavior under test.
	SlowFilterMicros int64
	// SubmitMinMs / SubmitMaxMs bound the random inter-submission delay.
	SubmitMinMs int64
	SubmitMaxMs int64
	// CancelFraction of queries get a random deadline and may be canceled.
	CancelFraction float64
	// CancelMinMs / CancelMaxMs bound a canceled query's deadline.
	CancelMinMs int64
	CancelMaxMs int64
}

// Spec is one fully determined query plus its submission schedule.
type Spec struct {
	Query       *engine.Query
	Delay       time.Duration
	CancelAfter time.Duration // zero means never canceled
	WillCancel  bool
}

// Generate produces NumQueries reproducible specs from the seed.
func Generate(cfg Config) ([]Spec, error) {
	if cfg.NumQueries <= 0 {
		return nil, fmt.Errorf("NumQueries must be positive")
	}
	if cfg.NumBlocks <= 0 {
		return nil, fmt.Errorf("NumBlocks must be positive")
	}
	if cfg.Schema == nil {
		cfg.Schema = storage.DefaultSchema()
	}
	if cfg.Table == "" {
		cfg.Table = "sensor_history"
	}
	if cfg.MinBlockSpan <= 0 {
		cfg.MinBlockSpan = 1
	}
	if cfg.MaxBlockSpan < cfg.MinBlockSpan {
		cfg.MaxBlockSpan = cfg.MinBlockSpan
	}
	if cfg.MinColumns <= 0 {
		cfg.MinColumns = 1
	}
	if cfg.MaxColumns < cfg.MinColumns {
		cfg.MaxColumns = cfg.MinColumns
	}
	if cfg.MaxColumns > len(cfg.Schema.Columns) {
		cfg.MaxColumns = len(cfg.Schema.Columns)
	}

	rng := NewRNG(cfg.Seed)
	specs := make([]Spec, 0, cfg.NumQueries)

	for i := 0; i < cfg.NumQueries; i++ {
		q := &engine.Query{
			ID:    fmt.Sprintf("Q%04d", i),
			Table: cfg.Table,
		}

		// Contiguous block range, kept inside the table.
		span := rng.IntBetween(cfg.MinBlockSpan, cfg.MaxBlockSpan)
		if span > cfg.NumBlocks {
			span = cfg.NumBlocks
		}
		start := rng.Intn(cfg.NumBlocks - span + 1)
		q.Blocks = make([]int, span)
		for b := 0; b < span; b++ {
			q.Blocks[b] = start + b
		}

		// Distinct random column subset.
		colCount := rng.IntBetween(cfg.MinColumns, cfg.MaxColumns)
		perm := rng.Perm(len(cfg.Schema.Columns))
		chosen := perm[:colCount]
		// Preserve schema order so output columns are deterministic.
		sortInts(chosen)
		q.Columns = make([]string, colCount)
		for k, ci := range chosen {
			q.Columns[k] = cfg.Schema.Columns[ci].Name
		}

		// Query-local filters over a random subset of the selected columns.
		if cfg.MaxFilters > 0 {
			nf := rng.Intn(cfg.MaxFilters + 1)
			if nf > colCount {
				nf = colCount
			}
			filterCols := append([]int(nil), chosen...)
			rng.Shuffle(filterCols)
			filterCols = filterCols[:nf]
			sortInts(filterCols)
			for _, ci := range filterCols {
				col := cfg.Schema.Columns[ci]
				f := engine.Filter{Col: col.Name, Op: randomOp(rng)}
				switch col.Type {
				case storage.ColInt64:
					f.IntVal = randomIntBound(col.Name, rng)
				case storage.ColFloat:
					lo, hi := storage.FloatRange(col.Name)
					f.FltVal = rng.FloatBetween(lo, hi)
				}
				q.Filters = append(q.Filters, f)
			}
		}

		slow := rng.Chance(cfg.SlowFilterFraction)
		if slow && cfg.SlowFilterMicros > 0 && len(q.Filters) > 0 {
			q.Filters[0].Slow = time.Duration(cfg.SlowFilterMicros) * time.Microsecond
			q.SlowFilter = true
		}

		spec := Spec{
			Query: q,
			Delay: time.Duration(rng.IntBetween(int(cfg.SubmitMinMs), int(cfg.SubmitMaxMs))) * time.Millisecond,
		}
		if rng.Chance(cfg.CancelFraction) {
			spec.WillCancel = true
			spec.CancelAfter = time.Duration(rng.IntBetween(int(cfg.CancelMinMs), int(cfg.CancelMaxMs))) * time.Millisecond
		}
		specs = append(specs, spec)
	}
	return specs, nil
}

func randomOp(rng *RNG) engine.Op {
	ops := []engine.Op{engine.OpEq, engine.OpNe, engine.OpLt, engine.OpLe, engine.OpGt, engine.OpGe}
	return ops[rng.Intn(len(ops))]
}

func randomIntBound(name string, rng *RNG) int64 {
	switch name {
	case "sensor_id":
		return int64(rng.Intn(2000))
	case "cellar_id":
		return int64(rng.Intn(6))
	case "quality":
		return int64(rng.Intn(10))
	default:
		return int64(rng.Uint64())
	}
}

func sortInts(a []int) {
	for i := 1; i < len(a); i++ {
		for j := i; j > 0 && a[j-1] > a[j]; j-- {
			a[j-1], a[j] = a[j], a[j-1]
		}
	}
}

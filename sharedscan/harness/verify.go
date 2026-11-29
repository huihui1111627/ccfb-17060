package harness

import (
	"context"
	"fmt"

	"sharedscan/engine"
	"sharedscan/workload"
)

// CancelMismatch describes a canceled query whose emitted prefix did not
// match the same prefix produced by a solo run.
type CancelMismatch struct {
	QueryID    string
	SharedRows int64
	SoloRows   int64
	SharedHash uint64
	SoloHash   uint64
}

// VerifyCanceledPrefix re-runs every query that was canceled in the shared
// round as an isolated, sharing-off scan capped at the exact number of rows
// it had emitted when canceled. Because block and row order are fixed, the
// capped solo result must be byte-for-byte identical to the shared prefix.
//
// A fresh engine is used so these verification scans cannot pollute the
// measured engine's block state.
func VerifyCanceledPrefix(fresh *engine.Engine, tableName, dir string, specs []workload.Spec, shared *RoundReport) ([]CancelMismatch, error) {
	if err := fresh.RegisterTable(tableName, dir); err != nil {
		return nil, err
	}
	fresh.SetSharing(false)

	specByID := make(map[string]*workload.Spec, len(specs))
	for i := range specs {
		specByID[specs[i].Query.ID] = &specs[i]
	}

	var mismatches []CancelMismatch
	checked := 0
	for id, res := range shared.Results {
		if res.Status != string(engine.StatusCanceled) {
			continue
		}
		spec := specByID[id]
		if spec == nil {
			return nil, fmt.Errorf("canceled query %s has no spec", id)
		}

		// Clone the query so the original spec is untouched across rounds.
		q := cloneQuery(spec.Query)
		q.RowLimit = res.RowsEmitted

		sharedDigest := shared.Digests[id]

		// A query canceled before its first block arrived emitted nothing.
		// The correct solo prefix is therefore also the empty result; do not
		// run an uncapped scan, which would return the whole table.
		if res.RowsEmitted == 0 {
			if sharedDigest.Rows != 0 {
				mismatches = append(mismatches, CancelMismatch{
					QueryID: id, SharedRows: sharedDigest.Rows, SoloRows: 0,
					SharedHash: sharedDigest.Hash, SoloHash: emptyDigestHash(),
				})
			}
			checked++
			continue
		}

		d := newDigestState()
		emit := func(q2 *engine.Query, _, _ int, row engine.Row) { d.fold(q2, row) }

		fresh.Reset()
		if _, err := fresh.Submit(context.Background(), q, 0, emit); err != nil {
			return nil, fmt.Errorf("verify %s: %w", id, err)
		}
		fresh.WaitForDone(1)

		// The digest hash and row count are held in our local digest state.
		soloDigest := QueryDigest{QueryID: id, Hash: d.h, Rows: d.rows}

		if soloDigest.Rows != sharedDigest.Rows || soloDigest.Hash != sharedDigest.Hash {
			mismatches = append(mismatches, CancelMismatch{
				QueryID:    id,
				SharedRows: sharedDigest.Rows,
				SoloRows:   soloDigest.Rows,
				SharedHash: sharedDigest.Hash,
				SoloHash:   soloDigest.Hash,
			})
		}
		checked++
	}
	return mismatches, nil
}

// emptyDigestHash returns the FNV-1a offset basis that newDigestState starts
// from, i.e. the hash of an empty ordered row sequence.
func emptyDigestHash() uint64 { return newDigestState().h }

func cloneQuery(q *engine.Query) *engine.Query {
	cp := *q
	cp.Blocks = append([]int(nil), q.Blocks...)
	cp.Columns = append([]string(nil), q.Columns...)
	if len(q.Filters) > 0 {
		cp.Filters = append([]engine.Filter(nil), q.Filters...)
	}
	return &cp
}

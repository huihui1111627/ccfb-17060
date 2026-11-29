package engine

import (
	"context"
	"sort"

	"sharedscan/storage"
)

// waiter is one query parked until its requested columns are available.
type waiter struct {
	serial int
	need   map[int]bool
	ready  chan struct{}
	err    error
	gone   bool // query canceled and unregistered
}

// acquireShared implements block-level read sharing.
//
// The block moves through three phases:
//
//	blockEmpty   -> nothing loaded yet; first waiter becomes the driver.
//	blockLoading -> a driver holds the block; new waiters merge their needed
//	                columns into the pending set and the driver reads the
//	                union of all needs in one physical read.
//	blockReady   -> resident data covers bs.loaded; fully-served queries take
//	                a reference, queries still missing columns drive a
//	                supplemental read without disturbing resident columns.
//
// Every query loops: register needs, either drive the read or park, then
// re-check. A query's cancellation only unregisters it; the shared physical
// read always runs to completion because the other waiters still need it.
func (t *Table) acquireShared(ctx context.Context, blockIdx, qSerial int, colIdxs []int) (*storage.BlockData, func(), bool, error) {
	eng := t.engine

	for {
		if err := ctx.Err(); err != nil {
			return nil, nil, false, err
		}

		t.mu.Lock()
		bs := t.blocks[blockIdx]
		if bs == nil {
			bs = newBlockState(blockIdx)
			t.blocks[blockIdx] = bs
		}
		t.mu.Unlock()

		bs.mu.Lock()
		// Fast path: resident data already covers every wanted column.
		if bs.phase == blockReady && len(missingColumns(bs.loaded, colIdxs)) == 0 {
			data := bs.data
			bs.refs++
			bs.recordServed(qSerial)
			eng.stats.BlocksServed.Add(1)
			bs.mu.Unlock()
			return data, t.makeRelease(bs), true, nil
		}

		// Slow path: register as a waiter for the columns we still need.
		need := missingColumns(bs.loaded, colIdxs)
		w := &waiter{
			serial: qSerial,
			need:   toSet(need),
			ready:  make(chan struct{}),
		}
		bs.waiters[w] = struct{}{}
		amDriver := bs.phase != blockLoading
		if amDriver {
			bs.phase = blockLoading
		}
		bs.mu.Unlock()

		if !amDriver {
			// Another query is reading. Park until it finishes, then loop to
			// either take the resident data or drive a supplemental read.
			if !park(ctx, w, bs) {
				return nil, nil, false, ctx.Err()
			}
			if w.err != nil {
				return nil, nil, false, w.err
			}
			continue
		}

		if err := t.driveRead(ctx, bs, w); err != nil {
			return nil, nil, false, err
		}
		// The read completed and every waiter (including us) was woken. Loop
		// to take the reference; any still-missing column gets another cycle.
	}
}

// park waits until the waiter is woken or the context is canceled. It
// returns false on cancellation after synchronously unregistering.
func park(ctx context.Context, w *waiter, bs *blockState) bool {
	select {
	case <-w.ready:
		return true
	case <-ctx.Done():
		bs.mu.Lock()
		if !w.gone {
			w.gone = true
			delete(bs.waiters, w)
		}
		bs.mu.Unlock()
		return false
	}
}

// driveRead performs one physical read covering the union of every live
// waiter's needed columns, merges it into the block, and wakes all waiters.
//
// The read itself is intentionally NOT canceled when the driving query's
// context ends: the block is shared, and aborting would strand the other
// parked waiters. A canceled driver simply detaches after the read; the data
// is still merged and the other waiters are still woken.
func (t *Table) driveRead(ctx context.Context, bs *blockState, self *waiter) error {
	eng := t.engine

	// Mark our own waiter gone if the driving query is canceled, without
	// aborting the shared read the other waiters depend on.
	stopWatch := make(chan struct{})
	go func() {
		select {
		case <-ctx.Done():
			bs.mu.Lock()
			self.gone = true
			delete(bs.waiters, self)
			bs.mu.Unlock()
		case <-stopWatch:
		}
	}()
	defer close(stopWatch)

	// I/O slot acquisition is bounded by a separate uncancellable wait so a
	// canceled driver cannot leave the block stuck in blockLoading.
	eng.ioSem <- struct{}{}

	// Re-scan under the lock: queries that joined while we queued contribute
	// their columns to this same read (requirement 3: read the union).
	bs.mu.Lock()
	need := unionWaiterNeeds(bs)
	for c := range bs.loaded {
		delete(need, c) // supplemental reads skip resident columns
	}
	needList := setToSorted(need)
	selfCanceled := self.gone
	bs.mu.Unlock()

	// Every live waiter disappeared while we queued: no columns to fetch.
	// Reset the block so a later query starts clean instead of reading nothing.
	if len(needList) == 0 {
		eng.releaseIOWorker()
		bs.mu.Lock()
		if bs.data != nil {
			bs.phase = blockReady
		} else {
			bs.phase = blockEmpty
		}
		bs.mu.Unlock()
		if selfCanceled {
			return context.Canceled
		}
		return nil
	}

	data, n, readErr := storage.ReadBlockColumnRegions(t.dir, t.manifest, bs.idx, needList)
	eng.releaseIOWorker()
	if readErr == nil {
		eng.gate.charge(n)
	}

	bs.mu.Lock()
	if readErr != nil {
		for w2 := range bs.waiters {
			w2.err = readErr
			w2.gone = true
			close(w2.ready)
		}
		bs.waiters = make(map[*waiter]struct{})
		if bs.data != nil {
			bs.phase = blockReady
		} else {
			bs.phase = blockEmpty
		}
		bs.mu.Unlock()
		if selfCanceled {
			return context.Canceled
		}
		return readErr
	}

	if bs.data != nil {
		mergeBlockData(bs.data, data)
	} else {
		bs.data = data
	}
	for _, ci := range needList {
		bs.loaded[ci] = true
	}
	bs.loadCount++
	eng.stats.PhysicalReadBytes.Add(int64(n))
	eng.stats.PhysicalReads.Add(1)
	eng.stats.BlocksLoaded.Add(1)

	// Wake every parked waiter. Those still missing columns loop into a
	// supplemental read; canceled ones are dropped silently.
	for w2 := range bs.waiters {
		w2.gone = true
		close(w2.ready)
	}
	bs.waiters = make(map[*waiter]struct{})
	bs.phase = blockReady
	bs.mu.Unlock()

	if selfCanceled {
		// Our query gave up while the (still necessary) read was in flight.
		// The other waiters were woken above; we just report cancellation.
		return context.Canceled
	}
	return nil
}

// makeRelease returns the per-handle release callback. The last reference
// evicts resident data so memory stays bounded by query concurrency.
func (t *Table) makeRelease(bs *blockState) func() {
	var called bool
	return func() {
		if called {
			return
		}
		called = true
		bs.mu.Lock()
		bs.refs--
		if bs.refs <= 0 && bs.phase == blockReady {
			bs.refs = 0
			bs.data = nil
			bs.loaded = make(map[int]bool)
			bs.phase = blockEmpty
		}
		bs.mu.Unlock()
	}
}

func missingColumns(loaded map[int]bool, want []int) []int {
	var out []int
	for _, ci := range want {
		if !loaded[ci] {
			out = append(out, ci)
		}
	}
	return out
}

func toSet(cols []int) map[int]bool {
	m := make(map[int]bool, len(cols))
	for _, c := range cols {
		m[c] = true
	}
	return m
}

func setToSorted(m map[int]bool) []int {
	out := make([]int, 0, len(m))
	for c := range m {
		out = append(out, c)
	}
	sort.Ints(out)
	return out
}

func unionWaiterNeeds(bs *blockState) map[int]bool {
	u := make(map[int]bool)
	for w := range bs.waiters {
		if w.gone {
			continue
		}
		for c := range w.need {
			u[c] = true
		}
	}
	return u
}

func mergeBlockData(dst, src *storage.BlockData) {
	// src and dst are blocks of the same table and therefore share the same
	// schema width. Grow dst defensively in case a caller passed a block
	// created before a column was added.
	if len(dst.IntCols) < len(src.IntCols) {
		grown := make([][]int64, len(src.IntCols))
		copy(grown, dst.IntCols)
		dst.IntCols = grown
	}
	if len(dst.FltCols) < len(src.FltCols) {
		grown := make([][]float64, len(src.FltCols))
		copy(grown, dst.FltCols)
		dst.FltCols = grown
	}
	for ci, v := range src.IntCols {
		if v != nil {
			dst.IntCols[ci] = v
		}
	}
	for ci, v := range src.FltCols {
		if v != nil {
			dst.FltCols[ci] = v
		}
	}
}

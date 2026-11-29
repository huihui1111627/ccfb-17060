package engine

import (
	"sort"
	"time"
)

// BlockSnapshot describes one block's sharing state for the dashboard.
type BlockSnapshot struct {
	BlockIdx   int    `json:"blockIdx"`
	Table      string `json:"table"`
	Phase      string `json:"phase"`
	Refs       int    `json:"refs"`
	Served     int    `json:"served"`
	LoadCount  int    `json:"loadCount"`
	ColsLoaded int    `json:"colsLoaded"`
	Bytes      int64  `json:"bytes"`
	Recent     []int  `json:"recent"`
}

// GroupSnapshot is one connected component of queries linked by shared
// blocks (requirement: show which queries form a shared-read group).
type GroupSnapshot struct {
	ID         int     `json:"id"`
	QueryIDs   []int   `json:"querySerials"`
	BlockCount int     `json:"blockCount"`
	Size       int     `json:"size"`
	Progress   float64 `json:"progress"`
}

// EngineSnapshot is the full payload rendered by the web page.
type EngineSnapshot struct {
	Sharing           bool             `json:"sharing"`
	LogicalReadBytes  int64            `json:"logicalReadBytes"`
	PhysicalReadBytes int64            `json:"physicalReadBytes"`
	PhysicalReads     int64            `json:"physicalReads"`
	BlocksLoaded      int64            `json:"blocksLoaded"`
	BlocksServed      int64            `json:"blocksServed"`
	SavedBytes        int64            `json:"savedBytes"`
	SavedRatio        float64          `json:"savedRatio"`
	ActiveQueries     int              `json:"activeQueries"`
	FinishedQueries   int              `json:"finishedQueries"`
	CanceledQueries   int              `json:"canceledQueries"`
	Queries           []RunnerSnapshot `json:"queries"`
	Groups            []GroupSnapshot  `json:"groups"`
	TopBlocks         []BlockSnapshot  `json:"topBlocks"`
	ResidentBlocks    int              `json:"residentBlocks"`
	ResidentBytes     int64            `json:"residentBytes"`
}

// liveInfo is an active query's grouping-relevant state.
type liveInfo struct {
	r        *Runner
	blocks   map[int]bool // blocks this query currently touches or holds
	progress float64
}

// Snapshot builds a consistent point-in-time view for the web API.
func (e *Engine) Snapshot() EngineSnapshot {
	e.mu.Lock()
	runners := make([]*Runner, 0, len(e.runners))
	for _, r := range e.runners {
		runners = append(runners, r)
	}
	e.mu.Unlock()
	sort.Slice(runners, func(i, j int) bool { return runners[i].Serial < runners[j].Serial })

	snap := EngineSnapshot{
		Sharing:           e.sharing.Load(),
		LogicalReadBytes:  e.stats.LogicalReadBytes.Load(),
		PhysicalReadBytes: e.stats.PhysicalReadBytes.Load(),
		PhysicalReads:     e.stats.PhysicalReads.Load(),
		BlocksLoaded:      e.stats.BlocksLoaded.Load(),
		BlocksServed:      e.stats.BlocksServed.Load(),
		Queries:           []RunnerSnapshot{},
		Groups:            []GroupSnapshot{},
		TopBlocks:         []BlockSnapshot{},
	}
	if snap.LogicalReadBytes > 0 {
		snap.SavedBytes = snap.LogicalReadBytes - snap.PhysicalReadBytes
		if snap.SavedBytes < 0 {
			snap.SavedBytes = 0
		}
		snap.SavedRatio = float64(snap.SavedBytes) / float64(snap.LogicalReadBytes)
	}

	liveBySerial := make(map[int]*liveInfo)
	for _, r := range runners {
		rs := r.snapshot()
		snap.Queries = append(snap.Queries, rs)
		switch QueryStatus(rs.Status) {
		case StatusFinished:
			snap.FinishedQueries++
		case StatusCanceled, StatusFailed:
			snap.CanceledQueries++
		default:
			snap.ActiveQueries++
			prog := 0.0
			if rs.BlocksTotal > 0 {
				prog = float64(rs.BlocksDone) / float64(rs.BlocksTotal)
			}
			liveBySerial[r.Serial] = &liveInfo{r: r, blocks: make(map[int]bool), progress: prog}
		}
	}

	serials := make([]int, 0, len(liveBySerial))
	for s := range liveBySerial {
		serials = append(serials, s)
	}
	sort.Ints(serials)
	uf := newUnionFind(serials)

	var blockSnaps []BlockSnapshot
	var residentBytes int64

	for _, t := range e.tables {
		t.mu.Lock()
		blockIdxs := make([]int, 0, len(t.blocks))
		for idx := range t.blocks {
			blockIdxs = append(blockIdxs, idx)
		}
		t.mu.Unlock()
		sort.Ints(blockIdxs)

		for _, idx := range blockIdxs {
			t.mu.Lock()
			bs := t.blocks[idx]
			t.mu.Unlock()
			if bs == nil {
				continue
			}
			bs.mu.Lock()
			// Link every active query touching this block into one component.
			touching := make([]int, 0, len(bs.lastServed)+bs.refs)
			seen := make(map[int]bool)
			for _, s := range bs.lastServed {
				if _, ok := liveBySerial[s]; ok && !seen[s] {
					seen[s] = true
					touching = append(touching, s)
				}
			}
			for i := 1; i < len(touching); i++ {
				uf.union(touching[0], touching[i])
			}
			for _, s := range touching {
				liveBySerial[s].blocks[idx] = true
			}

			if bs.phase == blockReady && bs.data != nil {
				n := int64(bs.data.ByteSize(t.manifest.Schema))
				residentBytes += n
				bSnap := BlockSnapshot{
					BlockIdx:   idx,
					Table:      t.name,
					Phase:      phaseName(bs.phase),
					Refs:       bs.refs,
					Served:     bs.served,
					LoadCount:  bs.loadCount,
					ColsLoaded: len(bs.loaded),
					Bytes:      n,
					Recent:     append([]int(nil), bs.lastServed...),
				}
				blockSnaps = append(blockSnaps, bSnap)
			} else if bs.phase == blockLoading {
				blockSnaps = append(blockSnaps, BlockSnapshot{
					BlockIdx:  idx,
					Table:     t.name,
					Phase:     phaseName(bs.phase),
					Refs:      bs.refs,
					Served:    bs.served,
					LoadCount: bs.loadCount,
					Recent:    append([]int(nil), bs.lastServed...),
				})
			}
			bs.mu.Unlock()
		}
	}

	sort.Slice(blockSnaps, func(i, j int) bool {
		if blockSnaps[i].Served != blockSnaps[j].Served {
			return blockSnaps[i].Served > blockSnaps[j].Served
		}
		if blockSnaps[i].Table != blockSnaps[j].Table {
			return blockSnaps[i].Table < blockSnaps[j].Table
		}
		return blockSnaps[i].BlockIdx < blockSnaps[j].BlockIdx
	})
	if len(blockSnaps) > 25 {
		blockSnaps = blockSnaps[:25]
	}
	snap.TopBlocks = blockSnaps
	snap.ResidentBlocks = len(blockSnaps)
	snap.ResidentBytes = residentBytes

	snap.Groups = buildGroups(uf, liveBySerial, serials)
	return snap
}

func phaseName(p blockPhase) string {
	switch p {
	case blockEmpty:
		return "empty"
	case blockLoading:
		return "loading"
	case blockReady:
		return "ready"
	default:
		return "unknown"
	}
}

func buildGroups(uf *unionFind, live map[int]*liveInfo, serials []int) []GroupSnapshot {
	rootMembers := make(map[int][]int)
	for _, s := range serials {
		root := uf.find(s)
		rootMembers[root] = append(rootMembers[root], s)
	}
	groups := make([]GroupSnapshot, 0, len(rootMembers))
	gid := 0
	for _, members := range rootMembers {
		sort.Ints(members)
		g := GroupSnapshot{ID: gid, QueryIDs: members, Size: len(members)}
		blockSet := make(map[int]bool)
		progSum := 0.0
		for _, s := range members {
			info := live[s]
			for b := range info.blocks {
				blockSet[b] = true
			}
			progSum += info.progress
		}
		g.BlockCount = len(blockSet)
		g.Progress = progSum / float64(len(members))
		groups = append(groups, g)
		gid++
	}
	sort.Slice(groups, func(i, j int) bool {
		if groups[i].Size != groups[j].Size {
			return groups[i].Size > groups[j].Size
		}
		return groups[i].QueryIDs[0] < groups[j].QueryIDs[0]
	})
	// Re-number after sorting so group IDs are stable and ordered by size.
	for i := range groups {
		groups[i].ID = i
	}
	return groups
}

// Reset clears all runners and counters between benchmark rounds. Table
// block states are also reset so each round starts cold.
func (e *Engine) Reset() {
	e.mu.Lock()
	e.runners = make(map[int]*Runner)
	e.runnersDone.Store(0)
	e.mu.Unlock()

	e.stats.LogicalReadBytes.Store(0)
	e.stats.PhysicalReadBytes.Store(0)
	e.stats.PhysicalReads.Store(0)
	e.stats.BlocksLoaded.Store(0)
	e.stats.BlocksServed.Store(0)

	for _, t := range e.tables {
		t.mu.Lock()
		t.blocks = make(map[int]*blockState)
		t.mu.Unlock()
	}
}

// WaitForDone blocks until at least n runners reach a terminal state since
// the last Reset. The completion counter is reset to zero by Reset, so n is
// the number of finishes expected within the current round, not a lifetime
// total.
func (e *Engine) WaitForDone(n int) {
	for e.runnersDone.Load() < int64(n) {
		time.Sleep(5 * time.Millisecond)
	}
}

// WaitForDoneDelta blocks until the completion counter rises by delta from
// its value at call time. It is used by sequential execution, where queries
// are submitted one at a time and each must fully finish before the next.
func (e *Engine) WaitForDoneDelta(delta int) {
	target := e.runnersDone.Load() + int64(delta)
	for e.runnersDone.Load() < target {
		time.Sleep(2 * time.Millisecond)
	}
}

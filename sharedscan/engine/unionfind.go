package engine

import "sort"

// unionFind implements integer-serial disjoint sets with path compression
// and union by size. Only serials present in the initial list are valid.
type unionFind struct {
	parent map[int]int
	size   map[int]int
}

func newUnionFind(serials []int) *unionFind {
	uf := &unionFind{
		parent: make(map[int]int, len(serials)),
		size:   make(map[int]int, len(serials)),
	}
	for _, s := range serials {
		uf.parent[s] = s
		uf.size[s] = 1
	}
	return uf
}

func (uf *unionFind) find(x int) int {
	root := x
	for uf.parent[root] != root {
		root = uf.parent[root]
	}
	for uf.parent[x] != root {
		next := uf.parent[x]
		uf.parent[x] = root
		x = next
	}
	return root
}

func (uf *unionFind) union(a, b int) {
	if _, ok := uf.parent[a]; !ok {
		return
	}
	if _, ok := uf.parent[b]; !ok {
		return
	}
	ra, rb := uf.find(a), uf.find(b)
	if ra == rb {
		return
	}
	if uf.size[ra] < uf.size[rb] {
		ra, rb = rb, ra
	}
	uf.parent[rb] = ra
	uf.size[ra] += uf.size[rb]
}

// groups returns components as sorted member lists, largest first.
func (uf *unionFind) groups() [][]int {
	comp := make(map[int][]int)
	for x := range uf.parent {
		r := uf.find(x)
		comp[r] = append(comp[r], x)
	}
	out := make([][]int, 0, len(comp))
	for _, members := range comp {
		sort.Ints(members)
		out = append(out, members)
	}
	sort.Slice(out, func(i, j int) bool {
		if len(out[i]) != len(out[j]) {
			return len(out[i]) > len(out[j])
		}
		return out[i][0] < out[j][0]
	})
	return out
}

package elle

import (
	"sort"
	"time"
)

// Edge is one coalesced CSR successor.
type Edge struct {
	To   uint32
	Mask Rel
}

// Graph is a dense CSR dependency graph. Node IDs are 0..N-1.
type Graph struct {
	N       uint32
	Offsets []uint32
	Edges   []Edge
}

type rawEdge struct {
	from, to uint32
	mask     Rel
}

type graphBuilder struct {
	n     uint32
	edges []rawEdge
}

func newGraphBuilder(n uint32) *graphBuilder {
	return &graphBuilder{n: n, edges: make([]rawEdge, 0, n*2)}
}

func (b *graphBuilder) add(from, to uint32, mask Rel) {
	if from == to || mask == 0 {
		return
	}
	b.edges = append(b.edges, rawEdge{from: from, to: to, mask: mask})
}

func (b *graphBuilder) build() *Graph {
	edges := b.edges
	sort.Slice(edges, func(i, j int) bool {
		if edges[i].from != edges[j].from {
			return edges[i].from < edges[j].from
		}
		return edges[i].to < edges[j].to
	})
	g := &Graph{
		N:       b.n,
		Offsets: make([]uint32, b.n+1),
	}
	if len(edges) == 0 {
		return g
	}
	coal := make([]rawEdge, 0, len(edges))
	cur := edges[0]
	for i := 1; i < len(edges); i++ {
		e := edges[i]
		if e.from == cur.from && e.to == cur.to {
			cur.mask |= e.mask
			continue
		}
		coal = append(coal, cur)
		cur = e
	}
	coal = append(coal, cur)
	g.Edges = make([]Edge, len(coal))
	var ei uint32
	for u := uint32(0); u < b.n; u++ {
		g.Offsets[u] = ei
		for ei < uint32(len(coal)) && coal[ei].from == u {
			g.Edges[ei] = Edge{To: coal[ei].to, Mask: coal[ei].mask}
			ei++
		}
	}
	g.Offsets[b.n] = ei
	return g
}

func (g *Graph) successors(u uint32) []Edge {
	return g.Edges[g.Offsets[u]:g.Offsets[u+1]]
}

// SCC is one strongly connected component. Nodes are dense IDs.
type SCC struct {
	Nodes []uint32
}

// TarjanSCC returns SCCs in reverse topological order of the condensation.
// The algorithm is iterative and uses only flat slices indexed by node ID.
func (g *Graph) TarjanSCC() []SCC {
	n := g.N
	if n == 0 {
		return nil
	}
	const undef = ^uint32(0)
	index := make([]uint32, n)
	low := make([]uint32, n)
	onStack := make([]uint8, n)
	for i := range index {
		index[i] = undef
	}
	var next uint32
	stack := make([]uint32, 0, n)
	// Call stack: node, next successor offset.
	type frame struct {
		v  uint32
		ei uint32
	}
	call := make([]frame, 0, 64)
	var sccs []SCC

	strongconnect := func(v0 uint32) {
		call = append(call, frame{v: v0, ei: g.Offsets[v0]})
		index[v0] = next
		low[v0] = next
		next++
		stack = append(stack, v0)
		onStack[v0] = 1

		for len(call) > 0 {
			fr := &call[len(call)-1]
			v := fr.v
			if fr.ei < g.Offsets[v+1] {
				w := g.Edges[fr.ei].To
				fr.ei++
				if index[w] == undef {
					call = append(call, frame{v: w, ei: g.Offsets[w]})
					index[w] = next
					low[w] = next
					next++
					stack = append(stack, w)
					onStack[w] = 1
					continue
				}
				if onStack[w] == 1 && index[w] < low[v] {
					low[v] = index[w]
				}
				continue
			}
			// Finished v.
			if low[v] == index[v] {
				var comp []uint32
				for {
					w := stack[len(stack)-1]
					stack = stack[:len(stack)-1]
					onStack[w] = 0
					comp = append(comp, w)
					if w == v {
						break
					}
				}
				sccs = append(sccs, SCC{Nodes: comp})
			}
			call = call[:len(call)-1]
			if len(call) > 0 {
				parent := call[len(call)-1].v
				if low[v] < low[parent] {
					low[parent] = low[v]
				}
			}
		}
	}

	for v := uint32(0); v < n; v++ {
		if index[v] == undef {
			strongconnect(v)
		}
	}
	return sccs
}

func sccHasCycle(g *Graph, scc SCC) bool {
	if len(scc.Nodes) > 1 {
		return true
	}
	if len(scc.Nodes) == 0 {
		return false
	}
	u := scc.Nodes[0]
	for _, e := range g.successors(u) {
		if e.To == u {
			return true
		}
	}
	return false
}

// bfsState is a packed search state for constrained cycle BFS.
type bfsState struct {
	node uint32
	aux  uint32 // predicate-specific packed flags
}

type predEdge struct {
	prev bfsState
	rel  Rel
	from uint32
}

// cycleHit is one recovered cycle as node IDs plus the relation used on each step.
type cycleHit struct {
	nodes []uint32
	rels  []Rel
}

func deadlineExceeded(deadline time.Time, steps *int) bool {
	*steps++
	if *steps&1023 != 0 {
		return false
	}
	return time.Now().After(deadline)
}

package elle

import "time"

type cycleFamily int

const (
	famG0 cycleFamily = iota
	famG1c
	famGSingle
	famGNonadj
	famG2
)

type cycleSpec struct {
	kind         AnomalyKind
	family       cycleFamily
	extra        Rel // RelProc, RelRT, or 0
	needExtra    bool
	needRealtime bool
}

func cycleSpecs() []cycleSpec {
	base := []struct {
		kind   AnomalyKind
		family cycleFamily
	}{
		{AnomalyG0, famG0},
		{AnomalyG1c, famG1c},
		{AnomalyGSingle, famGSingle},
		{AnomalyGNonadjacent, famGNonadj},
		{AnomalyG2Item, famG2},
	}
	var out []cycleSpec
	for _, b := range base {
		out = append(out, cycleSpec{kind: b.kind, family: b.family})
		out = append(out, cycleSpec{
			kind:      AnomalyKind(string(b.kind) + "-process"),
			family:    b.family,
			extra:     RelProc,
			needExtra: true,
		})
		out = append(out, cycleSpec{
			kind:         AnomalyKind(string(b.kind) + "-realtime"),
			family:       b.family,
			extra:        RelRT | RelProc, // realtime search may also use process edges
			needExtra:    true,
			needRealtime: true,
		})
	}
	return out
}

func allowedMask(fam cycleFamily, extra Rel) Rel {
	var data Rel
	switch fam {
	case famG0:
		data = RelWW
	case famG1c:
		data = RelWW | RelWR
	default:
		data = RelData
	}
	return data | extra
}

// searchCycles finds up to maxN shortest cycles of each requested kind
// inside cyclic SCCs. timedOut is the number of SCCs that hit deadline.
func searchCycles(g *Graph, sccs []SCC, timeout time.Duration, maxN int, want map[AnomalyKind]bool) (map[AnomalyKind][]cycleHit, int) {
	found := make(map[AnomalyKind][]cycleHit)
	specs := cycleSpecs()
	timedOut := 0

	for _, scc := range sccs {
		if !sccHasCycle(g, scc) {
			continue
		}
		sccDeadline := time.Now().Add(timeout)
		inSCC := make([]uint8, g.N)
		for _, n := range scc.Nodes {
			inSCC[n] = 1
		}
		sccTimedOut := false
		for _, spec := range specs {
			if want != nil && !want[spec.kind] {
				continue
			}
			if len(found[spec.kind]) >= maxN {
				continue
			}
			hits, to := findFamilyCycles(g, scc, inSCC, spec, maxN-len(found[spec.kind]), sccDeadline)
			if to {
				sccTimedOut = true
			}
			found[spec.kind] = append(found[spec.kind], hits...)
		}
		if sccTimedOut {
			timedOut++
		}
	}
	return found, timedOut
}

func findFamilyCycles(g *Graph, scc SCC, inSCC []uint8, spec cycleSpec, maxN int, deadline time.Time) ([]cycleHit, bool) {
	if maxN <= 0 {
		return nil, false
	}
	allowed := allowedMask(spec.family, spec.extra)
	var hits []cycleHit
	steps := 0
	timedOut := false

	for _, start := range scc.Nodes {
		if len(hits) >= maxN {
			break
		}
		if time.Now().After(deadline) {
			return hits, true
		}
		hit, to := bfsCycle(g, inSCC, start, spec, allowed, deadline, &steps)
		if to {
			timedOut = true
			break
		}
		if hit != nil {
			hits = append(hits, *hit)
		}
	}
	return hits, timedOut
}

func cycleMatches(hit *cycleHit, spec cycleSpec) bool {
	var sawExtra, sawRT, sawWW, sawWR, sawRW bool
	rwCount := 0
	prevRW := false
	firstRW := false
	adjRW := false
	for i, rel := range hit.rels {
		if rel&RelWW != 0 && rel&(RelWW|RelWR|RelRW) == RelWW || rel == RelWW {
			sawWW = true
		}
		if rel == RelWW {
			sawWW = true
		}
		if rel == RelWR {
			sawWR = true
		}
		if rel == RelRW {
			sawRW = true
			rwCount++
			if i == 0 {
				firstRW = true
			}
			if prevRW {
				adjRW = true
			}
			prevRW = true
		} else {
			prevRW = false
		}
		if rel == RelProc || rel == RelRT {
			sawExtra = true
		}
		if rel == RelRT {
			sawRT = true
		}
	}
	if len(hit.rels) > 0 && firstRW && hit.rels[len(hit.rels)-1] == RelRW {
		adjRW = true
	}
	switch spec.family {
	case famG0:
		if !sawWW || sawWR || sawRW {
			return false
		}
	case famG1c:
		if !sawWR || sawRW {
			return false
		}
	case famGSingle:
		if rwCount != 1 {
			return false
		}
	case famGNonadj:
		if rwCount < 2 || adjRW {
			return false
		}
	case famG2:
		if !sawRW {
			return false
		}
		// Keep G2-item distinct from G-single and G-nonadjacent.
		if rwCount == 1 || (rwCount >= 2 && !adjRW) {
			return false
		}
	}
	if spec.needRealtime {
		return sawRT
	}
	if spec.needExtra {
		return sawExtra && !sawRT
	}
	// Base kind: data edges only.
	for _, rel := range hit.rels {
		if rel == RelProc || rel == RelRT {
			return false
		}
	}
	return true
}

func bfsCycle(g *Graph, inSCC []uint8, start uint32, spec cycleSpec, allowed Rel, deadline time.Time, steps *int) (*cycleHit, bool) {
	// Encode aux by family.
	initAux := uint32(0)
	startState := bfsState{node: start, aux: initAux}

	// visited keyed by node + aux. Aux space is tiny.
	auxLimit := auxCardinality(spec)
	visited := make([]uint8, int(g.N)*auxLimit)
	pred := make([]predEdge, int(g.N)*auxLimit)
	idx := func(s bfsState) int { return int(s.node)*auxLimit + int(s.aux) }

	queue := make([]bfsState, 0, 64)
	// Expand from start without marking start as a completed visit of a cycle.
	visited[idx(startState)] = 1

	// First hop from start.
	for _, e := range g.successors(start) {
		if inSCC[e.To] == 0 {
			continue
		}
		for _, step := range expandMask(e.Mask, allowed, spec.family) {
			ns, ok := applyStep(spec, startState, step, true)
			if !ok {
				continue
			}
			ns.node = e.To
			if e.To == start {
				if closeOK(spec, ns, step) {
					hit := &cycleHit{nodes: []uint32{start, start}, rels: []Rel{step}}
					if cycleMatches(hit, spec) {
						return hit, false
					}
				}
				continue
			}
			id := idx(ns)
			if visited[id] == 1 {
				continue
			}
			visited[id] = 1
			pred[id] = predEdge{prev: startState, rel: step, from: start}
			queue = append(queue, ns)
		}
	}

	for qh := 0; qh < len(queue); qh++ {
		if deadlineExceeded(deadline, steps) {
			return nil, true
		}
		cur := queue[qh]
		for _, e := range g.successors(cur.node) {
			if inSCC[e.To] == 0 {
				continue
			}
			for _, step := range expandMask(e.Mask, allowed, spec.family) {
				ns, ok := applyStep(spec, cur, step, false)
				if !ok {
					continue
				}
				ns.node = e.To
				if e.To == start {
					if closeOK(spec, ns, step) {
						hit := reconstruct(pred, idx, startState, cur, step, start)
						if cycleMatches(hit, spec) {
							return hit, false
						}
					}
					continue
				}
				id := idx(ns)
				if visited[id] == 1 {
					continue
				}
				visited[id] = 1
				pred[id] = predEdge{prev: cur, rel: step, from: cur.node}
				queue = append(queue, ns)
			}
		}
	}
	return nil, false
}

func auxCardinality(spec cycleSpec) int {
	base := 1
	switch spec.family {
	case famG0:
		base = 1
	case famG1c, famGSingle, famG2:
		base = 2
	case famGNonadj:
		// firstWasRW (2) * lastWasRW (2) * rwCount 0,1,2 (3) = 12
		base = 12
	}
	if spec.needExtra || spec.needRealtime {
		base *= 2
	}
	return base
}

func familyBase(spec cycleSpec) uint32 {
	switch spec.family {
	case famG0:
		return 1
	case famG1c, famGSingle, famG2:
		return 2
	case famGNonadj:
		return 12
	}
	return 1
}

func markExtra(spec cycleSpec, aux uint32, step Rel) uint32 {
	base := familyBase(spec)
	seen := aux >= base
	fam := aux
	if seen {
		fam = aux - base
	}
	if spec.needRealtime && step == RelRT {
		seen = true
	}
	if spec.needExtra && !spec.needRealtime && step == RelProc {
		seen = true
	}
	if seen && (spec.needExtra || spec.needRealtime) {
		return fam + base
	}
	return fam
}

func familyAux(spec cycleSpec, aux uint32) uint32 {
	base := familyBase(spec)
	if aux >= base {
		return aux - base
	}
	return aux
}

func seenOffset(spec cycleSpec, aux uint32) uint32 {
	if aux >= familyBase(spec) {
		return familyBase(spec)
	}
	return 0
}

func hasExtra(spec cycleSpec, aux uint32) bool {
	if !spec.needExtra && !spec.needRealtime {
		return true
	}
	return aux >= familyBase(spec)
}

// expandMask yields the distinct relation bits we may take on a multi-relation edge.
// Non-anti and anti transitions are both considered when both bits are present.
func expandMask(mask, allowed Rel, fam cycleFamily) []Rel {
	var out []Rel
	nonAnti := mask & allowed &^ RelRW
	if fam == famG0 {
		nonAnti = mask & allowed & RelWW
		if mask&allowed&RelProc != 0 {
			out = append(out, RelProc)
		}
		if mask&allowed&RelRT != 0 {
			out = append(out, RelRT)
		}
		if nonAnti != 0 {
			out = append(out, RelWW)
		}
		return out
	}
	if nonAnti&RelWW != 0 {
		out = append(out, RelWW)
	}
	if fam != famG0 && nonAnti&RelWR != 0 {
		out = append(out, RelWR)
	}
	if mask&allowed&RelProc != 0 {
		out = append(out, RelProc)
	}
	if mask&allowed&RelRT != 0 {
		out = append(out, RelRT)
	}
	if fam != famG1c && mask&RelRW != 0 && allowed&RelRW != 0 {
		out = append(out, RelRW)
	}
	return out
}

func applyStep(spec cycleSpec, cur bfsState, step Rel, first bool) (bfsState, bool) {
	fam := spec.family
	switch fam {
	case famG0:
		return bfsState{aux: markExtra(spec, cur.aux, step)}, true
	case famG1c:
		if step == RelRW {
			return bfsState{}, false
		}
		aux := familyAux(spec, cur.aux)
		if step == RelWR {
			aux = 1
		}
		return bfsState{aux: markExtra(spec, aux+seenOffset(spec, cur.aux), step)}, true
	case famGSingle:
		used := familyAux(spec, cur.aux)
		if step == RelRW {
			if used == 1 {
				return bfsState{}, false
			}
			used = 1
		}
		return bfsState{aux: markExtra(spec, used+seenOffset(spec, cur.aux), step)}, true
	case famG2:
		aux := familyAux(spec, cur.aux)
		if step == RelRW {
			aux = 1
		}
		return bfsState{aux: markExtra(spec, aux+seenOffset(spec, cur.aux), step)}, true
	case famGNonadj:
		firstRW, lastRW, cnt := unpackNonadj(familyAux(spec, cur.aux))
		if first {
			firstRW = step == RelRW
			lastRW = firstRW
			if firstRW {
				cnt = 1
			} else {
				cnt = 0
			}
			return bfsState{aux: markExtra(spec, packNonadj(firstRW, lastRW, cnt)+seenOffset(spec, cur.aux), step)}, true
		}
		if step == RelRW {
			if lastRW {
				return bfsState{}, false
			}
			if cnt < 2 {
				cnt++
			}
			lastRW = true
		} else {
			lastRW = false
		}
		return bfsState{aux: markExtra(spec, packNonadj(firstRW, lastRW, cnt)+seenOffset(spec, cur.aux), step)}, true
	}
	return bfsState{}, false
}

func closeOK(spec cycleSpec, after bfsState, step Rel) bool {
	if !hasExtra(spec, after.aux) {
		return false
	}
	switch spec.family {
	case famG0:
		return true
	case famG1c:
		return familyAux(spec, after.aux)&1 == 1
	case famGSingle:
		return familyAux(spec, after.aux)&1 == 1
	case famG2:
		return familyAux(spec, after.aux)&1 == 1
	case famGNonadj:
		first, _, cnt := unpackNonadj(familyAux(spec, after.aux))
		if step == RelRW && first {
			return false
		}
		return cnt >= 2
	}
	_ = step
	return false
}

func packNonadj(first, last bool, cnt uint8) uint32 {
	var v uint32
	if first {
		v |= 1
	}
	if last {
		v |= 2
	}
	v |= uint32(cnt) << 2
	return v
}

func unpackNonadj(v uint32) (first, last bool, cnt uint8) {
	return v&1 != 0, v&2 != 0, uint8(v >> 2)
}

func reconstruct(pred []predEdge, idx func(bfsState) int, start bfsState, last bfsState, closeRel Rel, startNode uint32) *cycleHit {
	// Walk predecessors from last back to start.
	var revNodes []uint32
	var revRels []Rel
	cur := last
	revNodes = append(revNodes, cur.node)
	for cur.node != start.node || cur.aux != start.aux {
		p := pred[idx(cur)]
		revRels = append(revRels, p.rel)
		cur = p.prev
		revNodes = append(revNodes, cur.node)
		if len(revNodes) > len(pred)+2 {
			break
		}
	}
	// revNodes is last ... start. Reverse, then append start again as close.
	nodes := make([]uint32, 0, len(revNodes)+1)
	rels := make([]Rel, 0, len(revRels)+1)
	for i := len(revNodes) - 1; i >= 0; i-- {
		nodes = append(nodes, revNodes[i])
	}
	for i := len(revRels) - 1; i >= 0; i-- {
		rels = append(rels, revRels[i])
	}
	nodes = append(nodes, startNode)
	rels = append(rels, closeRel)
	return &cycleHit{nodes: nodes, rels: rels}
}

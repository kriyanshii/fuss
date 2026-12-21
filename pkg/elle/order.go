package elle

import "sort"

// addProcessEdges emits RelProc between consecutive graph-node
// completions on the same process.
func addProcessEdges(inf *inferred, b *graphBuilder) {
	last := make(map[int]uint32)
	have := make(map[int]bool)
	order := make([]int, len(inf.nodes))
	for i := range inf.nodes {
		order[i] = i
	}
	sort.Slice(order, func(i, j int) bool {
		return inf.nodes[order[i]].completeIdx < inf.nodes[order[j]].completeIdx
	})
	for _, i := range order {
		t := inf.nodes[i]
		id := uint32(i)
		if have[t.process] {
			b.add(last[t.process], id, RelProc)
		}
		last[t.process] = id
		have[t.process] = true
	}
}

type rtEvent struct {
	idx    int
	node   uint32
	invoke bool
}

// addRealtimeEdges emits a transitive reduction of real-time order
// using the minimal completed frontier.
func addRealtimeEdges(inf *inferred, b *graphBuilder) {
	if len(inf.nodes) == 0 {
		return
	}
	events := make([]rtEvent, 0, len(inf.nodes)*2)
	invokeOf := make([]int, len(inf.nodes))
	completeOf := make([]int, len(inf.nodes))
	for i, t := range inf.nodes {
		id := uint32(i)
		invokeOf[i] = t.invokeIdx
		completeOf[i] = t.completeIdx
		events = append(events, rtEvent{idx: t.invokeIdx, node: id, invoke: true})
		events = append(events, rtEvent{idx: t.completeIdx, node: id, invoke: false})
	}
	sort.Slice(events, func(i, j int) bool {
		a, b := events[i], events[j]
		if a.idx != b.idx {
			return a.idx < b.idx
		}
		if a.invoke != b.invoke {
			return a.invoke && !b.invoke
		}
		return a.node < b.node
	})

	frontier := make([]uint32, 0, 8)
	inFront := make([]uint8, len(inf.nodes))

	for _, ev := range events {
		if ev.invoke {
			for _, a := range frontier {
				if a != ev.node {
					b.add(a, ev.node, RelRT)
				}
			}
			continue
		}
		bInv := invokeOf[ev.node]
		kept := frontier[:0]
		for _, a := range frontier {
			if completeOf[a] < bInv {
				inFront[a] = 0
				continue
			}
			kept = append(kept, a)
		}
		frontier = kept
		if inFront[ev.node] == 0 {
			frontier = append(frontier, ev.node)
			inFront[ev.node] = 1
		}
	}
}

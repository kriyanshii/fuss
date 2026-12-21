package elle

import "fmt"

// pairedTxn is one invoke/completion pair. When the history omits
// invokes, invokeIdx == completeIdx.
type pairedTxn struct {
	process     int
	invokeIdx   int
	completeIdx int
	invoke      Op
	complete    Op
	hasInvoke   bool
}

type inferred struct {
	txns           []pairedTxn
	nodes          []pairedTxn // graph nodes: ok + observed info
	nodeOf         map[int]uint32
	abortedAppends map[string]map[int64]int
	infoAppends    map[string]map[int64]int
	observedInfo   map[int]struct{}
	version        map[string][]int64
	writer         map[string]map[int64]uint32
	keys           map[string]struct{}
}

func pairHistory(history []Op) []pairedTxn {
	// Assign missing indexes from position if the whole history looks unindexed.
	ops := history
	pending := make(map[int][]int) // process -> indexes into ops of unpaired invokes
	var txns []pairedTxn
	completions := 0
	invokes := 0
	for i := range ops {
		switch ops[i].Type {
		case OpInvoke:
			invokes++
			pending[ops[i].Process] = append(pending[ops[i].Process], i)
		case OpOk, OpFail, OpInfo:
			completions++
			t := pairedTxn{
				process:     ops[i].Process,
				completeIdx: ops[i].Index,
				complete:    ops[i],
				invokeIdx:   ops[i].Index,
			}
			q := pending[ops[i].Process]
			if len(q) > 0 {
				ii := q[0]
				pending[ops[i].Process] = q[1:]
				t.hasInvoke = true
				t.invoke = ops[ii]
				t.invokeIdx = ops[ii].Index
			}
			txns = append(txns, t)
		}
	}
	_ = invokes
	_ = completions
	return txns
}

func indexAppends(txns []pairedTxn) (aborted, info map[string]map[int64]int) {
	aborted = make(map[string]map[int64]int)
	info = make(map[string]map[int64]int)
	for _, t := range txns {
		var dst map[string]map[int64]int
		switch t.complete.Type {
		case OpFail:
			dst = aborted
		case OpInfo:
			dst = info
		default:
			continue
		}
		for _, mop := range t.complete.Value {
			if mop.Kind != MicroAppend {
				continue
			}
			m := dst[mop.Key]
			if m == nil {
				m = make(map[int64]int)
				dst[mop.Key] = m
			}
			m[mop.Append] = t.complete.Index
		}
	}
	return aborted, info
}

func inferGraph(history []Op) (*inferred, *graphBuilder, map[AnomalyKind][]Anomaly) {
	txns := pairHistory(history)
	aborted, infoIdx := indexAppends(txns)

	inf := &inferred{
		txns:           txns,
		nodeOf:         make(map[int]uint32),
		abortedAppends: aborted,
		infoAppends:    infoIdx,
		observedInfo:   make(map[int]struct{}),
		version:        make(map[string][]int64),
		writer:         make(map[string]map[int64]uint32),
		keys:           make(map[string]struct{}),
	}

	direct := detectDirect(txns, aborted)

	// Collect keys and observed values from ok reads.
	hasInfo := false
	for _, t := range txns {
		if t.complete.Type == OpInfo {
			hasInfo = true
			break
		}
	}
	observedVals := make(map[string]map[int64]struct{})
	readsByKey := make(map[string][][]int64)
	for _, t := range txns {
		for _, mop := range t.complete.Value {
			inf.keys[mop.Key] = struct{}{}
		}
		if t.complete.Type != OpOk {
			continue
		}
		for _, mop := range t.complete.Value {
			if mop.Kind != MicroRead {
				continue
			}
			readsByKey[mop.Key] = append(readsByKey[mop.Key], mop.Read)
			if !hasInfo {
				continue
			}
			m := observedVals[mop.Key]
			if m == nil {
				m = make(map[int64]struct{})
				observedVals[mop.Key] = m
			}
			for _, v := range mop.Read {
				m[v] = struct{}{}
			}
		}
	}

	// Promote info txns whose append appears in any observed read.
	for _, t := range txns {
		if t.complete.Type != OpInfo {
			continue
		}
		for _, mop := range t.complete.Value {
			if mop.Kind != MicroAppend {
				continue
			}
			if _, ok := observedVals[mop.Key][mop.Append]; ok {
				inf.observedInfo[t.complete.Index] = struct{}{}
				break
			}
		}
	}

	// Graph nodes: committed ok txns and observed info txns.
	for _, t := range txns {
		if t.complete.Type == OpOk {
			inf.nodes = append(inf.nodes, t)
			continue
		}
		if t.complete.Type == OpInfo {
			if _, ok := inf.observedInfo[t.complete.Index]; ok {
				inf.nodes = append(inf.nodes, t)
			}
		}
	}
	for i, t := range inf.nodes {
		inf.nodeOf[t.complete.Index] = uint32(i)
	}

	// Version order: longest compatible observed read per key.
	incompatible := false
	if _, ok := direct[AnomalyIncompatibleOrder]; ok {
		incompatible = true
	}
	for key, reads := range readsByKey {
		var longest []int64
		for _, r := range reads {
			if len(r) > len(longest) {
				longest = r
			}
		}
		if !incompatible {
			for _, r := range reads {
				if !isPrefix(r, longest) && !isPrefix(longest, r) {
					incompatible = true
					break
				}
				if len(r) == len(longest) && !int64sEqual(r, longest) {
					incompatible = true
					break
				}
			}
		}
		inf.version[key] = append([]int64(nil), longest...)
	}

	// Single-append keys with no reads: version is [x].
	appendCount := make(map[string]int)
	singleVal := make(map[string]int64)
	for _, t := range inf.nodes {
		for _, mop := range t.complete.Value {
			if mop.Kind != MicroAppend {
				continue
			}
			appendCount[mop.Key]++
			singleVal[mop.Key] = mop.Append
		}
	}
	for key, n := range appendCount {
		if n == 1 && len(inf.version[key]) == 0 {
			inf.version[key] = []int64{singleVal[key]}
		}
	}

	b := newGraphBuilder(uint32(len(inf.nodes)))
	if incompatible {
		return inf, b, direct
	}

	// writer[key][val] = node; keyWriters[key] = committed nodes that appended key.
	keyWriters := make(map[string][]uint32)
	for _, t := range inf.nodes {
		id := inf.nodeOf[t.complete.Index]
		for _, mop := range t.complete.Value {
			if mop.Kind != MicroAppend {
				continue
			}
			m := inf.writer[mop.Key]
			if m == nil {
				m = make(map[int64]uint32)
				inf.writer[mop.Key] = m
			}
			m[mop.Append] = id
			keyWriters[mop.Key] = appendUniqueU32(keyWriters[mop.Key], id)
		}
	}

	// Readers ending at each version, including empty reads.
	type readerAt struct {
		node uint32
		key  string
	}
	readersEnding := make(map[string]map[int64][]uint32) // key -> last val (or initSentinel) -> nodes
	emptyReaders := make(map[string][]uint32)
	finalRead := make(map[uint32]map[string][]int64) // node -> key -> last read list

	for _, t := range inf.nodes {
		if t.complete.Type != OpOk {
			continue
		}
		id := inf.nodeOf[t.complete.Index]
		last := make(map[string][]int64)
		for _, mop := range t.complete.Value {
			if mop.Kind != MicroRead {
				continue
			}
			last[mop.Key] = mop.Read
			if len(mop.Read) == 0 {
				emptyReaders[mop.Key] = appendUniqueU32(emptyReaders[mop.Key], id)
				continue
			}
			end := mop.Read[len(mop.Read)-1]
			m := readersEnding[mop.Key]
			if m == nil {
				m = make(map[int64][]uint32)
				readersEnding[mop.Key] = m
			}
			m[end] = appendUniqueU32(m[end], id)
		}
		finalRead[id] = last
	}

	for key, vers := range inf.version {
		writers := inf.writer[key]
		for i, v := range vers {
			w, ok := writers[v]
			if !ok {
				continue
			}
			if i > 0 {
				if pw, ok := writers[vers[i-1]]; ok && pw != w {
					b.add(pw, w, RelWW)
				}
			}
			for _, r := range readersEnding[key][v] {
				if r != w {
					b.add(w, r, RelWR)
				}
			}
			if i+1 < len(vers) {
				nw, ok := writers[vers[i+1]]
				if !ok {
					continue
				}
				for _, r := range readersEnding[key][v] {
					if r != nw {
						b.add(r, nw, RelRW)
					}
				}
			}
		}
		if len(vers) > 0 {
			if w0, ok := writers[vers[0]]; ok {
				for _, r := range emptyReaders[key] {
					if r != w0 {
						b.add(r, w0, RelRW)
					}
				}
			}
		}

		// Unobserved OpOk tail appends.
		observed := make(map[int64]struct{}, len(vers))
		for _, v := range vers {
			observed[v] = struct{}{}
		}
		var tails []uint32
		for _, id := range keyWriters[key] {
			t := inf.nodes[id]
			if t.complete.Type != OpOk {
				continue
			}
			for _, mop := range t.complete.Value {
				if mop.Kind == MicroAppend && mop.Key == key {
					if _, ok := observed[mop.Append]; !ok {
						tails = appendUniqueU32(tails, id)
						break
					}
				}
			}
		}
		if len(tails) == 0 {
			continue
		}
		var lastWriter uint32
		haveLast := false
		if len(vers) > 0 {
			if w, ok := writers[vers[len(vers)-1]]; ok {
				lastWriter = w
				haveLast = true
			}
		}
		// Readers whose final read of k was the longest prefix (or []).
		var frontier []uint32
		if len(vers) == 0 {
			frontier = emptyReaders[key]
		} else {
			frontier = readersEnding[key][vers[len(vers)-1]]
		}
		for _, tw := range tails {
			if haveLast && lastWriter != tw {
				b.add(lastWriter, tw, RelWW)
			}
			for _, r := range frontier {
				if r != tw {
					b.add(r, tw, RelRW)
				}
			}
		}
	}

	// Keys that never appeared in version (no reads, multiple unobserved writes).
	for key := range inf.keys {
		if _, ok := inf.version[key]; ok {
			continue
		}
		var tails []uint32
		for _, id := range keyWriters[key] {
			if inf.nodes[id].complete.Type != OpOk {
				continue
			}
			tails = append(tails, id)
		}
		for _, r := range emptyReaders[key] {
			for _, tw := range tails {
				if r != tw {
					b.add(r, tw, RelRW)
				}
			}
		}
	}

	lost := detectLostUpdates(inf)
	if len(lost) > 0 {
		direct[AnomalyLostUpdate] = append(direct[AnomalyLostUpdate], lost...)
	}
	_ = finalRead
	_ = readerAt{}
	return inf, b, direct
}

func detectLostUpdates(inf *inferred) []Anomaly {
	// key -> encoded first-read -> node ids that read that prefix and appended.
	type coll struct {
		nodes []uint32
		read  []int64
	}
	byKey := make(map[string]map[string]*coll)
	for _, t := range inf.nodes {
		if t.complete.Type != OpOk {
			continue
		}
		id := inf.nodeOf[t.complete.Index]
		firstRead := make(map[string][]int64)
		wrote := make(map[string]struct{})
		for _, mop := range t.complete.Value {
			switch mop.Kind {
			case MicroRead:
				if _, wroteAlready := wrote[mop.Key]; wroteAlready {
					continue
				}
				if _, ok := firstRead[mop.Key]; !ok {
					firstRead[mop.Key] = mop.Read
				}
			case MicroAppend:
				wrote[mop.Key] = struct{}{}
			}
		}
		for key := range wrote {
			rd, ok := firstRead[key]
			if !ok {
				continue
			}
			m := byKey[key]
			if m == nil {
				m = make(map[string]*coll)
				byKey[key] = m
			}
			lk := listKey(rd)
			c := m[lk]
			if c == nil {
				c = &coll{read: rd}
				m[lk] = c
			}
			c.nodes = appendUniqueU32(c.nodes, id)
		}
	}
	var out []Anomaly
	for key, m := range byKey {
		for _, c := range m {
			if len(c.nodes) < 2 {
				continue
			}
			out = append(out, Anomaly{
				Kind:   AnomalyLostUpdate,
				Key:    key,
				Detail: fmt.Sprintf("lost update on %s: %d transactions read %v and appended", key, len(c.nodes), c.read),
			})
		}
	}
	return out
}

func appendUniqueU32(s []uint32, v uint32) []uint32 {
	for _, x := range s {
		if x == v {
			return s
		}
	}
	return append(s, v)
}

package elle

import "fmt"

func readable(op Op) bool {
	return op.Type == OpOk || op.Type == OpInfo
}

func detectDirect(txns []pairedTxn, aborted map[string]map[int64]int) map[AnomalyKind][]Anomaly {
	out := make(map[AnomalyKind][]Anomaly)
	add := func(kind AnomalyKind, a Anomaly) {
		a.Kind = kind
		out[kind] = append(out[kind], a)
	}

	dup := newDupTracker(txns)
	for _, t := range txns {
		if !readable(t.complete) {
			continue
		}
		if a, ok := internalAnomaly(t); ok {
			add(AnomalyInternal, a)
		}
		if a, ok := futureReadAnomaly(t); ok {
			add(AnomalyG1c, a)
			add(AnomalyInternal, a)
		}
		for _, a := range duplicateAnomalies(t, dup) {
			add(AnomalyDuplicateElements, a)
		}
		if t.complete.Type == OpOk {
			for _, a := range g1aAnomalies(t, aborted) {
				add(AnomalyG1a, a)
			}
		}
	}

	inter := intermediateAppends(txns)
	for _, t := range txns {
		if t.complete.Type != OpOk {
			continue
		}
		for _, a := range g1bAnomalies(t, inter) {
			add(AnomalyG1b, a)
		}
	}

	for _, a := range incompatibleOrders(txns) {
		add(AnomalyIncompatibleOrder, a)
	}
	return out
}

func internalAnomaly(t pairedTxn) (Anomaly, bool) {
	// Track expected list per key: known full state, or unknown prefix
	// after a read we could not ground.
	type state struct {
		known bool
		owned bool
		vals  []int64
	}
	st := make(map[string]state)
	for _, mop := range t.complete.Value {
		switch mop.Kind {
		case MicroAppend:
			s, ok := st[mop.Key]
			if !ok {
				// First touch is an append: prefix unknown except the new tail.
				st[mop.Key] = state{known: false, owned: true, vals: []int64{mop.Append}}
				continue
			}
			if !s.owned {
				s.vals = append([]int64(nil), s.vals...)
				s.owned = true
			}
			s.vals = append(s.vals, mop.Append)
			st[mop.Key] = s
		case MicroRead:
			s, ok := st[mop.Key]
			if !ok {
				st[mop.Key] = state{known: true, vals: mop.Read}
				continue
			}
			if s.known {
				if !int64sEqual(s.vals, mop.Read) {
					return Anomaly{
						OpIndex: int64(t.complete.Index),
						Key:     mop.Key,
						Detail:  fmt.Sprintf("internal read of %s: got %v, expected %v", mop.Key, mop.Read, s.vals),
					}, true
				}
			} else {
				// Unknown prefix: the known suffix must match the read tail.
				if !hasSuffix(mop.Read, s.vals) {
					return Anomaly{
						OpIndex: int64(t.complete.Index),
						Key:     mop.Key,
						Detail:  fmt.Sprintf("internal read of %s: got %v, expected suffix %v", mop.Key, mop.Read, s.vals),
					}, true
				}
			}
			st[mop.Key] = state{known: true, vals: mop.Read}
		}
	}
	return Anomaly{}, false
}

func futureReadAnomaly(t pairedTxn) (Anomaly, bool) {
	// Scan prior reads for each append. Indexing every read element is
	// quadratic in list length and blows up 100k-txn histories.
	for i, mop := range t.complete.Value {
		if mop.Kind != MicroAppend {
			continue
		}
		for j := 0; j < i; j++ {
			prev := t.complete.Value[j]
			if prev.Kind != MicroRead || prev.Key != mop.Key {
				continue
			}
			for _, v := range prev.Read {
				if v == mop.Append {
					return Anomaly{
						OpIndex: int64(t.complete.Index),
						Key:     mop.Key,
						Detail:  fmt.Sprintf("future read of %s value %d", mop.Key, mop.Append),
					}, true
				}
			}
		}
	}
	return Anomaly{}, false
}

type dupTracker struct {
	stamp []uint32
	seen  map[int64]uint32
	gen   uint32
}

func newDupTracker(txns []pairedTxn) *dupTracker {
	var max int64
	dense := true
	for _, t := range txns {
		for _, mop := range t.complete.Value {
			switch mop.Kind {
			case MicroAppend:
				if mop.Append < 0 {
					dense = false
				} else if mop.Append > max {
					max = mop.Append
				}
			case MicroRead:
				for _, v := range mop.Read {
					if v < 0 {
						dense = false
					} else if v > max {
						max = v
					}
				}
			}
		}
	}
	d := &dupTracker{}
	if dense && max < 8_000_000 {
		d.stamp = make([]uint32, max+1)
	} else {
		d.seen = make(map[int64]uint32)
	}
	return d
}

func (d *dupTracker) seenVal(v int64) bool {
	if d.stamp != nil {
		if v < 0 || int(v) >= len(d.stamp) {
			return false
		}
		if d.stamp[v] == d.gen {
			return true
		}
		d.stamp[v] = d.gen
		return false
	}
	if d.seen[v] == d.gen {
		return true
	}
	d.seen[v] = d.gen
	return false
}

func duplicateAnomalies(t pairedTxn, dup *dupTracker) []Anomaly {
	var out []Anomaly
	appended := make(map[string]map[int64]struct{})
	for _, mop := range t.complete.Value {
		switch mop.Kind {
		case MicroRead:
			dup.gen++
			var dups []int64
			for _, v := range mop.Read {
				if dup.seenVal(v) {
					dups = append(dups, v)
				}
			}
			if len(dups) > 0 {
				out = append(out, Anomaly{
					OpIndex: int64(t.complete.Index),
					Key:     mop.Key,
					Detail:  fmt.Sprintf("duplicate elements %v in read of %s", dups, mop.Key),
				})
			}
		case MicroAppend:
			m := appended[mop.Key]
			if m == nil {
				m = make(map[int64]struct{})
				appended[mop.Key] = m
			}
			if _, ok := m[mop.Append]; ok {
				out = append(out, Anomaly{
					OpIndex: int64(t.complete.Index),
					Key:     mop.Key,
					Detail:  fmt.Sprintf("duplicate append of %d to %s", mop.Append, mop.Key),
				})
			}
			m[mop.Append] = struct{}{}
		}
	}
	return out
}

func g1aAnomalies(t pairedTxn, aborted map[string]map[int64]int) []Anomaly {
	var out []Anomaly
	for _, mop := range t.complete.Value {
		if mop.Kind != MicroRead {
			continue
		}
		failed := aborted[mop.Key]
		if failed == nil {
			continue
		}
		for _, v := range mop.Read {
			if writer, ok := failed[v]; ok {
				out = append(out, Anomaly{
					OpIndex: int64(t.complete.Index),
					Key:     mop.Key,
					Detail:  fmt.Sprintf("aborted read of %s=%d written by failed op %d", mop.Key, v, writer),
				})
			}
		}
	}
	return out
}

type intermediate struct {
	writer int
	key    string
	val    int64
}

func intermediateAppends(txns []pairedTxn) map[string]map[int64]intermediate {
	out := make(map[string]map[int64]intermediate)
	for _, t := range txns {
		if t.complete.Type != OpOk && t.complete.Type != OpInfo && t.complete.Type != OpFail {
			continue
		}
		final := make(map[string]int64)
		order := make([]MicroOp, 0)
		for _, mop := range t.complete.Value {
			if mop.Kind != MicroAppend {
				continue
			}
			if prev, ok := final[mop.Key]; ok {
				m := out[mop.Key]
				if m == nil {
					m = make(map[int64]intermediate)
					out[mop.Key] = m
				}
				m[prev] = intermediate{writer: t.complete.Index, key: mop.Key, val: prev}
			}
			final[mop.Key] = mop.Append
			order = append(order, mop)
		}
	}
	return out
}

func g1bAnomalies(t pairedTxn, inter map[string]map[int64]intermediate) []Anomaly {
	var out []Anomaly
	for _, mop := range t.complete.Value {
		if mop.Kind != MicroRead || len(mop.Read) == 0 {
			continue
		}
		last := mop.Read[len(mop.Read)-1]
		im, ok := inter[mop.Key][last]
		if !ok {
			continue
		}
		if im.writer == t.complete.Index {
			continue
		}
		out = append(out, Anomaly{
			OpIndex: int64(t.complete.Index),
			Key:     mop.Key,
			Detail:  fmt.Sprintf("intermediate read of %s=%d written by op %d", mop.Key, last, im.writer),
		})
	}
	return out
}

func incompatibleOrders(txns []pairedTxn) []Anomaly {
	reads := make(map[string][][]int64)
	for _, t := range txns {
		if t.complete.Type != OpOk && t.complete.Type != OpInfo {
			continue
		}
		for _, mop := range t.complete.Value {
			if mop.Kind != MicroRead || len(mop.Read) == 0 {
				continue
			}
			reads[mop.Key] = append(reads[mop.Key], mop.Read)
		}
	}
	var out []Anomaly
	for key, vals := range reads {
		var longest []int64
		for _, v := range vals {
			if len(v) > len(longest) {
				longest = v
			}
		}
		for _, v := range vals {
			if !isPrefix(v, longest) {
				out = append(out, Anomaly{
					Key:    key,
					Detail: fmt.Sprintf("incompatible reads of %s: %v vs %v", key, v, longest),
				})
				break
			}
		}
	}
	return out
}

func int64sEqual(a, b []int64) bool {
	if len(a) != len(b) {
		return false
	}
	for i := range a {
		if a[i] != b[i] {
			return false
		}
	}
	return true
}

func hasSuffix(list, suffix []int64) bool {
	if len(suffix) > len(list) {
		return false
	}
	off := len(list) - len(suffix)
	for i := range suffix {
		if list[off+i] != suffix[i] {
			return false
		}
	}
	return true
}

func isPrefix(a, b []int64) bool {
	if len(a) > len(b) {
		return false
	}
	for i := range a {
		if a[i] != b[i] {
			return false
		}
	}
	return true
}

func listKey(v []int64) string {
	if len(v) == 0 {
		return ""
	}
	b := make([]byte, 0, len(v)*4)
	for i, x := range v {
		if i > 0 {
			b = append(b, ',')
		}
		b = appendInt(b, x)
	}
	return string(b)
}

func appendInt(b []byte, x int64) []byte {
	if x == 0 {
		return append(b, '0')
	}
	neg := x < 0
	if neg {
		x = -x
		b = append(b, '-')
	}
	var tmp [20]byte
	i := len(tmp)
	for x > 0 {
		i--
		tmp[i] = byte('0' + x%10)
		x /= 10
	}
	return append(b, tmp[i:]...)
}

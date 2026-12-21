package elle

import (
	"math/rand"
	"testing"
)

func FuzzCheckSmallHistories(f *testing.F) {
	f.Add([]byte{1, 2, 3, 4, 5, 6, 7, 8})
	f.Add([]byte{9, 9, 9, 1, 2, 3})
	f.Fuzz(func(t *testing.T, data []byte) {
		h, corrupted := fuzzHistory(data)
		res := Check(h, Options{ConsistencyModels: []Model{ModelSerializable}})
		verifyWitnesses(t, h, res)
		if !corrupted && (!res.Valid || res.Unknown || len(res.Anomalies) > 0) {
			t.Fatalf("serial history with optional committed OpInfo rejected: %s\n%v", Explain(res), h)
		}
		if okOnly(h) && txnCount(h) <= 6 {
			serial := bruteSerializable(h)
			if serial && !res.Valid && !res.Unknown {
				t.Fatalf("serializable history rejected: %s\n%v", Explain(res), h)
			}
			if !serial && res.Valid {
				t.Fatalf("non-serializable history accepted: %s\n%v", Explain(res), h)
			}
		}
	})
}

func fuzzHistory(data []byte) ([]Op, bool) {
	if len(data) == 0 {
		data = []byte{1, 2, 3, 4}
	}
	rng := rand.New(rand.NewSource(int64(len(data))*1e9 + int64(data[0])))
	for _, b := range data {
		rng.Uint32()
		_ = b
	}
	// Mix the raw bytes into the seed more thoroughly.
	var seed int64
	for i, b := range data {
		seed = seed*131 + int64(b) + int64(i)
	}
	rng = rand.New(rand.NewSource(seed))
	n := 3 + rng.Intn(4) // 3..6
	keys := 2 + rng.Intn(2)
	procs := 2 + rng.Intn(2)
	next := make([]int64, keys)
	var h []Op
	idx := 0
	for i := 0; i < n; i++ {
		p := rng.Intn(procs)
		nops := 1 + rng.Intn(3)
		var mops []MicroOp
		for j := 0; j < nops; j++ {
			k := "k" + string(rune('0'+rng.Intn(keys)))
			if rng.Intn(2) == 0 {
				mops = append(mops, MicroOp{Kind: MicroRead, Key: k, Read: nil})
			} else {
				ki := int(k[1] - '0')
				next[ki]++
				mops = append(mops, MicroOp{Kind: MicroAppend, Key: k, Append: next[ki]})
			}
		}
		h = append(h, Op{Type: OpInvoke, Process: p, Index: idx, Value: mops})
		idx++
		typ := OpOk
		switch rng.Intn(10) {
		case 0:
			typ = OpFail
		case 1, 2:
			typ = OpInfo
		}
		compMops := append([]MicroOp(nil), mops...)
		h = append(h, Op{Type: typ, Process: p, Index: idx, Value: compMops})
		idx++
	}
	// Fill reads from a serial replay (including committed OpInfo txns whose
	// appends enter state while their own reads stay nil).
	fillReads(h, rng)
	// Corrupt a few reads so the corpus is not vacuously serializable.
	corrupted := false
	if rng.Intn(2) == 0 {
		for i := range h {
			if h[i].Type != OpOk {
				continue
			}
			for j, mop := range h[i].Value {
				if mop.Kind == MicroRead && rng.Intn(3) == 0 {
					h[i].Value[j].Read = nil
					corrupted = true
				}
			}
		}
	}
	return h, corrupted
}

func fillReads(h []Op, rng *rand.Rand) {
	state := map[string][]int64{}
	for i := range h {
		switch h[i].Type {
		case OpOk:
			for j, mop := range h[i].Value {
				if mop.Kind == MicroAppend {
					state[mop.Key] = append(state[mop.Key], mop.Append)
					continue
				}
				h[i].Value[j].Read = append([]int64(nil), state[mop.Key]...)
			}
		case OpInfo:
			// Randomly treat OpInfo txns as committed on the server (appends
			// take effect, while client-side reads remain unobserved nil).
			if rng.Intn(2) == 0 {
				for _, mop := range h[i].Value {
					if mop.Kind == MicroAppend {
						state[mop.Key] = append(state[mop.Key], mop.Append)
					}
				}
			}
		}
	}
}

func okOnly(h []Op) bool {
	for _, op := range h {
		if op.Type == OpFail || op.Type == OpInfo {
			return false
		}
	}
	return true
}

func txnCount(h []Op) int {
	n := 0
	for _, op := range h {
		if op.Type == OpOk {
			n++
		}
	}
	return n
}

func bruteSerializable(h []Op) bool {
	var txns []Op
	for _, op := range h {
		if op.Type == OpOk {
			txns = append(txns, op)
		}
	}
	n := len(txns)
	if n == 0 {
		return true
	}
	perm := make([]int, n)
	for i := range perm {
		perm[i] = i
	}
	var rec func(int) bool
	rec = func(i int) bool {
		if i == n {
			return execSerial(txns, perm)
		}
		for j := i; j < n; j++ {
			perm[i], perm[j] = perm[j], perm[i]
			if rec(i + 1) {
				return true
			}
			perm[i], perm[j] = perm[j], perm[i]
		}
		return false
	}
	return rec(0)
}

func execSerial(txns []Op, perm []int) bool {
	state := map[string][]int64{}
	for _, pi := range perm {
		for _, mop := range txns[pi].Value {
			if mop.Kind == MicroRead {
				if !int64sEqual(state[mop.Key], mop.Read) {
					return false
				}
				continue
			}
			state[mop.Key] = append(state[mop.Key], mop.Append)
		}
	}
	return true
}

type witnessTxn struct {
	typ      OpType
	process  int
	invoke   int
	complete int
	value    []MicroOp
}

func verifyWitnesses(t *testing.T, h []Op, res Result) {
	t.Helper()
	txns := witnessTxns(h)
	eligible := eligibleWriters(h, txns)
	for kind, list := range res.Anomalies {
		for _, a := range list {
			if kind == AnomalyLostUpdate {
				if !lostUpdateSupported(txns, a.Key) {
					t.Fatalf("unsupported lost-update on %s: %+v", a.Key, a)
				}
			}
			if len(a.Cycle) == 0 {
				continue
			}
			for i, e := range a.Cycle {
				next := a.Cycle[(i+1)%len(a.Cycle)]
				if e.ToTxn != next.FromTxn {
					t.Fatalf("%s cycle does not close at %d: %+v", kind, i, a.Cycle)
				}
				if e.Rel == 0 {
					t.Fatalf("%s cycle edge missing rel: %+v", kind, e)
				}
				if !edgeSupported(h, txns, eligible, e) {
					t.Fatalf("%s unsupported edge %+v in %s\nh=%+v", kind, e, ExplainCycle(a.Cycle), h)
				}
			}
			if !familyPredicate(kind, a.Cycle) {
				t.Fatalf("%s predicate failed: %s", kind, ExplainCycle(a.Cycle))
			}
		}
	}
}

func witnessTxns(h []Op) map[int]witnessTxn {
	pending := map[int][]Op{}
	out := map[int]witnessTxn{}
	for _, op := range h {
		switch op.Type {
		case OpInvoke:
			pending[op.Process] = append(pending[op.Process], op)
		case OpOk, OpFail, OpInfo:
			wt := witnessTxn{typ: op.Type, process: op.Process, invoke: op.Index, complete: op.Index, value: op.Value}
			if q := pending[op.Process]; len(q) > 0 {
				wt.invoke = q[0].Index
				pending[op.Process] = q[1:]
			}
			out[op.Index] = wt
		}
	}
	return out
}

func lostUpdateSupported(txns map[int]witnessTxn, key string) bool {
	counts := map[string]int{}
	for _, txn := range txns {
		if txn.typ != OpOk {
			continue
		}
		var firstRead []int64
		hasRead := false
		wrote := false
		for _, mop := range txn.value {
			if mop.Key != key {
				continue
			}
			switch mop.Kind {
			case MicroRead:
				if !wrote && !hasRead {
					firstRead = mop.Read
					hasRead = true
				}
			case MicroAppend:
				wrote = true
			}
		}
		if hasRead && wrote {
			lk := listKey(firstRead)
			counts[lk]++
			if counts[lk] >= 2 {
				return true
			}
		}
	}
	return false
}

func eligibleWriters(h []Op, txns map[int]witnessTxn) map[int]bool {
	observed := map[string]map[int64]struct{}{}
	for _, op := range h {
		if op.Type != OpOk {
			continue
		}
		for _, mop := range op.Value {
			if mop.Kind != MicroRead {
				continue
			}
			m := observed[mop.Key]
			if m == nil {
				m = map[int64]struct{}{}
				observed[mop.Key] = m
			}
			for _, v := range mop.Read {
				m[v] = struct{}{}
			}
		}
	}
	out := map[int]bool{}
	for idx, txn := range txns {
		if txn.typ == OpFail {
			continue
		}
		if txn.typ == OpOk {
			out[idx] = true
			continue
		}
		if txn.typ != OpInfo {
			continue
		}
		for _, mop := range txn.value {
			if mop.Kind != MicroAppend {
				continue
			}
			if _, ok := observed[mop.Key][mop.Append]; ok {
				out[idx] = true
				break
			}
		}
	}
	return out
}

func longestRead(h []Op, key string) []int64 {
	var longest []int64
	for _, op := range h {
		if op.Type != OpOk {
			continue
		}
		for _, mop := range op.Value {
			if mop.Kind == MicroRead && mop.Key == key && len(mop.Read) > len(longest) {
				longest = mop.Read
			}
		}
	}
	return longest
}

func versionOf(h []Op, txns map[int]witnessTxn, eligible map[int]bool, key string) []int64 {
	if vers := longestRead(h, key); len(vers) > 0 {
		return vers
	}
	count := 0
	var only int64
	for idx, txn := range txns {
		if !eligible[idx] {
			continue
		}
		for _, v := range appendsOn(txn, key) {
			count++
			only = v
		}
	}
	if count == 1 {
		return []int64{only}
	}
	return nil
}

func posIn(vers []int64, v int64) int {
	for i, x := range vers {
		if x == v {
			return i
		}
	}
	return -1
}

func appendsOn(txn witnessTxn, key string) []int64 {
	var out []int64
	for _, mop := range txn.value {
		if mop.Kind == MicroAppend && mop.Key == key {
			out = append(out, mop.Append)
		}
	}
	return out
}

func readsOn(txn witnessTxn, key string) [][]int64 {
	if txn.typ != OpOk {
		return nil
	}
	var out [][]int64
	for _, mop := range txn.value {
		if mop.Kind == MicroRead && mop.Key == key {
			out = append(out, mop.Read)
		}
	}
	return out
}

func unobservedTail(txn witnessTxn, key string, vers []int64) bool {
	if txn.typ != OpOk {
		return false
	}
	for _, y := range appendsOn(txn, key) {
		if posIn(vers, y) < 0 {
			return true
		}
	}
	return false
}

func containsVal(vs []int64, v int64) bool {
	return posIn(vs, v) >= 0
}

func edgeSupported(h []Op, txns map[int]witnessTxn, eligible map[int]bool, e EdgeExplain) bool {
	u, uok := txns[e.FromTxn]
	v, vok := txns[e.ToTxn]
	if !uok || !vok || u.typ == OpFail || v.typ == OpFail {
		return false
	}
	switch e.Rel {
	case RelProc:
		return u.process == v.process && u.complete < v.complete
	case RelRT:
		return u.complete < v.invoke
	case RelWR:
		if e.Key == "" || v.typ != OpOk || !eligible[e.FromTxn] {
			return false
		}
		wrote := appendsOn(u, e.Key)
		for _, rd := range readsOn(v, e.Key) {
			if len(rd) == 0 {
				continue
			}
			if containsVal(wrote, rd[len(rd)-1]) {
				return true
			}
		}
		return false
	case RelWW:
		if e.Key == "" || !eligible[e.FromTxn] || !eligible[e.ToTxn] {
			return false
		}
		vers := versionOf(h, txns, eligible, e.Key)
		for _, x := range appendsOn(u, e.Key) {
			for _, y := range appendsOn(v, e.Key) {
				px, py := posIn(vers, x), posIn(vers, y)
				if px >= 0 && py >= 0 && px < py {
					return true
				}
				if px >= 0 && unobservedTail(v, e.Key, vers) {
					return true
				}
			}
		}
		return false
	case RelRW:
		if e.Key == "" || u.typ != OpOk || !eligible[e.ToTxn] {
			return false
		}
		reads := readsOn(u, e.Key)
		if len(reads) == 0 {
			return false
		}
		vers := versionOf(h, txns, eligible, e.Key)
		for _, rd := range reads {
			for _, y := range appendsOn(v, e.Key) {
				if containsVal(rd, y) {
					continue
				}
				if len(rd) == 0 {
					if len(vers) == 0 && unobservedTail(v, e.Key, vers) {
						return true
					}
					if len(vers) > 0 && y == vers[0] {
						return true
					}
					continue
				}
				x := rd[len(rd)-1]
				px, py := posIn(vers, x), posIn(vers, y)
				if px >= 0 && py >= 0 && px < py {
					return true
				}
				if unobservedTail(v, e.Key, vers) {
					return true
				}
			}
		}
		return false
	default:
		return false
	}
}

func familyPredicate(kind AnomalyKind, cycle []EdgeExplain) bool {
	base, proc, rt := splitKind(kind)
	rw := 0
	prevRW, firstRW, adj := false, false, false
	sawWW, sawWR, sawRW, sawProc, sawRT := false, false, false, false, false
	for i, e := range cycle {
		switch e.Rel {
		case RelWW:
			sawWW = true
		case RelWR:
			sawWR = true
		case RelRW:
			sawRW = true
			rw++
			if i == 0 {
				firstRW = true
			}
			if prevRW {
				adj = true
			}
			prevRW = true
			continue
		case RelProc:
			sawProc = true
		case RelRT:
			sawRT = true
		default:
			return false
		}
		prevRW = false
	}
	if firstRW && len(cycle) > 0 && cycle[len(cycle)-1].Rel == RelRW {
		adj = true
	}
	if rt {
		if !sawRT {
			return false
		}
	} else if proc {
		if !sawProc || sawRT {
			return false
		}
	} else if sawProc || sawRT {
		return false
	}
	switch base {
	case AnomalyG0:
		return sawWW && !sawWR && !sawRW
	case AnomalyG1c:
		return sawWR && !sawRW
	case AnomalyGSingle:
		return rw == 1
	case AnomalyGNonadjacent:
		return rw >= 2 && !adj
	case AnomalyG2Item:
		return sawRW
	default:
		return false
	}
}

func splitKind(kind AnomalyKind) (AnomalyKind, bool, bool) {
	s := string(kind)
	switch {
	case len(s) > 9 && s[len(s)-9:] == "-realtime":
		return AnomalyKind(s[:len(s)-9]), false, true
	case len(s) > 8 && s[len(s)-8:] == "-process":
		return AnomalyKind(s[:len(s)-8]), true, false
	default:
		return kind, false, false
	}
}

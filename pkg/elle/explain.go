package elle

import (
	"fmt"
	"strings"
)

func (r Rel) String() string {
	if r == 0 {
		return "none"
	}
	var parts []string
	if r&RelWW != 0 {
		parts = append(parts, "ww")
	}
	if r&RelWR != 0 {
		parts = append(parts, "wr")
	}
	if r&RelRW != 0 {
		parts = append(parts, "rw")
	}
	if r&RelProc != 0 {
		parts = append(parts, "proc")
	}
	if r&RelRT != 0 {
		parts = append(parts, "rt")
	}
	return strings.Join(parts, "|")
}

// ExplainCycle formats a cycle witness as a copy-pasteable proof.
func ExplainCycle(edges []EdgeExplain) string {
	if len(edges) == 0 {
		return ""
	}
	var b strings.Builder
	for i, e := range edges {
		if i > 0 {
			b.WriteString(" ")
		}
		fmt.Fprintf(&b, "T%d -%s", e.FromTxn, e.Rel.String())
		if e.Key != "" {
			fmt.Fprintf(&b, "[%s]", e.Key)
		}
		fmt.Fprintf(&b, "-> T%d", e.ToTxn)
		if e.Reason != "" {
			fmt.Fprintf(&b, " (%s)", e.Reason)
		}
		if i+1 < len(edges) {
			b.WriteString(";")
		}
	}
	return b.String()
}

// Explain formats a Result as a human-readable report.
func Explain(res Result) string {
	var b strings.Builder
	switch {
	case res.Unknown:
		fmt.Fprintf(&b, "UNKNOWN: %s\n", res.UnknownReason)
	case res.Valid:
		b.WriteString("VALID\n")
	default:
		b.WriteString("INVALID\n")
	}
	if len(res.NotModels) > 0 {
		fmt.Fprintf(&b, "not-models: %s\n", joinModels(res.NotModels))
	}
	if len(res.ModelsPassed) > 0 {
		fmt.Fprintf(&b, "models-passed: %s\n", joinModels(res.ModelsPassed))
	}
	for _, kind := range anomalyOrder {
		list := res.Anomalies[kind]
		for _, a := range list {
			fmt.Fprintf(&b, "%s", kind)
			if a.Key != "" {
				fmt.Fprintf(&b, " key=%s", a.Key)
			}
			if a.OpIndex != 0 {
				fmt.Fprintf(&b, " op=%d", a.OpIndex)
			}
			if a.Detail != "" {
				fmt.Fprintf(&b, ": %s", a.Detail)
			}
			b.WriteByte('\n')
			if len(a.Cycle) > 0 {
				fmt.Fprintf(&b, "  %s\n", ExplainCycle(a.Cycle))
			}
		}
	}
	return b.String()
}

func joinModels(ms []Model) string {
	parts := make([]string, len(ms))
	for i, m := range ms {
		parts[i] = string(m)
	}
	return strings.Join(parts, ", ")
}

var anomalyOrder = []AnomalyKind{
	AnomalyInternal, AnomalyDuplicateElements, AnomalyIncompatibleOrder,
	AnomalyG1a, AnomalyG1b, AnomalyLostUpdate,
	AnomalyG0, AnomalyG0Process, AnomalyG0Realtime,
	AnomalyG1c, AnomalyG1cProcess, AnomalyG1cRealtime,
	AnomalyGSingle, AnomalyGSingleProcess, AnomalyGSingleRealtime,
	AnomalyGNonadjacent, AnomalyGNonadjacentProcess, AnomalyGNonadjacentRealtime,
	AnomalyG2Item, AnomalyG2ItemProcess, AnomalyG2ItemRealtime,
}

func explainHit(inf *inferred, hit cycleHit) []EdgeExplain {
	out := make([]EdgeExplain, 0, len(hit.rels))
	for i, rel := range hit.rels {
		from := hit.nodes[i]
		to := hit.nodes[i+1]
		out = append(out, explainEdge(inf, from, to, rel))
	}
	return out
}

func explainEdge(inf *inferred, from, to uint32, rel Rel) EdgeExplain {
	ft := inf.nodes[from]
	tt := inf.nodes[to]
	ex := EdgeExplain{
		FromTxn: ft.complete.Index,
		ToTxn:   tt.complete.Index,
		Rel:     rel,
	}
	switch rel {
	case RelProc:
		ex.Reason = fmt.Sprintf("process %d completed T%d before T%d", ft.process, ft.complete.Index, tt.complete.Index)
	case RelRT:
		ex.Reason = fmt.Sprintf("T%d completed at index %d before T%d invoked at index %d", ft.complete.Index, ft.completeIdx, tt.complete.Index, tt.invokeIdx)
	case RelWW:
		ex.Key, ex.Reason = explainWW(inf, from, to)
	case RelWR:
		ex.Key, ex.Reason = explainWR(inf, from, to)
	case RelRW:
		ex.Key, ex.Reason = explainRW(inf, from, to)
	default:
		ex.Reason = rel.String()
	}
	return ex
}

func explainWW(inf *inferred, from, to uint32) (string, string) {
	fromApp := appendsOf(inf.nodes[from])
	toApp := appendsOf(inf.nodes[to])
	for key, fvs := range fromApp {
		tvs, ok := toApp[key]
		if !ok {
			continue
		}
		vers := inf.version[key]
		for _, fv := range fvs {
			for _, tv := range tvs {
				fi, ti := indexOfVal(vers, fv), indexOfVal(vers, tv)
				if fi >= 0 && ti == fi+1 {
					return key, fmt.Sprintf("T%d appended %d before T%d appended %d on %s", inf.nodes[from].complete.Index, fv, inf.nodes[to].complete.Index, tv, key)
				}
				if fi >= 0 && ti < 0 && fi == len(vers)-1 && inf.nodes[to].complete.Type == OpOk {
					return key, fmt.Sprintf("unobserved tail: T%d appended %d after T%d appended %d on %s", inf.nodes[to].complete.Index, tv, inf.nodes[from].complete.Index, fv, key)
				}
			}
		}
	}
	return "", fmt.Sprintf("ww T%d -> T%d", inf.nodes[from].complete.Index, inf.nodes[to].complete.Index)
}

func explainWR(inf *inferred, from, to uint32) (string, string) {
	if inf.nodes[to].complete.Type != OpOk {
		return "", fmt.Sprintf("wr T%d -> T%d", inf.nodes[from].complete.Index, inf.nodes[to].complete.Index)
	}
	fromApp := appendsOf(inf.nodes[from])
	for _, mop := range inf.nodes[to].complete.Value {
		if mop.Kind != MicroRead || len(mop.Read) == 0 {
			continue
		}
		last := mop.Read[len(mop.Read)-1]
		for _, v := range fromApp[mop.Key] {
			if v == last {
				return mop.Key, fmt.Sprintf("T%d read %s ending at %d appended by T%d", inf.nodes[to].complete.Index, mop.Key, last, inf.nodes[from].complete.Index)
			}
		}
	}
	return "", fmt.Sprintf("wr T%d -> T%d", inf.nodes[from].complete.Index, inf.nodes[to].complete.Index)
}

func explainRW(inf *inferred, from, to uint32) (string, string) {
	toApp := appendsOf(inf.nodes[to])
	fromReads := readsOf(inf.nodes[from])
	for key, tvs := range toApp {
		rds, ok := fromReads[key]
		if !ok {
			continue
		}
		vers := inf.version[key]
		for _, tv := range tvs {
			ti := indexOfVal(vers, tv)
			for _, rd := range rds {
				if len(rd) == 0 && (ti == 0 || (ti < 0 && len(vers) == 0 && inf.nodes[to].complete.Type == OpOk)) {
					return key, fmt.Sprintf("T%d read empty %s; T%d appended %d", inf.nodes[from].complete.Index, key, inf.nodes[to].complete.Index, tv)
				}
				if len(rd) > 0 {
					end := rd[len(rd)-1]
					ei := indexOfVal(vers, end)
					if ti == ei+1 || (ti < 0 && ei == len(vers)-1 && inf.nodes[to].complete.Type == OpOk) {
						return key, fmt.Sprintf("T%d read %s ending at %d; T%d appended later value %d", inf.nodes[from].complete.Index, key, end, inf.nodes[to].complete.Index, tv)
					}
				}
			}
		}
	}
	return "", fmt.Sprintf("rw T%d -> T%d", inf.nodes[from].complete.Index, inf.nodes[to].complete.Index)
}

func appendsOf(t pairedTxn) map[string][]int64 {
	out := make(map[string][]int64)
	for _, mop := range t.complete.Value {
		if mop.Kind == MicroAppend {
			out[mop.Key] = append(out[mop.Key], mop.Append)
		}
	}
	return out
}

func readsOf(t pairedTxn) map[string][][]int64 {
	out := make(map[string][][]int64)
	if t.complete.Type != OpOk {
		return out
	}
	for _, mop := range t.complete.Value {
		if mop.Kind == MicroRead {
			out[mop.Key] = append(out[mop.Key], mop.Read)
		}
	}
	return out
}

func indexOfVal(vers []int64, v int64) int {
	for i, x := range vers {
		if x == v {
			return i
		}
	}
	return -1
}

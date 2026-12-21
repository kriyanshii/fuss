package gen

import (
	"testing"

	"github.com/kriyanshii/fuss/pkg/elle"
)

func TestHistoryDeterministic(t *testing.T) {
	cfg := Config{KeyCount: 6, Txns: 40, Processes: 3, MinOps: 1, MaxOps: 4}
	a := History(42, cfg)
	b := History(42, cfg)
	if len(a) != len(b) {
		t.Fatalf("len %d vs %d", len(a), len(b))
	}
	for i := range a {
		if a[i].Type != b[i].Type || a[i].Process != b[i].Process || a[i].Index != b[i].Index {
			t.Fatalf("op %d differs", i)
		}
	}
	c := History(43, cfg)
	if historiesEqual(a, c) {
		t.Fatal("different seeds produced identical histories")
	}
}

func historiesEqual(a, b []elle.Op) bool {
	if len(a) != len(b) {
		return false
	}
	for i := range a {
		if a[i].Type != b[i].Type || a[i].Process != b[i].Process || len(a[i].Value) != len(b[i].Value) {
			return false
		}
		for j := range a[i].Value {
			if a[i].Value[j].Kind != b[i].Value[j].Kind || a[i].Value[j].Key != b[i].Value[j].Key || a[i].Value[j].Append != b[i].Value[j].Append {
				return false
			}
		}
	}
	return true
}

func TestHistoryStrictSerializable(t *testing.T) {
	h := History(7, Config{KeyCount: 5, Txns: 50, Processes: 4, MinOps: 2, MaxOps: 5})
	res := elle.Check(h, elle.Options{})
	if !res.Valid || res.Unknown {
		t.Fatalf("generated history not strict-serializable: valid=%v unknown=%v anomalies=%v\n%s",
			res.Valid, res.Unknown, keysOf(res), elle.Explain(res))
	}
}

func TestHistoryUniqueAppends(t *testing.T) {
	h := History(9, Config{KeyCount: 4, Txns: 80, Processes: 2, MinOps: 1, MaxOps: 3})
	seen := map[string]map[int64]struct{}{}
	for _, op := range h {
		if op.Type != elle.OpOk {
			continue
		}
		for _, mop := range op.Value {
			if mop.Kind != elle.MicroAppend {
				continue
			}
			m := seen[mop.Key]
			if m == nil {
				m = map[int64]struct{}{}
				seen[mop.Key] = m
			}
			if _, ok := m[mop.Append]; ok {
				t.Fatalf("duplicate append %s=%d", mop.Key, mop.Append)
			}
			m[mop.Append] = struct{}{}
		}
	}
}

func TestHistoryRotatesKeys(t *testing.T) {
	const maxWrites = 4
	h := History(11, Config{KeyCount: 3, MaxWritesPerKey: maxWrites, Txns: 60, Processes: 2, MinOps: 2, MaxOps: 4})
	appends := map[string]int{}
	retired := map[string]struct{}{}
	live := map[string]struct{}{"k0": {}, "k1": {}, "k2": {}}
	nextID := 3
	for _, op := range h {
		if op.Type != elle.OpOk {
			continue
		}
		for _, mop := range op.Value {
			if _, ok := live[mop.Key]; !ok {
				t.Fatalf("used inactive key %s", mop.Key)
			}
			if mop.Kind == elle.MicroRead && len(mop.Read) > maxWrites {
				t.Fatalf("read %s length %d exceeds MaxWritesPerKey", mop.Key, len(mop.Read))
			}
			if mop.Kind != elle.MicroAppend {
				continue
			}
			appends[mop.Key]++
			if appends[mop.Key] > maxWrites {
				t.Fatalf("key %s appended %d times", mop.Key, appends[mop.Key])
			}
			if appends[mop.Key] == maxWrites {
				retired[mop.Key] = struct{}{}
				delete(live, mop.Key)
				fresh := "k" + itoa(nextID)
				nextID++
				live[fresh] = struct{}{}
			}
		}
	}
	if len(retired) == 0 {
		t.Fatal("expected at least one key rotation")
	}
}

func itoa(i int) string {
	if i == 0 {
		return "0"
	}
	var buf [12]byte
	n := len(buf)
	for i > 0 {
		n--
		buf[n] = byte('0' + i%10)
		i /= 10
	}
	return string(buf[n:])
}

func keysOf(res elle.Result) []elle.AnomalyKind {
	var out []elle.AnomalyKind
	for k, v := range res.Anomalies {
		if len(v) > 0 {
			out = append(out, k)
		}
	}
	return out
}

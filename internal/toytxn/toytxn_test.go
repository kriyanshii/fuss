package toytxn

import (
	"bytes"
	"encoding/json"
	"fmt"
	"io"
	"math/rand"
	"net/http"
	"net/http/httptest"
	"sync"
	"sync/atomic"
	"testing"

	"github.com/kriyanshii/fuss/pkg/elle"
)

func TestNewHandlerRejectsUnknownMode(t *testing.T) {
	if _, err := NewHandler("serializable"); err == nil {
		t.Fatal("expected unknown mode to fail")
	}
}

func TestHealthz(t *testing.T) {
	h, err := NewHandler(ModeNone)
	if err != nil {
		t.Fatal(err)
	}
	srv := httptest.NewServer(h)
	t.Cleanup(srv.Close)
	resp, err := http.Get(srv.URL + "/healthz")
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("status %d", resp.StatusCode)
	}
	var body map[string]bool
	if err := json.NewDecoder(resp.Body).Decode(&body); err != nil {
		t.Fatal(err)
	}
	if !body["ok"] {
		t.Fatalf("body %+v", body)
	}
}

func TestModesAgainstElle(t *testing.T) {
	cases := []struct {
		mode      string
		wantValid bool
		wantAny   []elle.AnomalyKind
	}{
		{mode: ModeNone, wantValid: true},
		{mode: ModeDirtyRead, wantAny: []elle.AnomalyKind{elle.AnomalyG1a, elle.AnomalyG1b}},
		{mode: ModeLostUpdate, wantAny: []elle.AnomalyKind{elle.AnomalyLostUpdate, elle.AnomalyGSingle, elle.AnomalyIncompatibleOrder}},
		{mode: ModeWriteSkew, wantAny: []elle.AnomalyKind{elle.AnomalyG2Item}},
		{mode: ModeLongFork, wantAny: []elle.AnomalyKind{elle.AnomalyGNonadjacent}},
	}
	for _, tc := range cases {
		t.Run(tc.mode, func(t *testing.T) {
			var last elle.Result
			attempts := 1
			if !tc.wantValid {
				attempts = 8
			}
			for seed := int64(1); seed <= int64(attempts); seed++ {
				last = runMode(t, tc.mode, seed)
				if tc.wantValid {
					if !last.Valid || last.Unknown {
						t.Fatalf("want valid, got %+v\n%s", last, elle.Explain(last))
					}
					return
				}
				if hasAny(last, tc.wantAny) {
					return
				}
			}
			t.Fatalf("missing %v in %v\n%s", tc.wantAny, keys(last), elle.Explain(last))
		})
	}
}

func runMode(t *testing.T, mode string, seed int64) elle.Result {
	t.Helper()
	h, err := NewHandler(mode)
	if err != nil {
		t.Fatal(err)
	}
	srv := httptest.NewServer(h)
	t.Cleanup(srv.Close)

	const (
		workers   = 8
		txns      = 240
		opsPerTxn = 4
		keyCount  = 4
		maxWrites = 32
	)
	hist := drive(t, srv.URL, seed, workers, txns, opsPerTxn, keyCount, maxWrites)
	return elle.Check(hist, elle.Options{ConsistencyModels: []elle.Model{elle.ModelStrictSerializable}})
}

func drive(t *testing.T, base string, seed int64, workers, txns, opsPerTxn, keyCount, maxWrites int) []elle.Op {
	t.Helper()
	client := srvClient()
	var (
		mu      sync.Mutex
		index   atomic.Int64
		issued  atomic.Int64
		nextVal = map[string]int64{}
		writes  = map[string]int{}
		active  = make([]string, keyCount)
		nextKey = keyCount
		history []elle.Op
		wg      sync.WaitGroup
	)
	for i := 0; i < keyCount; i++ {
		active[i] = fmt.Sprintf("k%d", i)
	}
	claim := func() int {
		return int(index.Add(1) - 1)
	}
	record := func(op elle.Op) {
		mu.Lock()
		history = append(history, op)
		mu.Unlock()
	}
	pickKey := func(rng *rand.Rand) string {
		mu.Lock()
		defer mu.Unlock()
		k := active[rng.Intn(len(active))]
		return k
	}
	nextAppend := func(k string) int64 {
		mu.Lock()
		defer mu.Unlock()
		nextVal[k]++
		writes[k]++
		v := nextVal[k]
		if writes[k] >= maxWrites {
			slot := -1
			for i, cur := range active {
				if cur == k {
					slot = i
					break
				}
			}
			if slot >= 0 {
				nk := fmt.Sprintf("k%d", nextKey)
				nextKey++
				active[slot] = nk
				nextVal[nk] = 0
				writes[nk] = 0
			}
		}
		return v
	}

	for w := 0; w < workers; w++ {
		wg.Add(1)
		go func(proc int) {
			defer wg.Done()
			rng := rand.New(rand.NewSource(seed + int64(proc) + 1))
			for {
				n := issued.Add(1)
				if n > int64(txns) {
					return
				}
				reqOps, invoke := planTxn(rng, pickKey, nextAppend, opsPerTxn, keyCount)
				record(elle.Op{Type: elle.OpInvoke, Process: proc, Index: claim(), Value: invoke})
				body, _ := json.Marshal(txnRequest{Ops: reqOps})
				resp, err := client.Post(base+"/txn", "application/json", bytes.NewReader(body))
				if err != nil {
					record(elle.Op{Type: elle.OpInfo, Process: proc, Index: claim(), Value: invoke})
					continue
				}
				payload, _ := io.ReadAll(resp.Body)
				resp.Body.Close()
				var out txnResponse
				if resp.StatusCode != http.StatusOK || json.Unmarshal(payload, &out) != nil {
					record(elle.Op{Type: elle.OpInfo, Process: proc, Index: claim(), Value: invoke})
					continue
				}
				completed := mopsFromWire(out.Ops)
				switch out.Status {
				case "ok":
					record(elle.Op{Type: elle.OpOk, Process: proc, Index: claim(), Value: completed})
				case "fail":
					record(elle.Op{Type: elle.OpFail, Process: proc, Index: claim(), Value: invoke})
				default:
					record(elle.Op{Type: elle.OpInfo, Process: proc, Index: claim(), Value: invoke})
				}
			}
		}(w)
	}
	wg.Wait()
	return history
}

func srvClient() *http.Client {
	return &http.Client{}
}

// planTxn builds a read-then-append transaction. Elle's G2-item and
// G-nonadjacent cycles show up when a transaction reads its keys before
// appending, so own writes do not rewrite the observed lists.
func planTxn(rng *rand.Rand, pickKey func(*rand.Rand) string, nextAppend func(string) int64, opsPerTxn, keyCount int) ([]wireOp, []elle.MicroOp) {
	nKeys := 2
	if keyCount < 2 {
		nKeys = 1
	}
	keys := make([]string, 0, nKeys)
	seen := map[string]bool{}
	for len(keys) < nKeys {
		k := pickKey(rng)
		if seen[k] {
			if len(seen) == keyCount {
				break
			}
			continue
		}
		seen[k] = true
		keys = append(keys, k)
	}
	reqOps := make([]wireOp, 0, opsPerTxn)
	invoke := make([]elle.MicroOp, 0, opsPerTxn)
	for _, k := range keys {
		reqOps = append(reqOps, wireOp{Op: "r", K: k})
		invoke = append(invoke, elle.MicroOp{Kind: elle.MicroRead, Key: k})
	}
	for len(reqOps) < opsPerTxn {
		k := keys[rng.Intn(len(keys))]
		v := nextAppend(k)
		raw, _ := json.Marshal(v)
		reqOps = append(reqOps, wireOp{Op: "append", K: k, V: raw})
		invoke = append(invoke, elle.MicroOp{Kind: elle.MicroAppend, Key: k, Append: v})
	}
	return reqOps, invoke
}

func mopsFromWire(ops []wireOp) []elle.MicroOp {
	out := make([]elle.MicroOp, 0, len(ops))
	for _, op := range ops {
		switch op.Op {
		case "r":
			var vals []int64
			_ = json.Unmarshal(op.V, &vals)
			out = append(out, elle.MicroOp{Kind: elle.MicroRead, Key: op.K, Read: vals})
		case "append":
			var v int64
			_ = json.Unmarshal(op.V, &v)
			out = append(out, elle.MicroOp{Kind: elle.MicroAppend, Key: op.K, Append: v})
		}
	}
	return out
}

func hasAny(res elle.Result, kinds []elle.AnomalyKind) bool {
	for _, k := range kinds {
		if len(res.Anomalies[k]) > 0 {
			return true
		}
	}
	return false
}

func keys(res elle.Result) []elle.AnomalyKind {
	var out []elle.AnomalyKind
	for k, v := range res.Anomalies {
		if len(v) > 0 {
			out = append(out, k)
		}
	}
	return out
}

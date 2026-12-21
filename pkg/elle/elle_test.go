package elle

import (
	"strings"
	"testing"
	"time"
)

func ok(proc, idx int, mops ...MicroOp) Op {
	return Op{Type: OpOk, Process: proc, Index: idx, Value: mops}
}
func inv(proc, idx int, mops ...MicroOp) Op {
	return Op{Type: OpInvoke, Process: proc, Index: idx, Value: mops}
}
func fail(proc, idx int, mops ...MicroOp) Op {
	return Op{Type: OpFail, Process: proc, Index: idx, Value: mops}
}
func info(proc, idx int, mops ...MicroOp) Op {
	return Op{Type: OpInfo, Process: proc, Index: idx, Value: mops}
}
func rd(k string, vs ...int64) MicroOp { return MicroOp{Kind: MicroRead, Key: k, Read: vs} }
func ap(k string, v int64) MicroOp     { return MicroOp{Kind: MicroAppend, Key: k, Append: v} }

func has(res Result, k AnomalyKind) bool { return len(res.Anomalies[k]) > 0 }

func TestCleanStrictSerializable(t *testing.T) {
	h := []Op{
		inv(0, 0, ap("x", 1)),
		ok(0, 1, ap("x", 1)),
		inv(1, 2, rd("x", 1)),
		ok(1, 3, rd("x", 1)),
	}
	res := Check(h, Options{})
	if !res.Valid || res.Unknown {
		t.Fatalf("want valid SS, got %+v\n%s", res, Explain(res))
	}
}

func TestInternalMissingOwnWrite(t *testing.T) {
	h := []Op{ok(0, 0, ap("x", 1), rd("x"))}
	res := Check(h, Options{})
	if !has(res, AnomalyInternal) {
		t.Fatalf("missing internal: %s", Explain(res))
	}
}

func TestInternalRegression(t *testing.T) {
	h := []Op{ok(0, 0, rd("x", 1), rd("x"))}
	res := Check(h, Options{})
	if !has(res, AnomalyInternal) {
		t.Fatalf("missing internal regression: %s", Explain(res))
	}
}

func TestFutureReadG1c(t *testing.T) {
	h := []Op{ok(0, 0, rd("x", 1), ap("x", 1))}
	res := Check(h, Options{})
	if !has(res, AnomalyG1c) {
		t.Fatalf("missing G1c future read: %s", Explain(res))
	}
}

func TestDuplicateElements(t *testing.T) {
	h := []Op{ok(0, 0, rd("x", 1, 1))}
	res := Check(h, Options{})
	if !has(res, AnomalyDuplicateElements) {
		t.Fatalf("missing duplicate-elements: %s", Explain(res))
	}
}

func TestG1aAbortedRead(t *testing.T) {
	h := []Op{
		fail(0, 0, ap("x", 1)),
		ok(1, 1, rd("x", 1)),
	}
	res := Check(h, Options{})
	if !has(res, AnomalyG1a) {
		t.Fatalf("missing G1a: %s", Explain(res))
	}
}

func TestG1bIntermediateRead(t *testing.T) {
	h := []Op{
		ok(0, 0, ap("x", 1), ap("x", 2)),
		ok(1, 1, rd("x", 1)),
	}
	res := Check(h, Options{})
	if !has(res, AnomalyG1b) {
		t.Fatalf("missing G1b: %s", Explain(res))
	}
}

func TestIncompatibleOrder(t *testing.T) {
	h := []Op{
		ok(0, 0, rd("x", 1, 2)),
		ok(1, 1, rd("x", 1, 3)),
	}
	res := Check(h, Options{})
	if !has(res, AnomalyIncompatibleOrder) {
		t.Fatalf("missing incompatible-order: %s", Explain(res))
	}
}

func TestG0WriteCycle(t *testing.T) {
	h := []Op{
		ok(0, 0, ap("x", 1), ap("y", 1)),
		ok(1, 1, ap("y", 2), ap("x", 2)),
		ok(2, 2, rd("x", 1, 2), rd("y", 2, 1)),
	}
	res := Check(h, Options{})
	if !has(res, AnomalyG0) {
		t.Fatalf("missing G0: %s", Explain(res))
	}
}

func TestG1cCycle(t *testing.T) {
	// T0 writes x=1, T1 reads x=1 and writes y=1, T0 reads y=1. wr cycle.
	h := []Op{
		ok(0, 0, ap("x", 1), rd("y", 1)),
		ok(1, 1, rd("x", 1), ap("y", 1)),
	}
	res := Check(h, Options{})
	if !has(res, AnomalyG1c) {
		t.Fatalf("missing G1c cycle: %s", Explain(res))
	}
}

func TestGSingleReadSkew(t *testing.T) {
	// T0 reads x=[], y=[]; T1 appends x=1, y=1; T0 sees neither?
	// Classic G-single: T1 writes x then y; T2 reads y then x but misses y?
	// T_w: append x=1; append y=1
	// T_r: read y=[1]; read x=[]
	// wr T_w -> T_r on y; rw T_r -> T_w on x. One rw.
	h := []Op{
		ok(0, 0, ap("x", 1), ap("y", 1)),
		ok(1, 1, rd("y", 1), rd("x")),
	}
	res := Check(h, Options{})
	if !has(res, AnomalyGSingle) {
		t.Fatalf("missing G-single: %s", Explain(res))
	}
	if has(res, AnomalyGNonadjacent) {
		t.Fatalf("G-single must not be reported as G-nonadjacent: %s", Explain(res))
	}
}

func TestG2ItemWriteSkew(t *testing.T) {
	h := []Op{
		ok(0, 0, rd("x"), rd("y"), ap("x", 1)),
		ok(1, 1, rd("x"), rd("y"), ap("y", 1)),
	}
	res := Check(h, Options{ConsistencyModels: []Model{ModelSnapshotIsolation}})
	if !has(res, AnomalyG2Item) {
		t.Fatalf("missing G2-item: %s", Explain(res))
	}
	if has(res, AnomalyGNonadjacent) {
		t.Fatalf("adjacent rw write-skew must not be G-nonadjacent: %s", Explain(res))
	}
	if !res.Valid {
		t.Fatalf("SI should allow write skew: %s", Explain(res))
	}
	ss := Check(h, Options{})
	if ss.Valid {
		t.Fatalf("strict-serializable should reject write skew")
	}
}

func TestLostUpdate(t *testing.T) {
	h := []Op{
		ok(0, 0, rd("x"), ap("x", 1)),
		ok(1, 1, rd("x"), ap("x", 2)),
	}
	res := Check(h, Options{})
	if !has(res, AnomalyLostUpdate) {
		t.Fatalf("missing lost-update: %s", Explain(res))
	}
}

func TestGNonadjacentWrapAroundNotAdjacent(t *testing.T) {
	// Adjacent wrap-around rw edges must not be classified as G-nonadjacent.
	h := []Op{
		ok(0, 0, rd("x"), rd("y"), ap("x", 1)),
		ok(1, 1, rd("x"), rd("y"), ap("y", 1)),
	}
	res := Check(h, Options{})
	if has(res, AnomalyGNonadjacent) {
		t.Fatalf("wrap-around adjacent rw classified as G-nonadjacent: %s", Explain(res))
	}
}

func TestInfoObservedVsUnobserved(t *testing.T) {
	observed := []Op{
		info(0, 0, ap("x", 1)),
		ok(1, 1, rd("x", 1)),
	}
	res := Check(observed, Options{})
	if res.Unknown {
		t.Fatalf("observed info: %s", Explain(res))
	}

	unobs := []Op{
		info(0, 0, ap("x", 1)),
		ok(1, 1, rd("x"), ap("x", 2)),
		ok(2, 2, rd("x", 2)),
	}
	res = Check(unobs, Options{})
	if has(res, AnomalyG1a) {
		t.Fatalf("unobserved info must not be treated as aborted: %s", Explain(res))
	}
}

func TestUnobservedTailAppendLostUpdate(t *testing.T) {
	h := []Op{
		ok(0, 0, rd("x"), ap("x", 1)),
		ok(1, 1, rd("x"), ap("x", 2)),
		ok(2, 2, rd("x", 1)),
	}
	res := Check(h, Options{})
	if !has(res, AnomalyLostUpdate) && !has(res, AnomalyGSingle) && !has(res, AnomalyG2Item) {
		t.Fatalf("unobserved tail should surface P4/G-single: %s", Explain(res))
	}
}

func TestEmptyReadAntiDependency(t *testing.T) {
	h := []Op{
		ok(0, 0, rd("x")),
		ok(1, 1, ap("x", 1)),
		ok(2, 2, rd("x", 1)),
	}
	res := Check(h, Options{})
	if !res.Valid {
		t.Fatalf("empty read then append then observe should be SS: %s", Explain(res))
	}
}

func TestMultiRelationEdge(t *testing.T) {
	// Same pair can carry ww|wr|rt; cycle search must not collapse bits.
	h := []Op{
		inv(0, 0, ap("x", 1)),
		ok(0, 1, ap("x", 1)),
		inv(1, 2, rd("x", 1), ap("x", 2)),
		ok(1, 3, rd("x", 1), ap("x", 2)),
		inv(0, 4, rd("x", 1)),
		ok(0, 5, rd("x", 1)),
	}
	res := Check(h, Options{})
	if res.Valid {
		t.Fatalf("stale process read should fail SS: %s", Explain(res))
	}
}

func TestRealtimeStaleRead(t *testing.T) {
	h := []Op{
		inv(0, 0, ap("x", 1)),
		ok(0, 1, ap("x", 1)),
		inv(1, 2, rd("x")),
		ok(1, 3, rd("x")),
	}
	res := Check(h, Options{})
	if res.Valid {
		t.Fatalf("stale realtime read should fail SS: %s", Explain(res))
	}
	ser := Check(h, Options{ConsistencyModels: []Model{ModelSerializable}})
	if !ser.Valid {
		t.Fatalf("stale read can still be serializable: %s", Explain(ser))
	}
}

func TestSCCTimeoutUnknown(t *testing.T) {
	h := []Op{
		ok(0, 0, rd("x"), rd("y"), ap("x", 1)),
		ok(1, 1, rd("x"), rd("y"), ap("y", 1)),
	}
	res := Check(h, Options{
		ConsistencyModels:  []Model{ModelReadUncommitted},
		CycleSearchTimeout: time.Nanosecond,
	})
	if res.Valid {
		t.Fatalf("timeout must not report Valid: %s", Explain(res))
	}
	if !res.Unknown || res.UnknownReason != "cycle search timeout" {
		t.Fatalf("want Unknown timeout, got valid=%v unknown=%v reason=%q stats=%+v\n%s",
			res.Valid, res.Unknown, res.UnknownReason, res.Stats, Explain(res))
	}
	if res.Stats.TimedOutSCCs == 0 {
		t.Fatalf("TimedOutSCCs=0")
	}
}

func TestParseJSONHistoryJepsenAndNative(t *testing.T) {
	jepsen := `{"type":"ok","f":"txn","process":1,"index":2,"value":[["r","k1",[1,2]],["append","k2",3],["r",7,null]]}`
	ops, err := ParseJSONHistory(strings.NewReader(jepsen))
	if err != nil {
		t.Fatal(err)
	}
	if len(ops) != 1 || ops[0].Process != 1 || ops[0].Value[2].Key != "7" || len(ops[0].Value[2].Read) != 0 {
		t.Fatalf("parsed %+v", ops)
	}
	arr := `[{"type":"ok","process":0,"index":0,"value":[{"kind":"append","key":"x","append":1}]}]`
	ops, err = ParseJSONHistory(strings.NewReader(arr))
	if err != nil || len(ops) != 1 || ops[0].Value[0].Append != 1 {
		t.Fatalf("native parse %+v %v", ops, err)
	}
}

func TestCompletionOnlyHistory(t *testing.T) {
	h := []Op{ok(0, 0, ap("x", 1)), ok(1, 1, rd("x", 1))}
	res := Check(h, Options{})
	if !res.Valid {
		t.Fatalf("completion-only SS failed: %s", Explain(res))
	}
}

func TestOpInfoCommittedNilReadNoFalsePositive(t *testing.T) {
	// T1 (OpInfo) has unobserved nil reads alongside an append that commits
	// and is observed by T2. Its nil reads must not emit rw edges, lost-update,
	// or internal anomalies.
	h := []Op{
		inv(0, 0, rd("k0"), ap("k0", 1), ap("k1", 1)),
		ok(0, 1, rd("k0"), ap("k0", 1), ap("k1", 1)),
		inv(1, 2, rd("k0"), rd("k1"), ap("k0", 2), rd("k0")),
		info(1, 3, rd("k0"), rd("k1"), ap("k0", 2), rd("k0")),
		inv(2, 4, rd("k0"), rd("k1")),
		ok(2, 5, rd("k0", 1, 2), rd("k1", 1)),
	}
	res := Check(h, Options{ConsistencyModels: []Model{ModelStrictSerializable}})
	if !res.Valid || res.Unknown || len(res.Anomalies) > 0 {
		t.Fatalf("committed OpInfo with nil reads falsely flagged: valid=%v unknown=%v anomalies=%+v\n%s",
			res.Valid, res.Unknown, res.Anomalies, Explain(res))
	}
}

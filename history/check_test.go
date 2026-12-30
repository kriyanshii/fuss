package history

import (
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

func TestPorcupineInfoOpenUntilEnd(t *testing.T) {
	// The info put times out at 20, but the old value is still visible at 28
	// and the new value shows up at 40. That is legal only if the timed-out
	// put stays open until the history ends.
	open := []OpRecord{
		{Process: 1, Op: OpPut, Key: "k", Value: "v1", CallNS: 0, ReturnNS: 10, Status: StatusOK},
		{Process: 2, Op: OpPut, Key: "k", Value: "v2", CallNS: 15, ReturnNS: 20, Status: StatusInfo},
		{Process: 3, Op: OpGet, Key: "k", Value: "v1", CallNS: 22, ReturnNS: 28, Status: StatusOK},
		{Process: 4, Op: OpGet, Key: "k", Value: "v2", CallNS: 40, ReturnNS: 50, Status: StatusOK},
	}
	if got := CheckPorcupine(open, time.Second); got.Kind != PorcupinePass {
		t.Fatalf("open info put: %s", got.Kind)
	}

	// A value cannot be read before its put was invoked, even if that put
	// later times out.
	early := []OpRecord{
		{Process: 1, Op: OpGet, Key: "k", Value: "v2", CallNS: 6, ReturnNS: 8, Status: StatusOK},
		{Process: 2, Op: OpPut, Key: "k", Value: "v2", CallNS: 10, ReturnNS: 12, Status: StatusInfo},
	}
	if got := CheckPorcupine(early, time.Second); got.Kind != PorcupineIllegal {
		t.Fatalf("get before invoke: %s", got.Kind)
	}

	// A definite failed put did not take effect.
	failed := []OpRecord{
		{Process: 1, Op: OpPut, Key: "k", Value: "v2", CallNS: 0, ReturnNS: 10, Status: StatusFail},
		{Process: 2, Op: OpGet, Key: "k", Value: "", CallNS: 20, ReturnNS: 30, Status: StatusOK},
	}
	if got := CheckPorcupine(failed, time.Second); got.Kind != PorcupinePass {
		t.Fatalf("failed put then absent get: %s", got.Kind)
	}
	seen := []OpRecord{
		{Process: 1, Op: OpPut, Key: "k", Value: "v2", CallNS: 0, ReturnNS: 10, Status: StatusFail},
		{Process: 2, Op: OpGet, Key: "k", Value: "v2", CallNS: 20, ReturnNS: 30, Status: StatusOK},
	}
	if got := CheckPorcupine(seen, time.Second); got.Kind != PorcupineIllegal {
		t.Fatalf("failed put then value: %s", got.Kind)
	}
}

func TestFailureWindowNamesIllegalGet(t *testing.T) {
	ops := []OpRecord{
		{Process: 1, Op: OpPut, Key: "k", Value: "a", Target: "node0", CallNS: 0, ReturnNS: 10, Status: StatusOK},
		{Process: 2, Op: OpGet, Key: "k", Value: "", Target: "node1", CallNS: 20, ReturnNS: 30, Status: StatusOK},
	}
	report := CheckPorcupine(ops, time.Second)
	if report.Kind != PorcupineIllegal {
		t.Fatalf("kind %s", report.Kind)
	}
	w, ok := report.FailureWindow(ops)
	if !ok {
		t.Fatal("no failure window")
	}
	if w.Key != "k" || w.Illegal < 0 || w.Illegal >= len(w.Ops) {
		t.Fatalf("%+v", w)
	}
	ill := w.Ops[w.Illegal]
	if ill.Op != OpGet || ill.Value != "" || ill.Target != "node1" {
		t.Fatalf("illegal %+v window %+v", ill, w.Ops)
	}
	if len(w.Ops) < 2 || len(w.Ops) > 6 {
		t.Fatalf("window len %d", len(w.Ops))
	}
}

func TestFailureWindowEarliestIllegalKey(t *testing.T) {
	ops := []OpRecord{
		{Process: 1, Op: OpPut, Key: "b", Value: "1", CallNS: 0, ReturnNS: 10, Status: StatusOK},
		{Process: 2, Op: OpGet, Key: "b", Value: "", CallNS: 20, ReturnNS: 30, Status: StatusOK},
		{Process: 3, Op: OpPut, Key: "a", Value: "1", CallNS: 1000, ReturnNS: 1010, Status: StatusOK},
		{Process: 4, Op: OpGet, Key: "a", Value: "", CallNS: 1020, ReturnNS: 1030, Status: StatusOK},
	}
	report := CheckPorcupine(ops, time.Second)
	if report.Kind != PorcupineIllegal {
		t.Fatalf("kind %s", report.Kind)
	}
	w, ok := report.FailureWindow(ops)
	if !ok {
		t.Fatal("no failure window")
	}
	if w.Key != "b" {
		t.Fatalf("key %s, want b", w.Key)
	}
	ill := w.Ops[w.Illegal]
	if ill.Op != OpGet || ill.Key != "b" || ill.CallNS != 20 || ill.ReturnNS != 30 {
		t.Fatalf("illegal %+v", ill)
	}
}

func TestPorcupineIllegalWritesHTML(t *testing.T) {
	ops := []OpRecord{
		{Process: 1, Op: OpPut, Key: "k", Value: "a", CallNS: 0, ReturnNS: 10, Status: StatusOK},
		{Process: 2, Op: OpGet, Key: "k", Value: "", CallNS: 20, ReturnNS: 30, Status: StatusOK},
	}
	report := CheckPorcupine(ops, time.Second)
	if report.Kind != PorcupineIllegal {
		t.Fatalf("kind %s", report.Kind)
	}
	if report.Err != nil {
		t.Fatal(report.Err)
	}
	if !strings.Contains(strings.ToLower(string(report.HTML)), "html") {
		t.Fatalf("html %d bytes", len(report.HTML))
	}
	path := filepath.Join(t.TempDir(), "porcupine.html")
	if err := report.WriteHTML(path); err != nil {
		t.Fatal(err)
	}
	body, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(strings.ToLower(string(body)), "html") {
		t.Fatalf("file %d bytes", len(body))
	}
}

func TestPorcupineTimeoutKeepsHTML(t *testing.T) {
	// One completed put keeps the history eligible for Porcupine. The
	// overlapping info writes are what can blow the timeout.
	ops := []OpRecord{{
		Process: 0, Op: OpPut, Key: "other", Value: "seed",
		CallNS: 0, ReturnNS: 1, Status: StatusOK,
	}}
	for i := 0; i < 18; i++ {
		ops = append(ops, OpRecord{
			Process:  i + 1,
			Op:       OpPut,
			Key:      "k",
			Value:    "v",
			CallNS:   int64(i),
			ReturnNS: 100,
			Status:   StatusInfo,
		})
	}
	report := CheckPorcupine(ops, time.Nanosecond)
	switch report.Kind {
	case PorcupineTimeout:
		if len(report.HTML) == 0 {
			t.Fatal("timeout produced no html")
		}
		path := filepath.Join(t.TempDir(), "sub", "porcupine.html")
		if err := report.WriteHTML(path); err != nil {
			t.Fatal(err)
		}
	case PorcupinePass, PorcupineIllegal:
		// A fast machine can finish before the timeout. The illegal path
		// covers VisualizePath; this case only forbids a silent timeout.
	default:
		t.Fatalf("kind %s", report.Kind)
	}
}

func TestCheckSet(t *testing.T) {
	ops := []OpRecord{
		{Op: OpPut, Key: "k", Value: "a", CallNS: 1, ReturnNS: 10, Status: StatusOK},
		{Op: OpPut, Key: "k", Value: "b", CallNS: 11, ReturnNS: 20, Status: StatusOK},
		{Op: OpPut, Key: "k", Value: "c", CallNS: 21, ReturnNS: 30, Status: StatusInfo},
	}
	if kind, _ := CheckSet(ops, []Observation{{Key: "k", Value: "b", Status: StatusOK}}); kind != "pass" {
		t.Fatalf("latest: %s", kind)
	}
	if kind, _ := CheckSet(ops, []Observation{{Key: "k", Value: "c", Status: StatusOK}}); kind != "pass" {
		t.Fatalf("info overwrite: %s", kind)
	}
	if kind, _ := CheckSet(ops, []Observation{{Key: "k", Value: "a", Status: StatusOK}}); kind != "fail" {
		t.Fatalf("stale: %s", kind)
	}
	if kind, _ := CheckSet(ops, []Observation{{Key: "k", Absent: true, Status: StatusOK}}); kind != "fail" {
		t.Fatalf("absent: %s", kind)
	}
	if kind, _ := CheckSet(nil, nil); kind != "pass" {
		t.Fatalf("no writes: %s", kind)
	}
	if kind, _ := CheckSet(ops, []Observation{{Key: "k", Status: StatusInfo}}); kind != "unknown" {
		t.Fatalf("indeterminate: %s", kind)
	}
}

func TestCheckSetInfoPutAfterAck(t *testing.T) {
	ops := []OpRecord{
		{Op: OpPut, Key: "k", Value: "v0", CallNS: 1, ReturnNS: 5, Status: StatusOK},
		{Op: OpPut, Key: "k", Value: "v1", CallNS: 10, ReturnNS: 20, Status: StatusOK},
		{Op: OpPut, Key: "k", Value: "v2", CallNS: 15, ReturnNS: 25, Status: StatusInfo},
	}
	if kind, reason := CheckSet(ops, []Observation{{Key: "k", Value: "v2", Status: StatusOK}}); kind != "pass" {
		t.Fatalf("info value: %s %s", kind, reason)
	}
	if kind, reason := CheckSet(ops, []Observation{{Key: "k", Value: "v1", Status: StatusOK}}); kind != "pass" {
		t.Fatalf("acked value: %s %s", kind, reason)
	}
	kind, reason := CheckSet(ops, []Observation{{Key: "k", Value: "v0", Status: StatusOK}})
	if kind != "fail" || !strings.Contains(reason, "v1") {
		t.Fatalf("older value: %s %s", kind, reason)
	}
	early := []OpRecord{
		{Op: OpPut, Key: "k", Value: "v2", CallNS: 1, ReturnNS: 8, Status: StatusInfo},
		{Op: OpPut, Key: "k", Value: "v1", CallNS: 10, ReturnNS: 20, Status: StatusOK},
	}
	if kind, reason := CheckSet(early, []Observation{{Key: "k", Value: "v2", Status: StatusOK}}); kind != "pass" {
		t.Fatalf("info write stays open until the end of history: %s %s", kind, reason)
	}
}

func TestPorcupineFoundEmptyValue(t *testing.T) {
	found := []OpRecord{
		{Process: 1, Op: OpPut, Key: "k", Value: "", CallNS: 1, ReturnNS: 2, Status: StatusOK},
		{Process: 2, Op: OpGet, Key: "k", Value: "", Found: true, CallNS: 3, ReturnNS: 4, Status: StatusOK},
	}
	if got := CheckPorcupine(found, time.Second); got.Kind != PorcupinePass {
		t.Fatalf("found empty value: %s", got.Kind)
	}

	missing := []OpRecord{
		{Process: 1, Op: OpPut, Key: "k", Value: "", CallNS: 1, ReturnNS: 2, Status: StatusOK},
		{Process: 2, Op: OpGet, Key: "k", Value: "", CallNS: 3, ReturnNS: 4, Status: StatusOK},
	}
	if got := CheckPorcupine(missing, time.Second); got.Kind != PorcupineIllegal {
		t.Fatalf("missing after empty write: %s", got.Kind)
	}

	versionedFound := []OpRecord{
		{Process: 1, Op: OpPut, Key: "k", Value: "", Version: new(int64(1)), CallNS: 1, ReturnNS: 2, Status: StatusOK},
		{Process: 2, Op: OpGet, Key: "k", Value: "", Found: true, Version: new(int64(1)), CallNS: 3, ReturnNS: 4, Status: StatusOK},
	}
	if got := CheckPorcupine(versionedFound, time.Second); got.Kind != PorcupinePass {
		t.Fatalf("versioned found empty value: %s", got.Kind)
	}

	versionedMissing := []OpRecord{
		{Process: 1, Op: OpPut, Key: "k", Value: "", Version: new(int64(1)), CallNS: 1, ReturnNS: 2, Status: StatusOK},
		{Process: 2, Op: OpGet, Key: "k", Value: "", Version: new(int64(1)), CallNS: 3, ReturnNS: 4, Status: StatusOK},
	}
	if got := CheckPorcupine(versionedMissing, time.Second); got.Kind != PorcupineIllegal {
		t.Fatalf("versioned missing after empty write: %s", got.Kind)
	}

	legacyMissing := []byte(`{"process":1,"op":"put","key":"k","value":"","call_ns":1,"return_ns":2,"status":"ok"}
{"process":2,"op":"get","key":"k","value":"","call_ns":3,"return_ns":4,"status":"ok"}`)
	ops, err := ReadJSONL(strings.NewReader(string(legacyMissing)))
	if err != nil {
		t.Fatal(err)
	}
	if len(ops) != 2 || !ops[1].IsAbsent() {
		t.Fatalf("legacy decode: %+v", ops)
	}
	if got := CheckPorcupine(ops, time.Second); got.Kind != PorcupineIllegal {
		t.Fatalf("legacy missing after empty write: %s", got.Kind)
	}

	lost := []OpRecord{
		{Process: 1, Op: OpPut, Key: "k", Value: "v", CallNS: 1, ReturnNS: 2, Status: StatusOK},
		{Process: 2, Op: OpGet, Key: "k", Value: "", CallNS: 3, ReturnNS: 4, Status: StatusOK},
	}
	if got := CheckPorcupine(lost, time.Second); got.Kind != PorcupineIllegal {
		t.Fatalf("missing after acknowledged write: %s", got.Kind)
	}
}

func TestOpRecordLegacyFoundJSON(t *testing.T) {
	legacyMissing := []byte(`{"process":2,"op":"get","key":"k","value":"","call_ns":3,"return_ns":4,"status":"ok"}`)
	var missing OpRecord
	if err := json.Unmarshal(legacyMissing, &missing); err != nil {
		t.Fatal(err)
	}
	if missing.Found || !missing.IsAbsent() {
		t.Fatalf("legacy missing get: %+v", missing)
	}

	legacyFound := []byte(`{"process":2,"op":"get","key":"k","value":"v","call_ns":3,"return_ns":4,"status":"ok"}`)
	var found OpRecord
	if err := json.Unmarshal(legacyFound, &found); err != nil {
		t.Fatal(err)
	}
	if found.Found || found.IsAbsent() || found.Value != "v" {
		t.Fatalf("legacy found get: %+v", found)
	}

	explicit := []byte(`{"process":2,"op":"get","key":"k","value":"","found":true,"call_ns":3,"return_ns":4,"status":"ok"}`)
	var empty OpRecord
	if err := json.Unmarshal(explicit, &empty); err != nil {
		t.Fatal(err)
	}
	if !empty.Found || empty.IsAbsent() || empty.Value != "" {
		t.Fatalf("explicit found empty get: %+v", empty)
	}

	ops, err := ReadJSONL(strings.NewReader(string(legacyMissing) + "\n" + string(explicit) + "\n"))
	if err != nil {
		t.Fatal(err)
	}
	if len(ops) != 2 || !ops[0].IsAbsent() || ops[1].IsAbsent() || !ops[1].Found {
		t.Fatalf("jsonl decode: %+v", ops)
	}
}

func TestCheckPorcupineInfoOnlyIsEmpty(t *testing.T) {
	ops := []OpRecord{
		{Process: 1, Op: OpPut, Key: "k", Value: "v1", CallNS: 1, ReturnNS: 2, Status: StatusInfo},
		{Process: 2, Op: OpGet, Key: "k", Value: "v1", CallNS: 3, ReturnNS: 4, Status: StatusInfo},
	}
	if got := CheckPorcupine(ops, time.Second); got.Kind != PorcupineEmpty {
		t.Fatalf("info-only history: %s, want empty", got.Kind)
	}
	if got := CheckPorcupine(nil, time.Second); got.Kind != PorcupineEmpty {
		t.Fatalf("nil history: %s", got.Kind)
	}
}

func TestCheckSetEarlierInfoWriteCanOverwrite(t *testing.T) {
	// A timed-out put stays open until the end of the history, so an
	// earlier info put(k, v1) can linearize after a later ok put(k, v2).
	ops := []OpRecord{
		{Op: OpPut, Key: "k", Value: "v1", CallNS: 1, ReturnNS: 5, Status: StatusInfo},
		{Op: OpPut, Key: "k", Value: "v2", CallNS: 10, ReturnNS: 20, Status: StatusOK},
	}
	if kind, reason := CheckSet(ops, []Observation{{Key: "k", Value: "v1", Status: StatusOK}}); kind != "pass" {
		t.Fatalf("earlier info put: %s %s", kind, reason)
	}
	if kind, reason := CheckSet(ops, []Observation{{Key: "k", Value: "v2", Status: StatusOK}}); kind != "pass" {
		t.Fatalf("acked value: %s %s", kind, reason)
	}
	if kind, reason := CheckSet(ops, []Observation{{Key: "k", Value: "other", Status: StatusOK}}); kind != "fail" {
		t.Fatalf("unexplained value: %s %s", kind, reason)
	}
}

func TestCheckFinalValues(t *testing.T) {
	amnesia := []OpRecord{
		{Op: OpPut, Key: "k", Value: "v1", CallNS: 1, ReturnNS: 10, Status: StatusOK},
	}
	if kind, reason := CheckFinalValues(amnesia, []Observation{{Key: "k", Absent: true, Status: StatusOK}}); kind != "fail" {
		t.Fatalf("unanimous amnesia: %s %s", kind, reason)
	}
	if kind, reason := CheckFinalValues(amnesia, []Observation{{Key: "k", Value: "v1", Status: StatusOK}}); kind != "pass" {
		t.Fatalf("acked value: %s %s", kind, reason)
	}

	concurrent := []OpRecord{
		{Op: OpPut, Key: "k", Value: "a", CallNS: 10, ReturnNS: 30, Status: StatusOK},
		{Op: OpPut, Key: "k", Value: "b", CallNS: 20, ReturnNS: 40, Status: StatusOK},
	}
	if kind, reason := CheckFinalValues(concurrent, []Observation{{Key: "k", Value: "a", Status: StatusOK}}); kind != "pass" {
		t.Fatalf("concurrent first writer: %s %s", kind, reason)
	}
	if kind, reason := CheckFinalValues(concurrent, []Observation{{Key: "k", Value: "b", Status: StatusOK}}); kind != "pass" {
		t.Fatalf("concurrent second writer: %s %s", kind, reason)
	}

	superseded := []OpRecord{
		{Op: OpPut, Key: "k", Value: "old", CallNS: 1, ReturnNS: 15, Status: StatusOK},
		{Op: OpPut, Key: "k", Value: "new", CallNS: 20, ReturnNS: 40, Status: StatusOK},
	}
	if kind, reason := CheckFinalValues(superseded, []Observation{{Key: "k", Value: "old", Status: StatusOK}}); kind != "fail" {
		t.Fatalf("superseded value: %s %s", kind, reason)
	}

	info := []OpRecord{
		{Op: OpPut, Key: "k", Value: "acked", CallNS: 10, ReturnNS: 20, Status: StatusOK},
		{Op: OpPut, Key: "k", Value: "late", CallNS: 15, ReturnNS: 18, Status: StatusInfo},
	}
	if kind, reason := CheckFinalValues(info, []Observation{{Key: "k", Value: "late", Status: StatusOK}}); kind != "pass" {
		t.Fatalf("late info write: %s %s", kind, reason)
	}
	if kind, reason := CheckFinalValues(info, []Observation{{Key: "k", Absent: true, Status: StatusOK}}); kind != "fail" {
		t.Fatalf("info write does not excuse amnesia: %s %s", kind, reason)
	}

	failedCAS := []OpRecord{
		{Op: OpPut, Key: "k", Value: "kept", CallNS: 1, ReturnNS: 10, Status: StatusOK},
		{Op: OpCas, Key: "k", Value: "rejected", OldValue: "other", CallNS: 11, ReturnNS: 20, Status: StatusFail},
	}
	if kind, reason := CheckFinalValues(failedCAS, []Observation{{Key: "k", Value: "kept", Status: StatusOK}}); kind != "pass" {
		t.Fatalf("failed CAS superseded prior put: %s %s", kind, reason)
	}
	if kind, reason := CheckFinalValues(failedCAS, []Observation{{Key: "k", Value: "rejected", Status: StatusOK}}); kind != "fail" {
		t.Fatalf("failed CAS entered allowed set: %s %s", kind, reason)
	}

	if kind, _ := CheckFinalValues(nil, nil); kind != "pass" {
		t.Fatalf("no writes: %s", kind)
	}
	if kind, _ := CheckFinalValues(amnesia, nil); kind != "unknown" {
		t.Fatalf("missing read-back: %s", kind)
	}
}

func TestExpandPorcupineValueSupportPruning(t *testing.T) {
	ver := func(n int64) *int64 { return &n }

	t.Run("drops StatusInfo OpGet unconditionally", func(t *testing.T) {
		ops := []OpRecord{
			{Key: "k1", Op: OpPut, Value: "v1", Status: StatusOK, CallNS: 10, ReturnNS: 20},
			{Key: "k1", Op: OpGet, Status: StatusInfo, CallNS: 25, ReturnNS: 30},
		}
		for _, versioned := range []bool{false, true} {
			expanded, _ := expandPorcupine(ops, versioned)
			if len(expanded) != 1 {
				t.Fatalf("versioned=%v: got %d ops, want 1 (StatusInfo OpGet dropped)", versioned, len(expanded))
			}
		}
	})

	t.Run("prunes unobserved StatusInfo puts on unversioned pure PUT/GET keys", func(t *testing.T) {
		ops := []OpRecord{
			{Key: "k1", Op: OpPut, Value: "v1", Status: StatusOK, CallNS: 10, ReturnNS: 20},
			{Key: "k1", Op: OpPut, Value: "v_unseen_1", Status: StatusInfo, CallNS: 25, ReturnNS: 30},
			{Key: "k1", Op: OpPut, Value: "v_seen", Status: StatusInfo, CallNS: 26, ReturnNS: 31},
			{Key: "k1", Op: OpGet, Value: "v_seen", Status: StatusOK, CallNS: 40, ReturnNS: 50},
		}
		expanded, _ := expandPorcupine(ops, false)
		if len(expanded) != 3 {
			t.Fatalf("got %d ops, want 3 (unobserved StatusInfo PUT pruned)", len(expanded))
		}
	})

	t.Run("keeps empty-string StatusInfo put when GET observes empty", func(t *testing.T) {
		ops := []OpRecord{
			{Key: "k1", Op: OpPut, Value: "v1", Status: StatusOK, CallNS: 10, ReturnNS: 20},
			{Key: "k1", Op: OpPut, Value: "", Status: StatusInfo, CallNS: 25, ReturnNS: 30},
			{Key: "k1", Op: OpGet, Value: "", Found: true, Status: StatusOK, CallNS: 40, ReturnNS: 50},
		}
		expanded, _ := expandPorcupine(ops, false)
		if len(expanded) != 3 {
			t.Fatalf("got %d ops, want 3 (empty StatusInfo PUT must be kept when GET sees empty)", len(expanded))
		}
	})

	t.Run("prunes empty-string StatusInfo put when GET is absent", func(t *testing.T) {
		ops := []OpRecord{
			{Key: "k1", Op: OpPut, Value: "v1", Status: StatusOK, CallNS: 10, ReturnNS: 20},
			{Key: "k1", Op: OpPut, Value: "", Status: StatusInfo, CallNS: 25, ReturnNS: 30},
			{Key: "k1", Op: OpGet, Value: "", Status: StatusOK, CallNS: 40, ReturnNS: 50},
		}
		expanded, _ := expandPorcupine(ops, false)
		if len(expanded) != 2 {
			t.Fatalf("got %d ops, want 2 (absent GET must not observe empty)", len(expanded))
		}
	})

	t.Run("versioned guard retains unobserved StatusInfo put for version counter bump", func(t *testing.T) {
		ops := []OpRecord{
			{Key: "k1", Op: OpPut, Value: "v1", Version: ver(1), Status: StatusOK, CallNS: 10, ReturnNS: 20},
			{Key: "k1", Op: OpPut, Value: "v_unseen", Status: StatusInfo, CallNS: 25, ReturnNS: 30},
			{Key: "k1", Op: OpPut, Value: "v3", Version: ver(3), Status: StatusOK, CallNS: 40, ReturnNS: 50},
			{Key: "k1", Op: OpGet, Value: "v3", Version: ver(3), Status: StatusOK, CallNS: 60, ReturnNS: 70},
		}
		expanded, _ := expandPorcupine(ops, true)
		if len(expanded) != 4 {
			t.Fatalf("versioned key: got %d ops, want 4 (must NOT prune StatusInfo PUT)", len(expanded))
		}
	})

	t.Run("CAS guard retains unobserved StatusInfo put on keys with CAS", func(t *testing.T) {
		ops := []OpRecord{
			{Key: "k1", Op: OpPut, Value: "v1", Status: StatusOK, CallNS: 10, ReturnNS: 20},
			{Key: "k1", Op: OpPut, Value: "v_unseen", Status: StatusInfo, CallNS: 25, ReturnNS: 30},
			{Key: "k1", Op: OpCas, OldValue: "v1", Value: "v2", Status: StatusOK, CallNS: 40, ReturnNS: 50},
		}
		expanded, _ := expandPorcupine(ops, false)
		if len(expanded) != 3 {
			t.Fatalf("CAS key: got %d ops, want 3 (must NOT prune StatusInfo PUT)", len(expanded))
		}
	})

	t.Run("20 unobserved StatusInfo puts during blackhole collapse without PorcupineTimeout", func(t *testing.T) {
		ops := []OpRecord{
			{Key: "k1", Op: OpPut, Value: "v0", Status: StatusOK, CallNS: 10, ReturnNS: 20},
		}
		for i := 0; i < 20; i++ {
			ops = append(ops, OpRecord{
				Key:      "k1",
				Op:       OpPut,
				Value:    fmt.Sprintf("dropped-%d", i),
				Status:   StatusInfo,
				CallNS:   int64(30 + i),
				ReturnNS: int64(100 + i),
			})
		}
		ops = append(ops, OpRecord{
			Key: "k1", Op: OpGet, Value: "v0", Status: StatusOK, CallNS: 200, ReturnNS: 210,
		})

		expanded, _ := expandPorcupine(ops, false)
		if len(expanded) != 2 {
			t.Fatalf("got %d ops, want 2 after collapsing 20 unobserved StatusInfo writes", len(expanded))
		}

		res := CheckPorcupine(ops, 2*time.Second)
		if res.Kind != PorcupinePass {
			t.Fatalf("expected linearizable PASS, got %+v", res)
		}
	})
}

func TestCheckEventually(t *testing.T) {
	ops := []OpRecord{
		{Process: 1, Op: OpGet, CallNS: 50, Status: StatusOK},
		{Process: 1, Op: OpPut, CallNS: 100, Status: StatusFail},
		{Process: 2, Op: OpGet, CallNS: 110, Status: StatusOK},
		{Process: 1, Op: OpPut, CallNS: 120, Status: StatusOK},
		{Process: 2, Op: OpGet, CallNS: 130, Status: StatusFail},
		{Process: 1, Op: OpGet, CallNS: 200, Status: StatusOK},
	}
	if kind, _ := CheckEventually(ops, 100, 200, 2); kind != "pass" {
		t.Fatalf("streak 2: %s", kind)
	}
	if kind, _ := CheckEventually(ops, 100, 200, 3); kind != "fail" {
		t.Fatalf("streak 3: %s", kind)
	}
	if kind, _ := CheckEventually(ops, 100, 200, 0); kind != "pass" {
		t.Fatalf("default n: %s", kind)
	}
	if kind, _ := CheckEventually(nil, 100, 200, 1); kind != "fail" {
		t.Fatalf("empty window: %s", kind)
	}
}

func TestCheckEventuallyWithThresholds(t *testing.T) {
	ops := []OpRecord{
		{CallNS: 99, Status: StatusOK},
		{CallNS: 200, Status: StatusOK},
	}
	for call := int64(100); call < 110; call += 2 {
		ops = append(ops,
			OpRecord{CallNS: call, Status: StatusOK},
			OpRecord{CallNS: call + 1, Status: StatusFail},
		)
	}
	ops = append(ops, OpRecord{CallNS: 110, Status: StatusInfo})
	for _, tc := range []struct {
		name  string
		n     int
		minOK int
		want  string
	}{
		{"interleaved successes", 0, 5, "pass"},
		{"too few total successes", 0, 6, "fail"},
		{"both thresholds met", 1, 5, "pass"},
		{"streak requirement missed", 2, 5, "fail"},
		{"total requirement missed", 1, 6, "fail"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			got, reason := CheckEventuallyWithThresholds(ops, 100, 200, tc.n, tc.minOK)
			if got != tc.want {
				t.Fatalf("kind = %s (%s), want %s", got, reason, tc.want)
			}
			if got == "fail" && (!strings.Contains(reason, "quiet streak 1") || !strings.Contains(reason, "total ok 5")) {
				t.Fatalf("missing observed counts: %s", reason)
			}
		})
	}
}

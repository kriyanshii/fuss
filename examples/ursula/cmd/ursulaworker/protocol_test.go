package main

import (
	"context"
	"encoding/json"
	"net/http/httptest"
	"os"
	"path/filepath"
	"testing"
)

func TestProtocolFamiliesHitFloors(t *testing.T) {
	mock := newMockUrsula()
	srv := httptest.NewServer(mock)
	defer srv.Close()
	dir := t.TempDir()
	w, err := NewWorker(Config{Endpoints: []string{srv.URL}, Mode: "protocol", TrialDir: dir})
	if err != nil {
		t.Fatal(err)
	}
	ctx := context.Background()
	for i := 0; i < 3; i++ {
		resp := w.doProtocolPut(ctx, kvRequest{ID: int64(i + 1), Target: srv.URL, TimeoutMS: 2000})
		if resp.Status != "ok" {
			t.Fatalf("put %d status=%s err=%s", i, resp.Status, resp.Error)
		}
	}
	results, err := EvaluateProtocol(dir, srv.URL, "")
	if err != nil {
		t.Fatal(err)
	}
	for _, r := range results {
		if !r.Passed {
			t.Fatalf("%s failed: %s", r.Name, r.Detail)
		}
	}
}

func TestVerifyDetectsDuplicateDedupe(t *testing.T) {
	mock := newMockUrsula()
	srv := httptest.NewServer(mock)
	defer srv.Close()
	dir := t.TempDir()
	stream := "w1-dedupe-0"
	mock.mu.Lock()
	mock.streams[stream] = &mockStream{records: []string{"DEDUPE:1:0:0", "DEDUPE:1:0:0"}}
	mock.mu.Unlock()
	writeLedger(t, dir, ledgerEvent{Kind: "closed_ok", Stream: "w1-close-0"})
	writeLedger(t, dir, ledgerEvent{Kind: "dedupe_ok", Stream: stream, Token: "DEDUPE:1:0:0"})
	writeLedger(t, dir, ledgerEvent{Kind: "dedupe_replay", Stream: stream})
	writeLedger(t, dir, ledgerEvent{Kind: "conflict_probe", Stream: "w1-cond-0"})
	writeLedger(t, dir, ledgerEvent{Kind: "cond_ok", Stream: "w1-cond-0", Token: "COND_OK:00000000000000000000"})
	mock.mu.Lock()
	mock.streams["w1-close-0"] = &mockStream{records: []string{"CLOSED:1:0"}, closed: true}
	mock.streams["w1-cond-0"] = &mockStream{records: []string{"COND_OK:00000000000000000000"}, seq: formatSeq(0)}
	mock.mu.Unlock()

	results, err := EvaluateProtocol(dir, srv.URL, "")
	if err != nil {
		t.Fatal(err)
	}
	if passed(results, "dedupe_tokens") {
		t.Fatal("expected duplicate DEDUPE token to fail")
	}
}

func TestVerifyDetectsLeakedPoisonConflict(t *testing.T) {
	mock := newMockUrsula()
	srv := httptest.NewServer(mock)
	defer srv.Close()
	dir := t.TempDir()
	writeLedger(t, dir, ledgerEvent{Kind: "closed_ok", Stream: "w1-close-0"})
	writeLedger(t, dir, ledgerEvent{Kind: "dedupe_ok", Stream: "w1-dedupe-0", Token: "DEDUPE:1:0:0"})
	writeLedger(t, dir, ledgerEvent{Kind: "dedupe_replay", Stream: "w1-dedupe-0"})
	writeLedger(t, dir, ledgerEvent{Kind: "conflict_probe", Stream: "w1-cond-0"})
	writeLedger(t, dir, ledgerEvent{Kind: "cond_ok", Stream: "w1-cond-0", Token: "COND_OK:00000000000000000000"})
	mock.mu.Lock()
	mock.streams["w1-close-0"] = &mockStream{records: []string{"CLOSED:1:0"}, closed: true}
	mock.streams["w1-dedupe-0"] = &mockStream{records: []string{"DEDUPE:1:0:0"}}
	mock.streams["w1-cond-0"] = &mockStream{records: []string{"COND_OK:00000000000000000000", "POISON_CONFLICT:w1-cond-0"}, seq: formatSeq(0)}
	mock.mu.Unlock()

	results, err := EvaluateProtocol(dir, srv.URL, "")
	if err != nil {
		t.Fatal(err)
	}
	if passed(results, "cond_streams") {
		t.Fatal("expected leaked POISON_CONFLICT to fail")
	}
}

func TestVerifyDetectsReopenedStream(t *testing.T) {
	mock := newMockUrsula()
	srv := httptest.NewServer(mock)
	defer srv.Close()
	dir := t.TempDir()
	writeLedger(t, dir, ledgerEvent{Kind: "closed_ok", Stream: "w1-close-0"})
	writeLedger(t, dir, ledgerEvent{Kind: "dedupe_ok", Stream: "w1-dedupe-0", Token: "DEDUPE:1:0:0"})
	writeLedger(t, dir, ledgerEvent{Kind: "dedupe_replay", Stream: "w1-dedupe-0"})
	writeLedger(t, dir, ledgerEvent{Kind: "conflict_probe", Stream: "w1-cond-0"})
	writeLedger(t, dir, ledgerEvent{Kind: "cond_ok", Stream: "w1-cond-0", Token: "COND_OK:00000000000000000000"})
	mock.mu.Lock()
	mock.streams["w1-close-0"] = &mockStream{records: []string{"CLOSED:1:0"}, closed: false}
	mock.streams["w1-dedupe-0"] = &mockStream{records: []string{"DEDUPE:1:0:0"}}
	mock.streams["w1-cond-0"] = &mockStream{records: []string{"COND_OK:00000000000000000000"}, seq: formatSeq(0)}
	mock.mu.Unlock()

	results, err := EvaluateProtocol(dir, srv.URL, "")
	if err != nil {
		t.Fatal(err)
	}
	if passed(results, "closed_streams") {
		t.Fatal("expected reopened/unclosed stream to fail")
	}
}

func writeLedger(t *testing.T, dir string, ev ledgerEvent) {
	t.Helper()
	path := filepath.Join(dir, "suite3-ledger-1.jsonl")
	f, err := os.OpenFile(path, os.O_CREATE|os.O_WRONLY|os.O_APPEND, 0o644)
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()
	enc, err := json.Marshal(ev)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := f.Write(append(enc, '\n')); err != nil {
		t.Fatal(err)
	}
}

func passed(results []invariantLine, name string) bool {
	for _, r := range results {
		if r.Name == name {
			return r.Passed
		}
	}
	return false
}

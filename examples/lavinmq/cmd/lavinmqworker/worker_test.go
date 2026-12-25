package main

import (
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

func TestHandshakePingAndQueue(t *testing.T) {
	srv, err := startMockAMQP()
	if err != nil {
		t.Fatal(err)
	}
	defer srv.Close()
	w, err := NewWorker(Config{Endpoints: []string{srv.Addr()}, DialTimeout: time.Second})
	if err != nil {
		t.Fatal(err)
	}
	defer w.Close()
	if err := w.EnsureQueue(); err != nil {
		t.Fatal(err)
	}
}

func TestPipeKVPutGetCAS(t *testing.T) {
	srv, err := startMockAMQP()
	if err != nil {
		t.Fatal(err)
	}
	defer srv.Close()
	ack := filepath.Join(t.TempDir(), "acked_kv.txt")
	w, err := NewWorker(Config{Endpoints: []string{srv.Addr()}, AckLog: ack, DialTimeout: time.Second})
	if err != nil {
		t.Fatal(err)
	}
	in := strings.Join([]string{
		`{"id":0,"op":"init","worker_id":0,"addrs":["` + srv.Addr() + `"]}`,
		`{"id":1,"op":"put","target":"` + srv.Addr() + `","key":"k0","value":"v1","timeout_ms":1000}`,
		`{"id":2,"op":"get","target":"` + srv.Addr() + `","key":"k0","timeout_ms":1000}`,
		`{"id":3,"op":"cas","target":"` + srv.Addr() + `","key":"k0","old":"v1","new":"v2","timeout_ms":1000}`,
		`{"id":4,"op":"get","target":"` + srv.Addr() + `","key":"k0","timeout_ms":1000}`,
		`{"id":5,"op":"get","target":"` + srv.Addr() + `","key":"missing","timeout_ms":1000}`,
		`{"id":6,"op":"cas","target":"` + srv.Addr() + `","key":"k0","old":"nope","new":"v3","timeout_ms":1000}`,
		`{"id":-1,"op":"shutdown"}`,
	}, "\n") + "\n"
	var out strings.Builder
	if err := w.Run(t.Context(), strings.NewReader(in), &out); err != nil {
		t.Fatal(err)
	}
	lines := strings.Split(strings.TrimSpace(out.String()), "\n")
	if len(lines) != 8 {
		t.Fatalf("responses %d: %s", len(lines), out.String())
	}
	assertStatus(t, lines[1], "ok")
	assertGet(t, lines[2], true, "v1")
	assertStatus(t, lines[3], "ok")
	assertGet(t, lines[4], true, "v2")
	assertGet(t, lines[5], false, "")
	assertStatus(t, lines[6], "fail")
}

func TestNackIsFail(t *testing.T) {
	srv, err := startMockAMQP()
	if err != nil {
		t.Fatal(err)
	}
	defer srv.Close()
	srv.setNack(true)
	w, err := NewWorker(Config{Endpoints: []string{srv.Addr()}, DialTimeout: time.Second})
	if err != nil {
		t.Fatal(err)
	}
	defer w.Close()
	resp := w.doPut(kvRequest{ID: 1, Key: "k0", Value: "v", TimeoutMS: 1000})
	if resp.Status != "fail" {
		t.Fatalf("status %s error %s", resp.Status, resp.Error)
	}
}

func TestDropIsInfo(t *testing.T) {
	srv, err := startMockAMQP()
	if err != nil {
		t.Fatal(err)
	}
	defer srv.Close()
	w, err := NewWorker(Config{Endpoints: []string{srv.Addr()}, DialTimeout: 300 * time.Millisecond})
	if err != nil {
		t.Fatal(err)
	}
	defer w.Close()
	if err := w.EnsureQueue(); err != nil {
		t.Fatal(err)
	}
	srv.setDrop(true)
	resp := w.doPut(kvRequest{ID: 1, Key: "k0", Value: "v", TimeoutMS: 300})
	if resp.Status != "info" {
		t.Fatalf("status %s error %s", resp.Status, resp.Error)
	}
}

func TestVerifyConvergence(t *testing.T) {
	srv, err := startMockAMQP()
	if err != nil {
		t.Fatal(err)
	}
	defer srv.Close()
	w, err := NewWorker(Config{Endpoints: []string{srv.Addr()}, DialTimeout: time.Second})
	if err != nil {
		t.Fatal(err)
	}
	if resp := w.doPut(kvRequest{ID: 1, Key: "k0", Value: "v1", TimeoutMS: 1000}); resp.Status != "ok" {
		t.Fatalf("put %+v", resp)
	}
	w.Close()

	hist := filepath.Join(t.TempDir(), "history.ndjson")
	body := `{"op":"put","key":"k0","value":"v1","status":"ok"}` + "\n" +
		`{"op":"put","key":"k1","value":"lost","status":"info"}` + "\n"
	if err := os.WriteFile(hist, []byte(body), 0o644); err != nil {
		t.Fatal(err)
	}
	digest, err := VerifyConvergence(Config{Endpoints: []string{srv.Addr()}, DialTimeout: time.Second}, hist, false)
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(digest, "OK acks=1") {
		t.Fatalf("digest %q", digest)
	}

	missing := filepath.Join(t.TempDir(), "missing.ndjson")
	if err := os.WriteFile(missing, []byte(`{"op":"put","key":"gone","value":"x","status":"ok"}`+"\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	if _, err := VerifyConvergence(Config{Endpoints: []string{srv.Addr()}, DialTimeout: time.Second}, missing, false); err == nil {
		t.Fatal("expected missing confirmed write to fail")
	} else if !strings.Contains(err.Error(), "(gone, x)") || !strings.Contains(err.Error(), "scanned=") {
		t.Fatalf("missing write error %v", err)
	}

	empty := filepath.Join(t.TempDir(), "empty.ndjson")
	if err := os.WriteFile(empty, nil, 0o644); err != nil {
		t.Fatal(err)
	}
	if _, err := VerifyConvergence(Config{Endpoints: []string{srv.Addr()}, DialTimeout: time.Second}, empty, false); err == nil {
		t.Fatal("expected empty history to fail")
	}
}

func TestVerifyConvergenceKeepsConfirmedWriteAfterLaterInfo(t *testing.T) {
	srv, err := startMockAMQP()
	if err != nil {
		t.Fatal(err)
	}
	defer srv.Close()
	w, err := NewWorker(Config{Endpoints: []string{srv.Addr()}, DialTimeout: time.Second})
	if err != nil {
		t.Fatal(err)
	}
	if resp := w.doPut(kvRequest{ID: 1, Key: "k1", Value: "v1", TimeoutMS: 1000}); resp.Status != "ok" {
		t.Fatalf("put %+v", resp)
	}
	w.Close()
	srv.appendMessage(encodePayload("k1", 2, "v2"))

	hist := filepath.Join(t.TempDir(), "history.ndjson")
	body := `{"op":"put","key":"k1","value":"v1","status":"ok"}` + "\n" +
		`{"op":"put","key":"k1","value":"v2","status":"info"}` + "\n"
	if err := os.WriteFile(hist, []byte(body), 0o644); err != nil {
		t.Fatal(err)
	}
	digest, err := VerifyConvergence(Config{Endpoints: []string{srv.Addr()}, DialTimeout: time.Second}, hist, false)
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(digest, "OK acks=1") {
		t.Fatalf("digest %q", digest)
	}
}

func TestConfirmMultipleAndTagZero(t *testing.T) {
	srv, err := startMockAMQP()
	if err != nil {
		t.Fatal(err)
	}
	defer srv.Close()
	srv.setConfirmMultiple(true)
	w, err := NewWorker(Config{Endpoints: []string{srv.Addr()}, DialTimeout: time.Second})
	if err != nil {
		t.Fatal(err)
	}
	defer w.Close()
	if resp := w.doPut(kvRequest{ID: 1, Key: "k0", Value: "v1", TimeoutMS: 1000}); resp.Status != "ok" {
		t.Fatalf("multiple confirm %+v", resp)
	}
	srv.setConfirmTagZero(true)
	if resp := w.doPut(kvRequest{ID: 2, Key: "k1", Value: "v2", TimeoutMS: 1000}); resp.Status != "ok" {
		t.Fatalf("tag-zero multiple confirm %+v", resp)
	}
}

func TestChannelCloseOnPublishIsInfo(t *testing.T) {
	srv, err := startMockAMQP()
	if err != nil {
		t.Fatal(err)
	}
	defer srv.Close()
	w, err := NewWorker(Config{Endpoints: []string{srv.Addr()}, DialTimeout: 300 * time.Millisecond})
	if err != nil {
		t.Fatal(err)
	}
	defer w.Close()
	if err := w.EnsureQueue(); err != nil {
		t.Fatal(err)
	}
	srv.setCloseOnPublish(true)
	start := time.Now()
	resp := w.doPut(kvRequest{ID: 1, Key: "k0", Value: "v", TimeoutMS: 300})
	if resp.Status != "info" {
		t.Fatalf("status %s error %s", resp.Status, resp.Error)
	}
	if time.Since(start) > 250*time.Millisecond {
		t.Fatalf("channel.close waited for the op timeout: %s", time.Since(start))
	}
}

func TestHeartbeatDuringGetScan(t *testing.T) {
	srv, err := startMockAMQP()
	if err != nil {
		t.Fatal(err)
	}
	defer srv.Close()
	w, err := NewWorker(Config{Endpoints: []string{srv.Addr()}, DialTimeout: time.Second})
	if err != nil {
		t.Fatal(err)
	}
	defer w.Close()
	if resp := w.doPut(kvRequest{ID: 1, Key: "k0", Value: "v1", TimeoutMS: 1000}); resp.Status != "ok" {
		t.Fatalf("put %+v", resp)
	}
	srv.setHeartbeatOnGet(true)
	resp := w.doGet(kvRequest{ID: 2, Key: "k0", TimeoutMS: 1000})
	if resp.Status != "ok" || resp.Found == nil || !*resp.Found || resp.Value != "v1" {
		t.Fatalf("get %+v", resp)
	}
}

func TestScanManyMessages(t *testing.T) {
	srv, err := startMockAMQP()
	if err != nil {
		t.Fatal(err)
	}
	defer srv.Close()
	w, err := NewWorker(Config{Endpoints: []string{srv.Addr()}, DialTimeout: 2 * time.Second})
	if err != nil {
		t.Fatal(err)
	}
	defer w.Close()
	for i := 0; i < 300; i++ {
		resp := w.doPut(kvRequest{ID: int64(i + 1), Key: "k0", Value: fmt.Sprintf("v%d", i), TimeoutMS: 1000})
		if resp.Status != "ok" {
			t.Fatalf("put %d %+v", i, resp)
		}
	}
	resp := w.doGet(kvRequest{ID: 1000, Key: "k0", TimeoutMS: 2000})
	if resp.Status != "ok" || resp.Found == nil || !*resp.Found || resp.Value != "v299" {
		t.Fatalf("get %+v", resp)
	}
}

func TestPayloadRoundTrip(t *testing.T) {
	body := encodePayload("k0", 7, "v:with:colons")
	key, seq, value, ok := decodePayload(body)
	if !ok || key != "k0" || seq != 7 || value != "v:with:colons" {
		t.Fatalf("decode %q -> %s %d %s %v", body, key, seq, value, ok)
	}
}

func assertStatus(t *testing.T, line, want string) {
	t.Helper()
	var resp kvResponse
	if err := json.Unmarshal([]byte(line), &resp); err != nil {
		t.Fatal(err)
	}
	if resp.Status != want {
		t.Fatalf("status %s want %s (%s)", resp.Status, want, line)
	}
}

func assertGet(t *testing.T, line string, found bool, value string) {
	t.Helper()
	var resp kvResponse
	if err := json.Unmarshal([]byte(line), &resp); err != nil {
		t.Fatal(err)
	}
	if resp.Status != "ok" || resp.Found == nil || *resp.Found != found {
		t.Fatalf("get %s", line)
	}
	if found && resp.Value != value {
		t.Fatalf("value %q want %q", resp.Value, value)
	}
}

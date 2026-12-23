package main

import (
	"bytes"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
)

func TestPipeKVPutGetAndAckLog(t *testing.T) {
	store := newMemFiler()
	srv := httptest.NewServer(store)
	defer srv.Close()
	ack := filepath.Join(t.TempDir(), "acked_kv.txt")
	w := NewWorker(ack)

	in := strings.Join([]string{
		`{"id":0,"op":"init","worker_id":0,"addrs":["` + strings.TrimPrefix(srv.URL, "http://") + `"]}`,
		`{"id":1,"op":"put","target":"` + strings.TrimPrefix(srv.URL, "http://") + `","key":"k0","value":"v1-0","timeout_ms":1000}`,
		`{"id":2,"op":"get","target":"` + strings.TrimPrefix(srv.URL, "http://") + `","key":"k0","timeout_ms":1000}`,
		`{"id":3,"op":"get","target":"` + strings.TrimPrefix(srv.URL, "http://") + `","key":"missing","timeout_ms":1000}`,
		`{"id":-1,"op":"shutdown"}`,
	}, "\n") + "\n"

	var out bytes.Buffer
	if err := w.Run(t.Context(), strings.NewReader(in), &out); err != nil {
		t.Fatal(err)
	}
	lines := strings.Split(strings.TrimSpace(out.String()), "\n")
	if len(lines) != 5 {
		t.Fatalf("lines %d: %q", len(lines), out.String())
	}
	var put, get, miss kvResponse
	if err := json.Unmarshal([]byte(lines[1]), &put); err != nil || put.Status != "ok" {
		t.Fatalf("put %+v err %v", put, err)
	}
	if err := json.Unmarshal([]byte(lines[2]), &get); err != nil || get.Status != "ok" || get.Found == nil || !*get.Found || get.Value != "v1-0" {
		t.Fatalf("get %+v err %v", get, err)
	}
	if err := json.Unmarshal([]byte(lines[3]), &miss); err != nil || miss.Status != "ok" || miss.Found == nil || *miss.Found {
		t.Fatalf("miss %+v err %v", miss, err)
	}
	body, err := os.ReadFile(ack)
	if err != nil {
		t.Fatal(err)
	}
	if strings.TrimSpace(string(body)) != "k0 v1-0" {
		t.Fatalf("ack log %q", body)
	}
}

func TestPipeKVAmbiguousPutIsInfoAndDoesNotAck(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		hj, ok := w.(http.Hijacker)
		if !ok {
			t.Fatal("hijack")
		}
		conn, _, err := hj.Hijack()
		if err != nil {
			t.Fatal(err)
		}
		_ = conn.Close()
	}))
	defer srv.Close()
	ack := filepath.Join(t.TempDir(), "acked_kv.txt")
	w := NewWorker(ack)
	resp := w.doPut(t.Context(), kvRequest{ID: 1, Target: strings.TrimPrefix(srv.URL, "http://"), Key: "k0", Value: "v1", TimeoutMS: 500})
	if resp.Status != "info" {
		t.Fatalf("status %s", resp.Status)
	}
	if _, err := os.Stat(ack); !os.IsNotExist(err) {
		t.Fatalf("ack log should be absent, err=%v", err)
	}
}

func TestVerifyConvergenceIdentical(t *testing.T) {
	acks := writeAckLog(t, "k0 v1\nk1 v2\n")
	filers := startFilers(t, map[string]string{"k0": "v1", "k1": "v2"}, map[string]string{"k0": "v1", "k1": "v2"}, map[string]string{"k0": "v1", "k1": "v2"})
	digest, err := VerifyConvergence(acks, filers, false)
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(digest, "filer0 keys=2 sha256=") || !strings.Contains(digest, "filer2 keys=2 sha256=") || !strings.Contains(digest, "acks=2") {
		t.Fatalf("digest %q", digest)
	}
}

func TestVerifyConvergenceMissingKey(t *testing.T) {
	acks := writeAckLog(t, "k0 v1\n")
	filers := startFilers(t, map[string]string{"k0": "v1"}, map[string]string{"k0": "v1"}, map[string]string{})
	if _, err := VerifyConvergence(acks, filers, false); err == nil {
		t.Fatal("expected missing key to fail")
	}
}

func TestVerifyConvergenceStaleValue(t *testing.T) {
	acks := writeAckLog(t, "k0 v2\n")
	filers := startFilers(t, map[string]string{"k0": "v2"}, map[string]string{"k0": "v2"}, map[string]string{"k0": "v1"})
	if _, err := VerifyConvergence(acks, filers, false); err == nil {
		t.Fatal("expected stale value to fail")
	}
}

func TestVerifyConvergenceEmptyAckLog(t *testing.T) {
	acks := writeAckLog(t, "")
	filers := startFilers(t, map[string]string{}, map[string]string{}, map[string]string{})
	if _, err := VerifyConvergence(acks, filers, false); err == nil {
		t.Fatal("expected empty ack log to fail")
	}
}

func writeAckLog(t *testing.T, body string) string {
	t.Helper()
	path := filepath.Join(t.TempDir(), "acked_kv.txt")
	if err := os.WriteFile(path, []byte(body), 0o644); err != nil {
		t.Fatal(err)
	}
	return path
}

func startFilers(t *testing.T, a, b, c map[string]string) string {
	t.Helper()
	s0 := httptest.NewServer(newMemFilerFrom(a))
	s1 := httptest.NewServer(newMemFilerFrom(b))
	s2 := httptest.NewServer(newMemFilerFrom(c))
	t.Cleanup(s0.Close)
	t.Cleanup(s1.Close)
	t.Cleanup(s2.Close)
	return strings.TrimPrefix(s0.URL, "http://") + "," + strings.TrimPrefix(s1.URL, "http://") + "," + strings.TrimPrefix(s2.URL, "http://")
}

type memFiler struct {
	mu   sync.Mutex
	data map[string]string
}

func newMemFiler() *memFiler {
	return &memFiler{data: map[string]string{}}
}

func newMemFilerFrom(src map[string]string) *memFiler {
	data := map[string]string{}
	for k, v := range src {
		data[k] = v
	}
	return &memFiler{data: data}
}

func (m *memFiler) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	key := strings.TrimPrefix(r.URL.Path, "/kv/")
	m.mu.Lock()
	defer m.mu.Unlock()
	switch r.Method {
	case http.MethodPut:
		body, _ := io.ReadAll(r.Body)
		m.data[key] = string(body)
		w.WriteHeader(http.StatusCreated)
	case http.MethodGet:
		value, ok := m.data[key]
		if !ok {
			http.NotFound(w, r)
			return
		}
		_, _ = io.WriteString(w, value)
	default:
		w.WriteHeader(http.StatusMethodNotAllowed)
	}
}

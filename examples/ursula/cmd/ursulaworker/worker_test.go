package main

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"
)

type mockStream struct {
	records    []string
	seq        string
	closed     bool
	prodID     string
	prodEpoch  int
	prodSeq    int
	prodBodies map[string]string
}

type mockUrsula struct {
	mu      sync.Mutex
	streams map[string]*mockStream
	leader  string
	stale   bool
}

func newMockUrsula() *mockUrsula {
	return &mockUrsula{streams: map[string]*mockStream{}}
}

func (m *mockUrsula) ServeHTTP(rw http.ResponseWriter, req *http.Request) {
	if req.URL.Path == "/__ursula/ready" {
		rw.WriteHeader(http.StatusOK)
		_, _ = rw.Write([]byte(`{"ready":true}`))
		return
	}
	if m.leader != "" && req.URL.Query().Get("consistency") == "leader" && req.Host != "" {
		// Tests set leader to a full URL when this node should redirect.
	}
	path := strings.TrimPrefix(req.URL.Path, "/")
	parts := strings.Split(path, "/")
	if len(parts) != 2 || parts[0] != bucketName {
		http.NotFound(rw, req)
		return
	}
	key := parts[1]
	m.mu.Lock()
	defer m.mu.Unlock()
	switch req.Method {
	case http.MethodPut:
		if _, ok := m.streams[key]; !ok {
			m.streams[key] = &mockStream{}
			rw.WriteHeader(http.StatusCreated)
			return
		}
		rw.WriteHeader(http.StatusOK)
	case http.MethodPost:
		st := m.streams[key]
		if st == nil {
			http.NotFound(rw, req)
			return
		}
		if st.closed && !strings.EqualFold(req.Header.Get("Stream-Closed"), "true") {
			rw.Header().Set("Stream-Closed", "true")
			rw.WriteHeader(http.StatusConflict)
			_, _ = rw.Write([]byte(`{"error":{"code":"STREAM_CLOSED"}}`))
			return
		}
		if pid := req.Header.Get("Producer-Id"); pid != "" {
			epoch, _ := strconv.Atoi(req.Header.Get("Producer-Epoch"))
			seq, _ := strconv.Atoi(req.Header.Get("Producer-Seq"))
			if st.prodBodies == nil {
				st.prodBodies = map[string]string{}
			}
			keyID := fmt.Sprintf("%s:%d:%d", pid, epoch, seq)
			if _, ok := st.prodBodies[keyID]; ok {
				if seq < st.prodSeq {
					rw.Header().Set("Producer-Outcome", "receipt-evicted")
				}
				rw.WriteHeader(http.StatusNoContent)
				return
			}
			if st.prodID == "" {
				st.prodID = pid
				st.prodEpoch = epoch
				st.prodSeq = -1
			}
			if seq != st.prodSeq+1 {
				rw.WriteHeader(http.StatusConflict)
				return
			}
			body, _ := io.ReadAll(req.Body)
			recs := parseRecords(body)
			st.records = append(st.records, recs...)
			st.prodSeq = seq
			st.prodBodies[keyID] = string(body)
			if strings.EqualFold(req.Header.Get("Stream-Closed"), "true") {
				st.closed = true
				rw.Header().Set("Stream-Closed", "true")
			}
			rw.WriteHeader(http.StatusOK)
			return
		}
		want := req.Header.Get("Stream-Seq")
		if want != "" && st.seq != "" && want <= st.seq {
			rw.Header().Set("Stream-Last-Seq", st.seq)
			rw.WriteHeader(http.StatusConflict)
			_, _ = rw.Write([]byte(`{"error":{"code":"STREAM_SEQ_CONFLICT"}}`))
			return
		}
		body, _ := io.ReadAll(req.Body)
		if strings.EqualFold(req.Header.Get("Stream-Closed"), "true") {
			st.closed = true
			rw.Header().Set("Stream-Closed", "true")
			if len(parseRecords(body)) == 0 {
				rw.WriteHeader(http.StatusNoContent)
				return
			}
		}
		recs := parseRecords(body)
		st.records = append(st.records, recs...)
		if want != "" {
			st.seq = want
		}
		if st.closed {
			rw.Header().Set("Stream-Closed", "true")
		}
		rw.WriteHeader(http.StatusNoContent)
	case http.MethodGet:
		st := m.streams[key]
		if st == nil {
			http.NotFound(rw, req)
			return
		}
		if st.closed {
			rw.Header().Set("Stream-Closed", "true")
		}
		if m.stale && len(st.records) > 0 {
			_, _ = rw.Write(encodeRecord("stale"))
			return
		}
		for _, rec := range st.records {
			_, _ = rw.Write(encodeRecord(rec))
		}
	default:
		rw.WriteHeader(http.StatusMethodNotAllowed)
	}
}

func TestPipePutGetLeaderRead(t *testing.T) {
	mock := newMockUrsula()
	srv := httptest.NewServer(mock)
	defer srv.Close()
	w, err := NewWorker(Config{Endpoints: []string{srv.URL}})
	if err != nil {
		t.Fatal(err)
	}
	in := strings.Join([]string{
		`{"id":0,"op":"init","addrs":["` + srv.URL + `"]}`,
		`{"id":1,"op":"put","target":"` + srv.URL + `","key":"k0","value":"v1-0","timeout_ms":2000}`,
		`{"id":2,"op":"get","target":"` + srv.URL + `","key":"k0","timeout_ms":2000}`,
		`{"id":-1,"op":"shutdown"}`,
	}, "\n") + "\n"
	var out bytes.Buffer
	if err := w.Run(context.Background(), strings.NewReader(in), &out); err != nil {
		t.Fatal(err)
	}
	lines := strings.Split(strings.TrimSpace(out.String()), "\n")
	if len(lines) != 4 {
		t.Fatalf("lines=%d body=%s", len(lines), out.String())
	}
	var get kvResponse
	if err := json.Unmarshal([]byte(lines[2]), &get); err != nil {
		t.Fatal(err)
	}
	if get.Status != "ok" || get.Found == nil || !*get.Found || get.Value != "v1-0" {
		t.Fatalf("get %+v", get)
	}
}

func TestGetReportsStaleLeaderBody(t *testing.T) {
	mock := newMockUrsula()
	srv := httptest.NewServer(mock)
	defer srv.Close()
	w, err := NewWorker(Config{Endpoints: []string{srv.URL}})
	if err != nil {
		t.Fatal(err)
	}
	ctx := context.Background()
	if err := w.ensureStream(ctx, srv.URL, "k0"); err != nil {
		t.Fatal(err)
	}
	if err := w.appendValue(ctx, srv.URL, "k0", "fresh", true); err != nil {
		t.Fatal(err)
	}
	mock.stale = true
	found, value, err := w.readKey(ctx, srv.URL, "k0", true, true)
	if err != nil {
		t.Fatal(err)
	}
	if !found || value != "stale" {
		t.Fatalf("found=%v value=%q", found, value)
	}
}

func TestFollowsOnly307(t *testing.T) {
	mock := newMockUrsula()
	leader := httptest.NewServer(mock)
	defer leader.Close()
	follower := httptest.NewServer(http.HandlerFunc(func(rw http.ResponseWriter, req *http.Request) {
		if req.URL.Path == "/__ursula/ready" {
			rw.WriteHeader(http.StatusOK)
			return
		}
		http.Redirect(rw, req, leader.URL+req.URL.RequestURI(), http.StatusTemporaryRedirect)
	}))
	defer follower.Close()
	w, err := NewWorker(Config{})
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	if err := w.ensureStream(ctx, follower.URL, "k0"); err != nil {
		t.Fatal(err)
	}
	if err := w.appendValue(ctx, follower.URL, "k0", "v2-1", true); err != nil {
		t.Fatal(err)
	}
	found, value, err := w.readKey(ctx, follower.URL, "k0", true, true)
	if err != nil {
		t.Fatal(err)
	}
	if !found || value != "v2-1" {
		t.Fatalf("found=%v value=%q", found, value)
	}
}

func TestPutTimeoutIsInfo(t *testing.T) {
	hang := httptest.NewServer(http.HandlerFunc(func(rw http.ResponseWriter, req *http.Request) {
		time.Sleep(200 * time.Millisecond)
		rw.WriteHeader(http.StatusNoContent)
	}))
	defer hang.Close()
	w, err := NewWorker(Config{})
	if err != nil {
		t.Fatal(err)
	}
	resp := w.doPut(context.Background(), kvRequest{ID: 1, Key: "k0", Value: "v", Target: hang.URL, TimeoutMS: 20})
	if resp.Status != "info" {
		t.Fatalf("status %s err %s", resp.Status, resp.Error)
	}
}

func TestVerifyConvergenceMembership(t *testing.T) {
	mock := newMockUrsula()
	srv := httptest.NewServer(mock)
	defer srv.Close()
	w, err := NewWorker(Config{})
	if err != nil {
		t.Fatal(err)
	}
	ctx := context.Background()
	if err := w.ensureStream(ctx, srv.URL, "k0"); err != nil {
		t.Fatal(err)
	}
	if err := w.appendValue(ctx, srv.URL, "k0", "v1-0", true); err != nil {
		t.Fatal(err)
	}
	dir := t.TempDir()
	hist := filepath.Join(dir, "history.ndjson")
	if err := os.WriteFile(hist, []byte(`{"op":"put","key":"k0","value":"v1-0","status":"ok"}`+"\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	digest, err := VerifyConvergence(srv.URL, hist, dir)
	if err != nil {
		t.Fatal(err)
	}
	if len(strings.TrimSpace(digest)) != 64 {
		t.Fatalf("digest %q", digest)
	}

	missing := filepath.Join(dir, "missing.ndjson")
	if err := os.WriteFile(missing, []byte(`{"op":"put","key":"k0","value":"gone","status":"ok"}`+"\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	if _, err := VerifyConvergence(srv.URL, missing, dir); err == nil {
		t.Fatal("expected missing write to fail")
	}
}

func TestEmptyHistoryFails(t *testing.T) {
	mock := newMockUrsula()
	srv := httptest.NewServer(mock)
	defer srv.Close()
	dir := t.TempDir()
	hist := filepath.Join(dir, "history.ndjson")
	if err := os.WriteFile(hist, []byte(`{"op":"get","key":"k0","value":"","status":"ok"}`+"\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	if _, err := VerifyConvergence(srv.URL, hist, dir); err == nil {
		t.Fatal("expected empty StatusOK writes to fail")
	}
}

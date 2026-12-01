package engine

import (
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"
)

func TestYAMLAckWorkloadRecordsOnlyAcknowledgedWrites(t *testing.T) {
	trial := NewBaseTrial(1, t.TempDir(), "", "ack")
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body, err := io.ReadAll(r.Body)
		if err != nil || r.Method != http.MethodPut || string(body) != "value-"+strings.TrimPrefix(r.URL.Path, "/") {
			t.Errorf("workload request = %s %s %q, read error %v", r.Method, r.URL.Path, body, err)
		}
		switch r.URL.Path {
		case "/0":
			w.WriteHeader(http.StatusServiceUnavailable)
		case "/1":
			w.WriteHeader(http.StatusOK)
		default:
			conn, _, err := w.(http.Hijacker).Hijack()
			if err != nil {
				t.Error(err)
				return
			}
			_ = conn.Close()
		}
	}))
	defer server.Close()
	y := &YAMLAdapter{}
	y.cfg.Workload.HTTP = yamlHTTP{URL: server.URL + "/${key}", Body: "value-${key}", Timeout: "2s"}
	y.cfg.Workload.Ack.Key = "${n}"
	y.putUntilDead(trial)
	if got := parseAckKeys(trial.RecordContent()); !slices.Equal(got, []string{"1"}) {
		t.Fatalf("acknowledged keys = %v", got)
	}
	if err := waitFirstAck(trial, time.Second); err != nil {
		t.Fatal(err)
	}
	empty := NewBaseTrial(1, t.TempDir(), "", "ack")
	if err := waitFirstAck(empty, 0); err == nil {
		t.Fatal("workload without acknowledgements reported ready")
	}
}

func TestYAMLAckCheckReadsEachKeyAfterRestart(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		key := strings.TrimPrefix(r.URL.Path, "/")
		if r.Method != http.MethodGet {
			t.Errorf("read-back request used %s", r.Method)
		}
		if key == "lost" {
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	defer server.Close()
	for _, tc := range []struct {
		name, record, each, verifier, binary, want, problem string
	}{
		{"nothing acknowledged", "", "", "", "/bin/sh", "UNKNOWN", ""},
		{"unsupported iterator", "ack present\n", "unknown", "", "/bin/sh", "FAIL", "check.for_each"},
		{"missing verifier", "ack present\n", "ack", "", "/bin/sh", "FAIL", "check.http.url"},
		{"restart failure", "ack present\n", "ack", server.URL + "/${key}", filepath.Join(t.TempDir(), "missing"), "FAIL", "restart:"},
		{"read success", "ack present\n", "ack", server.URL + "/${key}", "/bin/sh", "PASS", ""},
		{"one key missing", "ack present\nack lost\n", "ack", server.URL + "/${key}", "/bin/sh", "LOST WRITE", `key "lost" missing`},
		{"invalid verifier URL", "ack present\n", "ack", "%invalid", "/bin/sh", "LOST WRITE", "invalid URL escape"},
		{"transport error", "ack present\n", "ack", "invalid://host/${key}", "/bin/sh", "LOST WRITE", "unsupported protocol scheme"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			trial := NewBaseTrial(1, t.TempDir(), tc.binary, "ack")
			if err := os.WriteFile(trial.Record(), []byte(tc.record), 0o600); err != nil {
				t.Fatal(err)
			}
			y := &YAMLAdapter{}
			y.cfg.Start.WaitExit = true
			y.cfg.Args = []string{"-c", "exit 0"}
			y.cfg.Check = yamlCheck{ForEach: tc.each, HTTP: yamlHTTP{URL: tc.verifier, Timeout: "2s"}, MissVerdict: "LOST WRITE"}
			got := y.CheckNamed(trial, true, "after-ack")
			if got.Verdict != tc.want || got.Evidence != strings.Count(tc.record, "ack ") {
				t.Fatalf("check = %+v, want %s", got, tc.want)
			}
			if tc.problem == "" && len(got.Problems) != 0 || tc.problem != "" && !strings.Contains(fmt.Sprint(got.Problems), tc.problem) {
				t.Errorf("check problems = %v, want %q", got.Problems, tc.problem)
			}
		})
	}
}

func TestYAMLHTTPReadinessAndSettle(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/ready" && r.Method == http.MethodGet {
			w.WriteHeader(http.StatusNoContent)
		} else {
			w.WriteHeader(http.StatusServiceUnavailable)
		}
	}))
	defer server.Close()
	spec := yamlHTTP{URL: "http://${addr}/ready", WantStatus: http.StatusNoContent}
	if err := waitYAMLHTTP(spec, map[string]string{"addr": strings.TrimPrefix(server.URL, "http://")}, time.Second); err != nil {
		t.Fatal(err)
	}
	if err := waitYAMLHTTP(yamlHTTP{URL: "%invalid"}, nil, time.Second); err == nil {
		t.Fatal("invalid health URL passed readiness")
	}

	trial := NewBaseTrial(1, t.TempDir(), "", "ready")
	y := &YAMLAdapter{}
	y.cfg.Health.HTTP.URL = server.URL + "/ready"
	if got, err := y.Status(trial); err != nil || !got.IsRunning() || got.String() != "running" {
		t.Fatalf("health status = %v, %v", got, err)
	}
	if got, err := y.Settle(func() (AdapterStatus, error) { return y.Status(trial) }, 0); err == nil || !got.IsRunning() {
		t.Fatalf("settling live target = %v, %v", got, err)
	}
	y.cfg.Health.HTTP.URL = "invalid://host/ready"
	if got, err := y.Settle(func() (AdapterStatus, error) { return y.Status(trial) }, time.Second); err != nil || got.IsRunning() || got.String() != "down" {
		t.Fatalf("settling down target = %v, %v", got, err)
	}
}

package t4gateway

import (
	"encoding/base64"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
)

func TestGatewayOpLinearizable(t *testing.T) {
	values := map[string]string{}
	var sawSerializable bool
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		raw, _ := io.ReadAll(r.Body)
		var doc map[string]any
		_ = json.Unmarshal(raw, &doc)
		switch r.URL.Path {
		case "/v3/kv/range":
			if doc["serializable"] == false {
				sawSerializable = true
			}
			key := decode(t, doc["key"])
			val, ok := values[key]
			out := map[string]any{"header": map[string]any{"revision": "1"}}
			if ok {
				out["kvs"] = []any{map[string]any{"value": base64.StdEncoding.EncodeToString([]byte(val))}}
			}
			_ = json.NewEncoder(w).Encode(out)
		case "/v3/kv/put":
			values[decode(t, doc["key"])] = decode(t, doc["value"])
			_ = json.NewEncoder(w).Encode(map[string]any{"header": map[string]any{"revision": "2"}})
		case "/v3/kv/txn":
			comp, _ := doc["compare"].([]any)
			c0, _ := comp[0].(map[string]any)
			key := decode(t, c0["key"])
			old := decode(t, c0["value"])
			if values[key] != old {
				_ = json.NewEncoder(w).Encode(map[string]any{
					"header":    map[string]any{"revision": "2"},
					"succeeded": false,
				})
				return
			}
			success, _ := doc["success"].([]any)
			put, _ := success[0].(map[string]any)["request_put"].(map[string]any)
			values[key] = decode(t, put["value"])
			_ = json.NewEncoder(w).Encode(map[string]any{
				"header":    map[string]any{"revision": "3"},
				"succeeded": true,
			})
		default:
			http.NotFound(w, r)
		}
	}))
	defer srv.Close()
	addr := strings.TrimPrefix(srv.URL, "http://")
	script := filepath.Join("gateway-op.sh")

	if out, err := runOp(t, script, addr, "put", "k0", "v1", ""); err != nil {
		t.Fatalf("put: %v %s", err, out)
	}
	out, err := runOp(t, script, addr, "get", "k0", "", "")
	if err != nil {
		t.Fatalf("get: %v %s", err, out)
	}
	if string(out) != "v1" {
		t.Fatalf("get %q", out)
	}
	if !sawSerializable {
		t.Fatal("range did not record serializable")
	}
	if _, err := runOp(t, script, addr, "cas", "k0", "v2", "nope"); err == nil {
		t.Fatal("mismatched cas succeeded")
	}
	if out, err := runOp(t, script, addr, "cas", "k0", "v2", "v1"); err != nil {
		t.Fatalf("cas: %v %s", err, out)
	}
	out, err = runOp(t, script, addr, "get", "k0", "", "")
	if err != nil || string(out) != "v2" {
		t.Fatalf("after cas get %q err %v", out, err)
	}
	out, err = runOp(t, script, addr, "get", "missing", "", "")
	if err != nil || len(out) != 0 {
		t.Fatalf("absent get %q err %v", out, err)
	}
}

func TestGatewayOpStatusClassification(t *testing.T) {
	tests := []struct {
		name       string
		op         string
		statusCode int
		body       string
		wantExit   int
		wantStderr string
	}{
		{"put-500-info", "put", http.StatusInternalServerError, "boom", 120, "ambiguous_http status=500"},
		{"put-502-info", "put", http.StatusBadGateway, "bad gateway", 120, "ambiguous_http status=502"},
		{"put-504-info", "put", http.StatusGatewayTimeout, "timeout", 120, "ambiguous_http status=504"},
		{"put-503-ambiguous-info", "put", http.StatusServiceUnavailable, "overloaded", 120, "ambiguous_http status=503"},
		{"put-503-no-leader-fail", "put", http.StatusServiceUnavailable, "no leader", 1, ""},
		{"put-503-not-leader-fail", "put", http.StatusServiceUnavailable, `{"error":"not leader"}`, 1, ""},
		{"put-400-fail", "put", http.StatusBadRequest, "bad req", 1, ""},
		{"put-409-fail", "put", http.StatusConflict, "conflict", 1, ""},
		{"put-200-leadership-lost-info", "put", http.StatusOK, `{"error":"leadership lost"}`, 120, "ambiguous_raft_err leadership_lost"},
		{"cas-200-timeout-info", "cas", http.StatusOK, `{"error":"apply timeout"}`, 120, "ambiguous_raft_err timeout"},
		{"put-200-not-leader-fail", "put", http.StatusOK, `{"error":"not leader"}`, 1, ""},
		{"get-500-fail", "get", http.StatusInternalServerError, "boom", 1, ""},
		{"get-503-fail", "get", http.StatusServiceUnavailable, "overloaded", 1, ""},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				w.WriteHeader(tc.statusCode)
				_, _ = io.WriteString(w, tc.body)
			}))
			defer srv.Close()
			addr := strings.TrimPrefix(srv.URL, "http://")
			cmd := exec.Command("/bin/sh", "gateway-op.sh", addr, tc.op, "k0", "v", "")
			var stderr strings.Builder
			cmd.Stderr = &stderr
			err := cmd.Run()
			if err == nil {
				t.Fatalf("expected non-zero exit %d, got 0", tc.wantExit)
			}
			if got := cmd.ProcessState.ExitCode(); got != tc.wantExit {
				t.Fatalf("exit = %d (stderr=%q); want %d", got, stderr.String(), tc.wantExit)
			}
			if tc.wantStderr != "" && !strings.Contains(stderr.String(), tc.wantStderr) {
				t.Fatalf("stderr = %q; want substring %q", stderr.String(), tc.wantStderr)
			}
		})
	}

	t.Run("put-transport-timeout-info", func(t *testing.T) {
		done := make(chan struct{})
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			select {
			case <-r.Context().Done():
			case <-done:
			}
		}))
		defer func() {
			close(done)
			srv.Close()
		}()
		addr := strings.TrimPrefix(srv.URL, "http://")
		cmd := exec.Command("/bin/sh", "gateway-op.sh", addr, "put", "k0", "v", "")
		var stderr strings.Builder
		cmd.Stderr = &stderr
		_ = cmd.Run()
		if got := cmd.ProcessState.ExitCode(); got != 120 {
			t.Fatalf("timeout exit = %d (stderr=%q); want 120", got, stderr.String())
		}
		if !strings.Contains(stderr.String(), "ambiguous_transport curl_rc=28") {
			t.Fatalf("stderr = %q; want ambiguous_transport curl_rc=28", stderr.String())
		}
	})

	t.Run("put-refused-fail", func(t *testing.T) {
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {}))
		addr := strings.TrimPrefix(srv.URL, "http://")
		srv.Close()
		cmd := exec.Command("/bin/sh", "gateway-op.sh", addr, "put", "k0", "v", "")
		_ = cmd.Run()
		if got := cmd.ProcessState.ExitCode(); got != 1 {
			t.Fatalf("refused exit = %d; want 1", got)
		}
	})
}

func runOp(t *testing.T, script, addr, op, key, value, old string) ([]byte, error) {
	t.Helper()
	cmd := exec.Command("/bin/sh", script, addr, op, key, value, old)
	return cmd.Output()
}

func decode(t *testing.T, v any) string {
	t.Helper()
	s, _ := v.(string)
	b, err := base64.StdEncoding.DecodeString(s)
	if err != nil {
		t.Fatal(err)
	}
	return string(b)
}

func TestGatewayScriptExists(t *testing.T) {
	if _, err := os.Stat("gateway-op.sh"); err != nil {
		t.Fatal(err)
	}
}

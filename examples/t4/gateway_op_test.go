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
	"time"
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

func TestGatewayOpPutTimeoutStaysUp(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		http.Error(w, "no leader", http.StatusServiceUnavailable)
	}))
	defer srv.Close()
	addr := strings.TrimPrefix(srv.URL, "http://")
	cmd := exec.Command("/bin/sh", "gateway-op.sh", addr, "put", "k0", "v", "")
	if err := cmd.Start(); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if cmd.Process != nil {
			_ = cmd.Process.Kill()
			_, _ = cmd.Process.Wait()
		}
	})
	done := make(chan error, 1)
	go func() { done <- cmd.Wait() }()
	select {
	case err := <-done:
		t.Fatalf("put exited before the deadline: %v", err)
	case <-time.After(500 * time.Millisecond):
	}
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

package engine

import (
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/kriyanshii/fuss/history"
)

func TestVerifyAcksValidation(t *testing.T) {
	head := `
name: verify-acks-load
topology:
  nodes: 1
nemesis:
  duration: 1s
  interval: 1s
  quiet_period: 1s
  actions:
    - type: heal_all
`
	if _, err := LoadYAMLTarget(writeYAML(t, head+"check:\n  verify_acks: true\n")); err == nil || !strings.Contains(err.Error(), "verify_acks") {
		t.Fatalf("no driver: %v", err)
	}
	pipeOp := head + `
workload:
  driver: pipe_op
  cmd: ["/bin/true"]
check:
  verify_acks: true
`
	if _, err := LoadYAMLTarget(writeYAML(t, pipeOp)); err == nil || !strings.Contains(err.Error(), "FUSS_HISTORY_PATH") {
		t.Fatalf("pipe_op: %v", err)
	}
	httpNoGet := head + `
workload:
  driver: http_kv
  targets: loopback
  put: {url: /k}
check:
  verify_acks: true
`
	if _, err := LoadYAMLTarget(writeYAML(t, httpNoGet)); err == nil || !strings.Contains(err.Error(), "workload.get") {
		t.Fatalf("http_kv without get: %v", err)
	}
	ok := head + `
workload:
  driver: http_kv
  targets: loopback
  put: {url: /k}
  get: {url: /k}
check:
  verify_acks: true
`
	if _, err := LoadYAMLTarget(writeYAML(t, ok)); err != nil {
		t.Fatalf("http_kv verify_acks: %v", err)
	}
}

func TestConvergenceHistoryPathEnvAndCleanup(t *testing.T) {
	marker := filepath.Join(t.TempDir(), "history-path")
	body := convergenceYAML(digestStart(false), `
    cmd: ["/bin/sh", "-c", "test -n \"$FUSS_HISTORY_PATH\" && test -f \"$FUSS_HISTORY_PATH\" && printf '%s\\n' \"$FUSS_HISTORY_PATH\" > \"`+marker+`\" && printf 'good\\n'"]
    timeout: 1s
    poll_interval: 50ms
    settle_reads: 1
`)
	result := runConvergenceBody(t, body, 51)
	if result.verdict != "PASS" {
		t.Fatalf("verdict %s reason %s problems %v", result.verdict, result.reason, result.problems)
	}
	recorded, err := os.ReadFile(marker)
	if err != nil {
		t.Fatal(err)
	}
	path := strings.TrimSpace(string(recorded))
	if path == "" {
		t.Fatal("probe did not record FUSS_HISTORY_PATH")
	}
	if _, err := os.Stat(path); !os.IsNotExist(err) {
		t.Fatalf("history file %s still exists after convergence", path)
	}
}

func TestVerifyAcksCatchesAmnesia(t *testing.T) {
	var mu sync.Mutex
	store := map[string]string{}
	mux := http.NewServeMux()
	mux.HandleFunc("/k/", func(w http.ResponseWriter, r *http.Request) {
		key := strings.TrimPrefix(r.URL.Path, "/k/")
		mu.Lock()
		defer mu.Unlock()
		switch r.Method {
		case http.MethodPut:
			body, _ := io.ReadAll(r.Body)
			store[key] = string(body)
			w.WriteHeader(http.StatusOK)
		case http.MethodGet:
			val, ok := store[key]
			if !ok {
				http.NotFound(w, r)
				return
			}
			_, _ = io.WriteString(w, val)
		default:
			w.WriteHeader(http.StatusMethodNotAllowed)
		}
	})
	srv := httptest.NewServer(mux)
	defer srv.Close()

	cfg := `
name: verify-acks-amnesia
topology:
  nodes: 1
nemesis:
  duration: 1s
  interval: 1s
  quiet_period: 1s
  actions:
    - type: heal_all
workload:
  driver: http_kv
  targets: "` + srv.URL + `"
  put: {url: "${target}/k/${key}", body: "${value}"}
  get: {url: "${target}/k/${key}"}
check:
  verify_acks: true
`
	y, err := LoadYAMLTarget(writeYAML(t, cfg))
	if err != nil {
		t.Fatal(err)
	}
	trial := NewBaseTrial(1, t.TempDir(), "/bin/sh", "verify-acks-amnesia")
	trial.Data()["history"] = historyWithAck("k0", "v1")
	trial.Data()["workload_targets"] = []string{srv.URL}
	trial.Data()["nemesis_done"] = true

	cr := y.CheckNamed(trial, true, "end")
	if cr.Verdict != "LOST WRITE" {
		t.Fatalf("amnesia verdict %s reason %s problems %v", cr.Verdict, cr.Reason, cr.Problems)
	}

	mu.Lock()
	store["k0"] = "v1"
	mu.Unlock()
	trial.Data()["history"] = historyWithAck("k0", "v1")
	cr = y.CheckNamed(trial, true, "end")
	if cr.Verdict != "PASS" {
		t.Fatalf("present value verdict %s reason %s problems %v", cr.Verdict, cr.Reason, cr.Problems)
	}
}

func TestVerifyAcksRuntimeWithoutReader(t *testing.T) {
	cfg := `
name: verify-acks-runtime
topology:
  nodes: 1
nemesis:
  duration: 1s
  interval: 1s
  quiet_period: 1s
  actions:
    - type: heal_all
workload:
  driver: http_kv
  targets: loopback
  put: {url: /k}
  get: {url: /k}
check:
  verify_acks: true
`
	y, err := LoadYAMLTarget(writeYAML(t, cfg))
	if err != nil {
		t.Fatal(err)
	}
	y.cfg.Workload.Driver = "pipe_op"
	trial := NewBaseTrial(1, t.TempDir(), "/bin/sh", "verify-acks-runtime")
	trial.Data()["history"] = historyWithAck("k0", "v1")
	cr := y.checkVerifyAcks(trial)
	if cr.Verdict == "PASS" || cr.Verdict == "" {
		t.Fatalf("nil KV reader passed: %+v", cr)
	}
}

func historyWithAck(key, value string) *history.Log {
	log := history.NewLog(time.Now())
	log.Append(history.OpRecord{
		Op: history.OpPut, Key: key, Value: value,
		CallNS: 1, ReturnNS: 2, Status: history.StatusOK,
	})
	return log
}

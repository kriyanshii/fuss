package engine

import (
	"context"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/kriyanshii/fuss/history"
)

func TestHTTPWorkloadClassifiesJSONErrorPaths(t *testing.T) {
	for _, tc := range []struct {
		name, body, valueFrom, encoding, want, value string
		absent                                       bool
	}{
		{name: "malformed success", body: `{"result":`, want: history.StatusInfo},
		{name: "numeric rejection", body: `{"result":{"error":0}}`, want: history.StatusFail},
		{name: "boolean rejection", body: `{"result":{"error":true}}`, want: history.StatusFail},
		{name: "array rejection", body: `{"result":{"error":["no quorum"]}}`, want: history.StatusFail},
		{name: "uncertain object error", body: `{"result":{"error":{"cause":"commit uncertain"}}}`, want: history.StatusInfo},
		{name: "empty array with boolean result", body: `{"result":{"error":[],"value":false}}`, valueFrom: "result.value", value: "false", want: history.StatusOK},
		{name: "fractional result", body: `{"result":{"value":1.5}}`, valueFrom: "result.value", value: "1.5", want: history.StatusOK},
		{name: "invalid base64", body: `{"result":{"value":"?"}}`, valueFrom: "result.value", encoding: "base64", want: history.StatusInfo},
		{name: "empty decoded value", body: `{"result":{"value":""}}`, valueFrom: "result.value", encoding: "base64", want: history.StatusOK, absent: true},
		{name: "missing array entry", body: `{"result":[]}`, valueFrom: "result.2.value", want: history.StatusOK, absent: true},
		{name: "non-scalar value", body: `{"result":{"value":{}}}`, valueFrom: "result.value", want: history.StatusOK, absent: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if r.Method != http.MethodGet || r.Header.Get("X-Key") != "result" {
					t.Errorf("request method=%s, X-Key=%q", r.Method, r.Header.Get("X-Key"))
				}
				_, _ = io.WriteString(w, tc.body)
			}))
			defer server.Close()
			y := &YAMLAdapter{}
			y.cfg.Workload.Get = yamlKVCall{
				URL: "${target}", Headers: map[string]string{"X-Key": "${key}"},
				ValueFrom: tc.valueFrom, ValueEncoding: tc.encoding,
				ErrorFrom:           stringOrSlice{"${key}.error"},
				InfoOnErrorContains: []string{"${value}"},
			}
			client := &http.Client{Timeout: 2 * time.Second}
			status, got, absent, _ := y.doOp(context.Background(), nil, client, history.OpGet, "result", "commit uncertain", "", server.URL, 0, 0)
			if status != tc.want || got != tc.value || absent != tc.absent {
				t.Errorf("operation = %q, %q, absent=%v, want %q, %q, absent=%v", status, got, absent, tc.want, tc.value, tc.absent)
			}
		})
	}
}

func TestExecWorkloadSelectsTemplatesAndClassifiesFailures(t *testing.T) {
	y := &YAMLAdapter{}
	y.cfg.Workload = yamlWorkload{Driver: "exec_op", Exec: yamlExecWorkload{
		Command: []string{"/bin/sh", "-c", `test "$1" = put && test "$2" = 'space value'`, "workload", "${op}", "${value}"},
		Get:     []string{"/bin/sh", "-c", `printf '%s\r\n' "$1"`, "workload", "${key}"},
		Cas:     []string{"/bin/sh", "-c", `test "$1" = expected`, "workload", "${old}"},
	}}
	ctx := context.Background()
	for _, tc := range []struct {
		name, op, key, old, status, value string
		absent                            bool
	}{
		{"put fallback", history.OpPut, "k", "", history.StatusOK, "", false},
		{"get preserves spaces", history.OpGet, "space key", "", history.StatusOK, "space key", false},
		{"empty read", history.OpGet, "", "", history.StatusOK, "", true},
		{"cas match", history.OpCas, "k", "expected", history.StatusOK, "", false},
		{"cas rejected", history.OpCas, "k", "other", history.StatusFail, "", false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			status, value, absent, _ := y.doOp(ctx, nil, nil, tc.op, tc.key, "space value", tc.old, "", 1, 0)
			if status != tc.status || value != tc.value || absent != tc.absent {
				t.Errorf("operation = %q, %q, absent=%v, want %q, %q, absent=%v", status, value, absent, tc.status, tc.value, tc.absent)
			}
		})
	}
	for _, args := range [][]string{nil, {""}, {filepath.Join(t.TempDir(), "missing")}} {
		if status, _, _ := applyExecOp(ctx, args, history.OpPut); status != history.StatusFail {
			t.Errorf("unrunnable command %q classified as %s", args, status)
		}
	}
	cancelled, cancel := context.WithCancel(ctx)
	cancel()
	if status, _, _ := applyExecOp(cancelled, []string{"/bin/sh"}, history.OpPut); status != history.StatusInfo {
		t.Errorf("cancelled command classified as %s", status)
	}
}

func TestDeclaredPropertiesUseReadBackAndVerdictPriority(t *testing.T) {
	y := &YAMLAdapter{}
	y.cfg.Workload = yamlWorkload{
		Driver: "exec_op", timeout: 2 * time.Second,
		Exec: yamlExecWorkload{Get: []string{"/bin/sh", "-c", `test "$1" = k`, "verify", "${key}"}},
	}
	y.cfg.Properties = yamlProperties{
		Always: []yamlProperty{
			{Name: "rule", yamlCheck: yamlCheck{Rules: []yamlRule{{Else: "FAIL"}}}},
			{Name: "retained", yamlCheck: yamlCheck{Set: &yamlSetCheck{}}},
			{Name: "linearizable", yamlCheck: yamlCheck{Porcupine: &yamlPorcupineCheck{timeout: 2 * time.Second}}},
		},
		Eventually: []yamlProperty{
			{Name: "available", yamlCheck: yamlCheck{Eventually: &yamlEventuallyCheck{N: 2}}},
		},
	}
	trial := NewBaseTrial(1, t.TempDir(), "", "properties")
	trial.Data()["workload_targets"] = []string{"local"}
	if got := y.finishCheck(trial, CheckResult{}); got.Verdict != "FAIL" {
		t.Fatalf("failed rule should outrank missing history: %+v", got)
	}
	if got := trial.Data()["properties"].([]PropertyOutcome); len(got) != 4 || got[1].Hit || !strings.Contains(got[1].Note, "history was not recorded") {
		t.Fatalf("properties without history = %+v", got)
	}

	trial = NewBaseTrial(1, t.TempDir(), "", "properties")
	log := history.NewLog(time.Now().Add(-time.Second))
	log.Append(history.OpRecord{Op: history.OpPut, Key: "k", Value: "acknowledged", CallNS: 1, ReturnNS: 2, Status: history.StatusOK})
	trial.Data()["history"] = log
	trial.Data()["workload_targets"] = []string{"local"}
	trial.Data()["quiet_start_ns"], trial.Data()["quiet_end_ns"] = int64(3), int64(4)
	got := y.finishCheck(trial, CheckResult{Verdict: "PASS"})
	if got.Verdict != "NONLINEARIZABLE" || got.Evidence != 2 || len(got.Summary) == 0 {
		t.Fatalf("property verdict = %+v", got)
	}
	properties := trial.Data()["properties"].([]PropertyOutcome)
	for i, want := range []string{"FAIL", "acknowledged", "not linearizable", "quiet streak"} {
		if properties[i].Hit || !strings.Contains(properties[i].Note, want) {
			t.Errorf("property %d = %+v, want failure containing %q", i, properties[i], want)
		}
	}
	for i := 0; i < 2; i++ {
		_ = y.finishCheck(trial, CheckResult{Verdict: "PASS"})
	}
	if ops := log.Snapshot(); len(ops) != 2 || ops[1].Op != history.OpGet || ops[1].Value != "" {
		t.Errorf("expected one absent read-back, got %s", fmt.Sprint(ops))
	}
}

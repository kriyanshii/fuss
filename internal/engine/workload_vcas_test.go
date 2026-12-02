package engine

import (
	"context"
	"fmt"
	"io"
	"math/rand"
	"net/http"
	"net/http/httptest"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/kriyanshii/fuss/history"
)

func TestHTTPVersionedCASWorkload(t *testing.T) {
	const observed int64 = 9007199254740993
	const committed = observed + 7
	steps := []struct {
		op       string
		missing  bool
		status   string
		expected *int64
		version  *int64
	}{
		{op: history.OpVCas, status: history.StatusFail, expected: new(int64(0))},
		{op: history.OpGet, status: history.StatusOK, version: new(observed)},
		{op: history.OpVCas, status: history.StatusOK, expected: new(observed), version: new(committed)},
		{op: history.OpVCas, status: history.StatusFail, expected: new(committed)},
		{op: history.OpVCas, status: history.StatusInfo, expected: new(committed)},
		{op: history.OpGet, missing: true, status: history.StatusOK, version: new(int64(0))},
		{op: history.OpVCas, status: history.StatusFail, expected: new(int64(0))},
	}
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.Method + " " + r.URL.Path {
		case "GET /get/k0":
			fmt.Fprintf(w, `{"data":{"value":"read","version":%d}}`, observed)
		case "GET /missing/get/k0":
			http.NotFound(w, r)
		case "PUT /put/k0":
			fmt.Fprintf(w, `{"revision":"%d"}`, committed)
		case "POST /vcas/k0":
			body, err := io.ReadAll(r.Body)
			if err != nil {
				t.Errorf("read body: %v", err)
				return
			}
			for i, step := range steps {
				if step.op != history.OpVCas || !strings.Contains(string(body), fmt.Sprintf(`"value":"v1-%d"`, i)) {
					continue
				}
				wantBody := fmt.Sprintf(`{"value":"v1-%d","expected":%d}`, i, *step.expected)
				if string(body) != wantBody || r.URL.Query().Get("expected") != fmt.Sprint(*step.expected) {
					t.Errorf("vcas request URL=%s body=%s, want expected=%d body=%s", r.URL, body, *step.expected, wantBody)
				}
				switch step.status {
				case history.StatusFail:
					w.WriteHeader(http.StatusConflict)
				case history.StatusInfo:
					w.WriteHeader(http.StatusInternalServerError)
				}
				fmt.Fprintf(w, `{"revision":%d}`, committed)
				return
			}
			t.Errorf("unexpected vcas body %s", body)
		default:
			t.Errorf("unexpected request %s %s", r.Method, r.URL)
			http.NotFound(w, r)
		}
	}))
	defer srv.Close()

	y, err := LoadYAMLTarget(writeYAML(t, `name: vcas-fixture
topology: {nodes: 1}
nemesis: {duration: 1s, interval: 1s, actions: [{type: heal_all}]}
workload:
  driver: http_kv
  targets: "${client_addrs}"
  get:
    url: "${target}/get/${key}"
    value_from: data.value
    version_from: data.version
  vcas:
    url: "${target}/vcas/${key}?expected=${expected_version}"
    body: '{"value":"${value}","expected":${expected_version}}'
    version_from: revision
`))
	if err != nil {
		t.Fatal(err)
	}
	if names := y.cfg.Workload.opNames(); !reflect.DeepEqual(names, []string{history.OpGet, history.OpVCas}) {
		t.Fatalf("operations %v", names)
	}
	log := history.NewLog(time.Now())
	worker := &opRunner{
		process: 1, rng: rand.New(rand.NewSource(1)), log: log, keyspace: 1,
		targets: []string{srv.URL}, timeout: time.Second,
		last: map[string]string{}, versions: map[string]int64{},
		invoke: func(ctx context.Context, op, key, value, old, target string, expected int64) (string, string, bool, *int64) {
			return y.doOp(ctx, nil, srv.Client(), op, key, value, old, target, 1, expected)
		},
	}
	for _, step := range steps {
		worker.ops = []string{step.op}
		target := srv.URL
		if step.missing {
			target += "/missing"
		}
		worker.once(context.Background(), false, target)
	}
	ops := log.Snapshot()
	if len(ops) != len(steps) {
		t.Fatalf("operations %+v", ops)
	}
	for i, op := range ops {
		step := steps[i]
		if op.Op != step.op || op.Status != step.status || !reflect.DeepEqual(op.ExpectedVersion, step.expected) || !reflect.DeepEqual(op.Version, step.version) {
			t.Errorf("step %d: got %+v, want %+v", i, op, step)
		}
	}
	if ops[1].Value != "read" || ops[5].Value != "" {
		t.Fatalf("get values %q and %q", ops[1].Value, ops[5].Value)
	}

	trial := NewBaseTrial(1, t.TempDir(), "", "vcas")
	y.readBack(trial, log, []string{srv.URL})
	readBack := log.Snapshot()[len(ops)]
	if readBack.Op != history.OpGet || !reflect.DeepEqual(readBack.Version, new(observed)) {
		t.Fatalf("read-back %+v", readBack)
	}

	y.cfg.Workload.Put = yamlKVCall{URL: "${target}/put/${key}", VersionFrom: "revision"}
	status, _, _, version := y.doOp(context.Background(), nil, srv.Client(), history.OpPut, "k0", "v", "", srv.URL, 1, 0)
	if status != history.StatusOK || !reflect.DeepEqual(version, new(committed)) {
		t.Fatalf("put status %s, version %v", status, version)
	}
}

func TestVersionedCASFailureSummary_Buggy(t *testing.T) {
	ops := []history.OpRecord{
		{Op: history.OpVCas, Key: "k", Value: "v1", ExpectedVersion: new(int64(0)), Version: new(int64(5)), CallNS: 1, ReturnNS: 2, Status: history.StatusOK},
		{Op: history.OpGet, Key: "k", Value: "v1", Version: new(int64(0)), CallNS: 3, ReturnNS: 4, Status: history.StatusOK},
	}
	result, _ := runCoreChecks(coreSpec{ops: ops, porcupine: true, porcupineTimeout: time.Second})
	if result.Verdict != "NONLINEARIZABLE" || !strings.Contains(result.Summary, "expected_version=0 version=5") || !strings.Contains(result.Summary, "status=ok version=0") {
		t.Fatalf("verdict %s, summary:\n%s", result.Verdict, result.Summary)
	}
}

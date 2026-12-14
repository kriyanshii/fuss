package engine

import (
	"bufio"
	"context"
	"fmt"
	"io"
	"math/rand"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"

	"github.com/kriyanshii/fuss/history"

	"gopkg.in/yaml.v3"
)

func TestHTTPKVStatusMapping(t *testing.T) {
	mux := http.NewServeMux()
	mux.HandleFunc("/ok", func(w http.ResponseWriter, r *http.Request) {
		if r.Method == http.MethodGet {
			_, _ = io.WriteString(w, "v1\n")
			return
		}
		w.WriteHeader(http.StatusOK)
	})
	mux.HandleFunc("/missing", func(w http.ResponseWriter, r *http.Request) {
		http.NotFound(w, r)
	})
	mux.HandleFunc("/fail", func(w http.ResponseWriter, r *http.Request) {
		http.Error(w, "no", http.StatusInternalServerError)
	})
	mux.HandleFunc("/reject", func(w http.ResponseWriter, r *http.Request) {
		http.Error(w, "no", http.StatusBadRequest)
	})
	mux.HandleFunc("/hang", func(w http.ResponseWriter, r *http.Request) {
		<-r.Context().Done()
	})
	srv := httptest.NewServer(mux)
	defer srv.Close()
	client := &http.Client{Timeout: 200 * time.Millisecond}

	status, val, absent := applyHTTPOp(context.Background(), client, http.MethodPut, srv.URL+"/ok", "v1", history.OpPut)
	if status != history.StatusOK || absent {
		t.Fatalf("put ok: %s absent=%v", status, absent)
	}
	status, val, absent = applyHTTPOp(context.Background(), client, http.MethodGet, srv.URL+"/ok", "", history.OpGet)
	if status != history.StatusOK || absent || val != "v1" {
		t.Fatalf("get ok: %s %q absent=%v", status, val, absent)
	}
	status, _, absent = applyHTTPOp(context.Background(), client, http.MethodGet, srv.URL+"/missing", "", history.OpGet)
	if status != history.StatusOK || !absent {
		t.Fatalf("get 404: %s absent=%v", status, absent)
	}
	status, _, _ = applyHTTPOp(context.Background(), client, http.MethodPut, srv.URL+"/fail", "v", history.OpPut)
	if status != history.StatusInfo {
		t.Fatalf("put 500: %s", status)
	}
	status, _, _ = applyHTTPOp(context.Background(), client, http.MethodPost, srv.URL+"/fail", "v", history.OpCas)
	if status != history.StatusInfo {
		t.Fatalf("cas 500: %s", status)
	}
	status, _, _ = applyHTTPOp(context.Background(), client, http.MethodGet, srv.URL+"/fail", "", history.OpGet)
	if status != history.StatusFail {
		t.Fatalf("get 500: %s", status)
	}
	status, _, _ = applyHTTPOp(context.Background(), client, http.MethodPut, srv.URL+"/reject", "v", history.OpPut)
	if status != history.StatusFail {
		t.Fatalf("put 400: %s", status)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 40*time.Millisecond)
	defer cancel()
	status, _, _ = applyHTTPOp(ctx, client, http.MethodGet, srv.URL+"/hang", "", history.OpGet)
	if status != history.StatusInfo {
		t.Fatalf("timeout: %s", status)
	}
}

func TestHTTPResetIsInfo(t *testing.T) {
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer ln.Close()
	go func() {
		for {
			c, err := ln.Accept()
			if err != nil {
				return
			}
			c.Close()
		}
	}()
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	status, _, _ := applyHTTPOp(ctx, &http.Client{Timeout: time.Second}, http.MethodGet, "http://"+ln.Addr().String()+"/k/k0", "", history.OpGet)
	if status != history.StatusInfo {
		t.Fatalf("reset: %s", status)
	}
}

func TestHTTPJSONValueAndRedirect(t *testing.T) {
	var saw string
	mux := http.NewServeMux()
	mux.HandleFunc("/v3/kv/range", func(w http.ResponseWriter, r *http.Request) {
		b, _ := io.ReadAll(r.Body)
		if r.Header.Get("Content-Type") != "application/json" {
			http.Error(w, "type", http.StatusBadRequest)
			return
		}
		switch string(b) {
		case `{"key":"azA="}`:
			_, _ = io.WriteString(w, `{"kvs":[{"value":"djE="}],"count":"1"}`)
		case `{"key":"bWlzcw=="}`:
			_, _ = io.WriteString(w, `{"header":{"revision":"2"}}`)
		case `{"key":"bad"}`:
			_, _ = io.WriteString(w, `{"results":[{"error":"bad"}]}`)
		default:
			http.Error(w, "unexpected "+string(b), http.StatusBadRequest)
		}
	})
	mux.HandleFunc("/leader", func(w http.ResponseWriter, r *http.Request) {
		b, _ := io.ReadAll(r.Body)
		saw = r.Method + " " + string(b)
		w.WriteHeader(http.StatusOK)
	})
	mux.HandleFunc("/follow", func(w http.ResponseWriter, r *http.Request) {
		http.Redirect(w, r, "/leader", http.StatusMovedPermanently)
	})
	srv := httptest.NewServer(mux)
	defer srv.Close()
	client := &http.Client{Timeout: time.Second}

	status, val, absent, _ := applyHTTPCall(context.Background(), client, httpCall{
		Method:        http.MethodPost,
		URL:           srv.URL + "/v3/kv/range",
		Body:          `{"key":"azA="}`,
		Headers:       map[string]string{"Content-Type": "application/json"},
		ValueFrom:     "kvs.0.value",
		ValueEncoding: "base64",
	}, history.OpGet)
	if status != history.StatusOK || absent || val != "v1" {
		t.Fatalf("json get: %s %q absent=%v", status, val, absent)
	}
	status, val, absent, _ = applyHTTPCall(context.Background(), client, httpCall{
		Method:    http.MethodPost,
		URL:       srv.URL + "/v3/kv/range",
		Body:      `{"key":"bWlzcw=="}`,
		Headers:   map[string]string{"Content-Type": "application/json"},
		ValueFrom: "kvs.0.value",
	}, history.OpGet)
	if status != history.StatusOK || !absent || val != "" {
		t.Fatalf("missing json: %s %q absent=%v", status, val, absent)
	}
	status, _, _, _ = applyHTTPCall(context.Background(), client, httpCall{
		Method:    http.MethodPost,
		URL:       srv.URL + "/v3/kv/range",
		Body:      `{"key":"bad"}`,
		Headers:   map[string]string{"Content-Type": "application/json"},
		ErrorFrom: []string{"results.0.error"},
	}, history.OpPut)
	if status != history.StatusFail {
		t.Fatalf("error_from: %s", status)
	}
	status, _, _, _ = applyHTTPCall(context.Background(), client, httpCall{
		Method: http.MethodPost,
		URL:    srv.URL + "/follow",
		Body:   `{"a":1}`,
	}, history.OpPut)
	if status != history.StatusOK || saw != `POST {"a":1}` {
		t.Fatalf("redirect: status=%s saw=%q", status, saw)
	}

	vars := map[string]string{"key": "k0", "value": "v1", "old": ""}
	addKVEncodings(vars)
	got := expandWorkload(`{"key":"${key_b64}","value":"${value_b64}"}`, vars)
	if got != `{"key":"azA=","value":"djE="}` {
		t.Fatalf("b64 template: %s", got)
	}
}

func TestHTTPValueFromExpandsKey(t *testing.T) {
	mux := http.NewServeMux()
	mux.HandleFunc("/key/k0", func(w http.ResponseWriter, r *http.Request) {
		_, _ = io.WriteString(w, `{"k0":"v1-0"}`)
	})
	mux.HandleFunc("/key/missing", func(w http.ResponseWriter, r *http.Request) {
		_, _ = io.WriteString(w, `{"missing":""}`)
	})
	srv := httptest.NewServer(mux)
	defer srv.Close()
	y := &YAMLAdapter{cfg: yamlTarget{Workload: yamlWorkload{
		Get: yamlKVCall{
			Method:    http.MethodGet,
			URL:       srv.URL + "/key/${key}",
			ValueFrom: "${key}",
		},
	}}}
	ctx := context.Background()
	client := &http.Client{Timeout: time.Second}
	host := strings.TrimPrefix(srv.URL, "http://")
	status, val, absent, _ := y.doOp(ctx, nil, client, history.OpGet, "k0", "v1-0", "", host, 1, 0)
	if status != history.StatusOK || absent || val != "v1-0" {
		t.Fatalf("dynamic key: %s %q absent=%v", status, val, absent)
	}
	status, val, absent, _ = y.doOp(ctx, nil, client, history.OpGet, "missing", "", "", host, 1, 0)
	if status != history.StatusOK || !absent || val != "" {
		t.Fatalf("empty dynamic value: %s %q absent=%v", status, val, absent)
	}
}

func TestExecOpStatus(t *testing.T) {
	ctx := context.Background()
	status, val, absent := applyExecOp(ctx, []string{"/bin/sh", "-c", "printf 'found'"}, history.OpGet)
	if status != history.StatusOK || absent || val != "found" {
		t.Fatalf("exec get: %s %q absent=%v", status, val, absent)
	}
	status, _, absent = applyExecOp(ctx, []string{"/bin/sh", "-c", "exit 0"}, history.OpGet)
	if status != history.StatusOK || !absent {
		t.Fatalf("exec empty get: %s absent=%v", status, absent)
	}
	status, _, _ = applyExecOp(ctx, []string{"/bin/sh", "-c", "exit 3"}, history.OpPut)
	if status != history.StatusFail {
		t.Fatalf("exec fail: %s", status)
	}
	tctx, cancel := context.WithTimeout(ctx, 30*time.Millisecond)
	defer cancel()
	status, _, _ = applyExecOp(tctx, []string{"/bin/sleep", "2"}, history.OpPut)
	if status != history.StatusInfo {
		t.Fatalf("exec timeout: %s", status)
	}
}

func TestExecOpInfoExitCodeContract(t *testing.T) {
	ctx := context.Background()

	// 1. Exit 0 on put and get (StatusOK, stdout parsed for get).
	status, val, absent, detail := applyExecOpWithDetail(ctx, []string{"/bin/sh", "-c", "exit 0"}, history.OpPut)
	if status != history.StatusOK || val != "" || absent || detail != "" {
		t.Fatalf("put exit 0 = (%s, %q, absent=%v, detail=%q)", status, val, absent, detail)
	}
	status, val, absent, detail = applyExecOpWithDetail(ctx, []string{"/bin/sh", "-c", "printf 'val-42\\n'"}, history.OpGet)
	if status != history.StatusOK || val != "val-42" || absent || detail != "" {
		t.Fatalf("get exit 0 = (%s, %q, absent=%v, detail=%q)", status, val, absent, detail)
	}

	// 2. Exit 1 on put -> StatusFail.
	status, _, _, detail = applyExecOpWithDetail(ctx, []string{"/bin/sh", "-c", "echo 'rejected' >&2; exit 1"}, history.OpPut)
	if status != history.StatusFail || detail != "rejected" {
		t.Fatalf("put exit 1 = (%s, detail=%q); want fail, rejected", status, detail)
	}

	// 3. Exit 120 on put, cas, and delete -> StatusInfo with trimmed stderr retained.
	for _, op := range []string{history.OpPut, history.OpCas, "delete"} {
		status, _, _, detail = applyExecOpWithDetail(ctx, []string{"/bin/sh", "-c", "printf '  ambiguous_raft_err\\nleadership_lost  \\n' >&2; exit 120"}, op)
		if status != history.StatusInfo || detail != "ambiguous_raft_err leadership_lost" {
			t.Fatalf("%s exit 120 = (%s, detail=%q); want info, 'ambiguous_raft_err leadership_lost'", op, status, detail)
		}
	}

	// Verify opRunner records StatusInfo + trimmed Error in history.jsonl (not a harness error).
	y := &YAMLAdapter{cfg: yamlTarget{Workload: yamlWorkload{
		Driver: "exec_op",
		Exec: yamlExecWorkload{
			Put: []string{"/bin/sh", "-c", "echo 'ambiguous_transport curl_rc=52' >&2; exit \"$FUSS_INFO_EXIT_CODE\""},
		},
	}}}
	log := history.NewLog(time.Now())
	r := &opRunner{
		process:  1,
		rng:      rand.New(rand.NewSource(7)),
		log:      log,
		keyspace: 1,
		ops:      []string{history.OpPut},
		targets:  []string{"127.0.0.1:1"},
		timeout:  time.Second,
		last:     map[string]string{},
		invokeDetail: func(c context.Context, op, key, value, old, target string, expectedVersion int64) (string, string, bool, *int64, string) {
			return y.doOpDetail(c, nil, nil, op, key, value, old, target, 1, expectedVersion)
		},
	}
	r.once(ctx, true, "127.0.0.1:1")
	snap := log.Snapshot()
	if len(snap) != 1 || snap[0].Status != history.StatusInfo || snap[0].Error != "ambiguous_transport curl_rc=52" {
		t.Fatalf("recorded op = %+v; want StatusInfo with stderr error", snap)
	}
	jsonl, err := history.WriteJSONL(snap)
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(string(jsonl), `"status":"info"`) || !strings.Contains(string(jsonl), `"error":"ambiguous_transport curl_rc=52"`) {
		t.Fatalf("history.jsonl missing status/error:\n%s", jsonl)
	}

	// 4. Exit 120 on get and parent timeout on get -> consistent StatusFail read policy.
	status, _, _, detail = applyExecOpWithDetail(ctx, []string{"/bin/sh", "-c", "echo 'read_err' >&2; exit 120"}, history.OpGet)
	if status != history.StatusFail || detail != "read_err" {
		t.Fatalf("get exit 120 = (%s, detail=%q); want fail, read_err", status, detail)
	}
	getTimeoutCtx, getCancel := context.WithTimeout(ctx, 30*time.Millisecond)
	defer getCancel()
	status, _, _, _ = applyExecOpWithDetail(getTimeoutCtx, []string{"/bin/sleep", "2"}, history.OpGet)
	if status != history.StatusFail {
		t.Fatalf("get parent timeout = %s; want fail", status)
	}

	// 5. Subprocess receives FUSS_INFO_EXIT_CODE=120 in its environment (overriding any prior value).
	t.Setenv(EnvInfoExitCode, "99")
	status, val, absent, _ = applyExecOpWithDetail(ctx, []string{"/bin/sh", "-c", `printf '%s' "$FUSS_INFO_EXIT_CODE"`}, history.OpGet)
	if status != history.StatusOK || absent || val != strconv.Itoa(ExecOpInfoExitCode) {
		t.Fatalf("env %s = (%s, %q, absent=%v); want ok, %d", EnvInfoExitCode, status, val, absent, ExecOpInfoExitCode)
	}

	// 6. Exit 127 / missing binary -> StatusFail (never StatusInfo).
	status, _, _, _ = applyExecOpWithDetail(ctx, []string{"/bin/sh", "-c", "exit 127"}, history.OpPut)
	if status != history.StatusFail {
		t.Fatalf("put exit 127 = %s; want fail", status)
	}
	status, _, _, _ = applyExecOpWithDetail(ctx, []string{filepath.Join(t.TempDir(), "does-not-exist")}, history.OpPut)
	if status != history.StatusFail {
		t.Fatalf("missing binary = %s; want fail", status)
	}
	// Signal death without parent timeout -> StatusFail (never StatusInfo).
	status, _, _, _ = applyExecOpWithDetail(ctx, []string{"/bin/sh", "-c", "kill -9 $$"}, history.OpPut)
	if status != history.StatusFail {
		t.Fatalf("signal death without timeout = %s; want fail", status)
	}

	// 7. Parent per-op context timeout on write -> StatusInfo even with ExitCode() == -1.
	putTimeoutCtx, putCancel := context.WithTimeout(ctx, 40*time.Millisecond)
	defer putCancel()
	status, _, _, _ = applyExecOpWithDetail(putTimeoutCtx, []string{"/bin/sleep", "2"}, history.OpPut)
	if status != history.StatusInfo {
		t.Fatalf("put parent timeout = %s; want info", status)
	}
}

func TestExecOpTimeoutKillsProcessGroup(t *testing.T) {
	pidPath := filepath.Join(t.TempDir(), "child.pid")
	script := fmt.Sprintf("sleep 30 & echo $! > %q; wait", pidPath)
	ctx, cancel := context.WithTimeout(context.Background(), 400*time.Millisecond)
	defer cancel()
	status, _, _ := applyExecOp(ctx, []string{"/bin/sh", "-c", script}, history.OpPut)
	if status != history.StatusInfo {
		t.Fatalf("status %s", status)
	}
	b, err := os.ReadFile(pidPath)
	if err != nil {
		t.Fatal(err)
	}
	pid, err := strconv.Atoi(strings.TrimSpace(string(b)))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = syscall.Kill(pid, syscall.SIGKILL) })
	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		alive, zombie := inspectProc(pid)
		if !alive && !zombie {
			return
		}
		time.Sleep(20 * time.Millisecond)
	}
	alive, zombie := inspectProc(pid)
	t.Fatalf("child %d alive=%v zombie=%v", pid, alive, zombie)
}

func TestRunCoreChecks(t *testing.T) {
	lost := []history.OpRecord{
		{Process: 1, Op: history.OpPut, Key: "k", Value: "a", CallNS: 0, ReturnNS: 10, Status: history.StatusOK},
		{Process: 2, Op: history.OpGet, Key: "k", Value: "", CallNS: 20, ReturnNS: 30, Status: history.StatusOK},
	}
	dir := t.TempDir()
	cr, html := runCoreChecks(coreSpec{
		ops:              lost,
		obs:              []history.Observation{{Key: "k", Absent: true, Status: history.StatusOK}},
		porcupine:        true,
		porcupineTimeout: time.Second,
		set:              true,
		htmlPath:         dir,
	})
	if cr.Verdict != "NONLINEARIZABLE" {
		t.Fatalf("verdict %s", cr.Verdict)
	}
	if len(html) == 0 {
		t.Fatal("no html bytes")
	}
	if _, err := os.Stat(filepath.Join(dir, "porcupine.html")); err != nil {
		t.Fatal(err)
	}

	cr, html = runCoreChecks(coreSpec{
		ops: lost,
		obs: []history.Observation{{Key: "k", Absent: true, Status: history.StatusOK}},
		set: true,
	})
	if cr.Verdict != "LOST WRITE" || len(html) != 0 {
		t.Fatalf("set verdict %s html %d", cr.Verdict, len(html))
	}

	cr, _ = runCoreChecks(coreSpec{
		ops: []history.OpRecord{
			{Process: 1, Op: history.OpGet, Key: "k", CallNS: 100, Status: history.StatusFail},
			{Process: 1, Op: history.OpGet, Key: "k", CallNS: 110, Status: history.StatusFail},
		},
		eventually: &yamlEventuallyCheck{N: 1},
		quietStart: 100,
		quietEnd:   200,
	})
	if cr.Verdict != "UNAVAILABLE" {
		t.Fatalf("eventually %s", cr.Verdict)
	}

	okOps := []history.OpRecord{
		{Process: 1, Op: history.OpPut, Key: "k", Value: "a", CallNS: 100, ReturnNS: 110, Status: history.StatusOK},
		{Process: 2, Op: history.OpGet, Key: "k", Value: "a", CallNS: 120, ReturnNS: 130, Status: history.StatusOK},
	}
	cr, html = runCoreChecks(coreSpec{
		ops:              okOps,
		obs:              []history.Observation{{Key: "k", Value: "a", Status: history.StatusOK}},
		quietStart:       100,
		quietEnd:         200,
		porcupine:        true,
		porcupineTimeout: time.Second,
		set:              true,
		eventually:       &yamlEventuallyCheck{N: 1},
	})
	if cr.Verdict != "PASS" || cr.Evidence == 0 || len(html) != 0 {
		t.Fatalf("pass verdict %s evidence %d html %d", cr.Verdict, cr.Evidence, len(html))
	}
}

func TestOpRunnerRecordsTarget(t *testing.T) {
	log := history.NewLog(time.Now())
	w := &opRunner{
		process:  1,
		rng:      rand.New(rand.NewSource(1)),
		log:      log,
		keyspace: 1,
		ops:      []string{history.OpPut, history.OpGet},
		targets:  []string{"127.0.0.1:23791", "node0"},
		timeout:  time.Second,
		last:     map[string]string{},
		invoke: func(ctx context.Context, op, key, value, old, target string, expectedVersion int64) (string, string, bool, *int64) {
			if op == history.OpGet {
				return history.StatusOK, "v1", false, nil
			}
			return history.StatusOK, "", false, nil
		},
	}
	w.once(context.Background(), true, "127.0.0.1:23791")
	w.once(context.Background(), false, "node0")
	got := log.Snapshot()
	if len(got) != 2 || got[0].Op != history.OpPut || got[0].Target != "127.0.0.1:23791" || got[1].Target != "node0" {
		t.Fatalf("%+v", got)
	}
	body, err := history.WriteJSONL(got)
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(string(body), `"target":"127.0.0.1:23791"`) || !strings.Contains(string(body), `"target":"node0"`) {
		t.Fatalf("jsonl:\n%s", body)
	}
}

func TestInfoOnlyHistoryIsNotVacuousPass(t *testing.T) {
	ops := []history.OpRecord{
		{Process: 1, Op: history.OpPut, Key: "k", Value: "v1", CallNS: 1, ReturnNS: 2, Status: history.StatusInfo},
		{Process: 2, Op: history.OpGet, Key: "k", Value: "v1", CallNS: 3, ReturnNS: 4, Status: history.StatusInfo},
	}
	cr, html := runCoreChecks(coreSpec{ops: ops, porcupine: true, porcupineTimeout: time.Second})
	if cr.Verdict != "UNKNOWN" || cr.Reason != "empty_history" || cr.Evidence != 0 || len(html) != 0 {
		t.Fatalf("info-only core check %+v html %d", cr, len(html))
	}
	if verdictFromCheck(cr) == "PASS" {
		t.Fatalf("verdictFromCheck turned empty evidence into %s", verdictFromCheck(cr))
	}

	log := history.NewLog(time.Now())
	for _, op := range ops {
		log.Append(op)
	}
	bt := NewBaseTrial(1, t.TempDir(), "", "info-only")
	bt.Data()["history"] = log
	y := &YAMLAdapter{cfg: yamlTarget{
		Check: yamlCheck{Porcupine: &yamlPorcupineCheck{timeout: time.Second}},
	}}
	checked := y.checkHistory(bt)
	if checked.Verdict == "PASS" || checked.Evidence != 0 {
		t.Fatalf("checkHistory %+v", checked)
	}
	withProps := &YAMLAdapter{cfg: yamlTarget{
		Properties: yamlProperties{Always: []yamlProperty{{
			Name:      "lin",
			yamlCheck: yamlCheck{Porcupine: &yamlPorcupineCheck{timeout: time.Second}},
		}}},
	}}
	got := withProps.finishCheck(bt, CheckResult{Verdict: "PASS", Evidence: 1})
	if got.Evidence != 0 || verdictFromCheck(got) == "PASS" {
		t.Fatalf("finishCheck would report verdict %s acks %d (%s)", verdictFromCheck(got), got.Evidence, got.Verdict)
	}
}

func TestNodesNotReadyDoesNotMaskNonlinearizable(t *testing.T) {
	ops := []history.OpRecord{
		{Process: 1, Op: history.OpPut, Key: "k", Value: "v1", Target: "node0", CallNS: 100, ReturnNS: 200, Status: history.StatusOK},
		{Process: 2, Op: history.OpPut, Key: "k", Value: "v2", Target: "node1", CallNS: 180, ReturnNS: 280, Status: history.StatusOK},
		{Process: 3, Op: history.OpGet, Key: "k", Value: "v1", Target: "node2", CallNS: 300, ReturnNS: 400, Status: history.StatusOK},
		{Process: 1, Op: history.OpGet, Key: "k", Value: "", Target: "node0", CallNS: 500, ReturnNS: 600, Status: history.StatusOK},
	}
	log := history.NewLog(time.Now())
	for _, op := range ops {
		log.Append(op)
	}
	bt := NewBaseTrial(1, t.TempDir(), "", "mask")
	bt.Data()["history"] = log
	y := &YAMLAdapter{cfg: yamlTarget{
		Properties: yamlProperties{Always: []yamlProperty{{
			Name:      "lin",
			yamlCheck: yamlCheck{Porcupine: &yamlPorcupineCheck{timeout: time.Second}},
		}}},
	}}
	got := y.finishCheck(bt, CheckResult{
		Verdict:  "UNKNOWN",
		Reason:   "nodes_not_ready",
		Evidence: 1,
		Problems: []error{fmt.Errorf("nemesis: nodes not ready after quiet_period")},
	})
	if got.Verdict != "NONLINEARIZABLE" || got.Summary == "" {
		t.Fatalf("nodes_not_ready masked the history: %+v", got)
	}
	if verdictFromCheck(got) != "NONLINEARIZABLE" {
		t.Fatalf("trial verdict %s", verdictFromCheck(got))
	}
	if !correctnessFailure(&adapterTrialResult{verdict: verdictFromCheck(got), reason: got.Reason}) {
		t.Fatal("auto-shrink would skip a nonlinearizable trial")
	}
	dir := t.TempDir()
	scenario := filepath.Join(dir, "scenario.yaml")
	if err := os.WriteFile(scenario, []byte("name: mask\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	out := filepath.Join(dir, "bundle")
	if err := writeReplayBundle(out, scenario, scenario, "mask", 1, replayFacts{
		Verdict:        got.Verdict,
		CheckReason:    got.Reason,
		FailureSummary: got.Summary,
		History:        ops,
		HasHistory:     true,
	}); err != nil {
		t.Fatal(err)
	}
	body, err := os.ReadFile(filepath.Join(out, "summary.txt"))
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(string(body), "NONLINEARIZABLE") {
		t.Fatalf("summary.txt:\n%s", body)
	}
}

func TestPassWorkloadAcksCountOKOps(t *testing.T) {
	log := history.NewLog(time.Now())
	for i := 0; i < 4; i++ {
		log.Append(history.OpRecord{
			Process: 1, Op: history.OpPut, Key: "k", Value: "v",
			CallNS: int64(100 + i*10), ReturnNS: int64(105 + i*10), Status: history.StatusOK,
		})
	}
	log.Append(history.OpRecord{
		Process: 2, Op: history.OpGet, Key: "k", CallNS: 150, ReturnNS: 160, Status: history.StatusFail,
	})
	bt := NewBaseTrial(1, t.TempDir(), "", "acks")
	bt.Data()["history"] = log
	bt.Data()["quiet_start_ns"] = int64(100)
	bt.Data()["quiet_end_ns"] = int64(200)
	y := &YAMLAdapter{cfg: yamlTarget{
		Properties: yamlProperties{
			Eventually: []yamlProperty{{
				Name:      "eventually_available",
				yamlCheck: yamlCheck{Eventually: &yamlEventuallyCheck{N: 1}},
			}},
		},
	}}
	cr := y.finishCheck(bt, CheckResult{Verdict: "PASS", Evidence: 1})
	if cr.Verdict != "PASS" || cr.Evidence != 4 {
		t.Fatalf("pass verdict %s acks %d", cr.Verdict, cr.Evidence)
	}

	unknown := y.finishCheck(bt, CheckResult{Verdict: "UNKNOWN", Reason: "nodes_not_ready", Evidence: 1})
	if unknown.Verdict != "UNKNOWN" || unknown.Evidence != 4 {
		t.Fatalf("unknown verdict %s acks %d", unknown.Verdict, unknown.Evidence)
	}

	rules := &YAMLAdapter{}
	kept := rules.finishCheck(bt, CheckResult{Verdict: "PASS", Evidence: 7})
	if kept.Verdict != "PASS" || kept.Evidence != 7 {
		t.Fatalf("rule check verdict %s acks %d", kept.Verdict, kept.Evidence)
	}
}

func TestNonlinearizableSummaryBundle(t *testing.T) {
	ops := []history.OpRecord{
		{Process: 1, Op: history.OpPut, Key: "k", Value: "v1", Target: "node0", CallNS: 100, ReturnNS: 200, Status: history.StatusOK},
		{Process: 2, Op: history.OpPut, Key: "k", Value: "v2", Target: "node1", CallNS: 180, ReturnNS: 280, Status: history.StatusOK},
		{Process: 3, Op: history.OpGet, Key: "k", Value: "v1", Target: "node2", CallNS: 300, ReturnNS: 400, Status: history.StatusOK},
		{Process: 1, Op: history.OpGet, Key: "k", Value: "", Target: "node0", CallNS: 500, ReturnNS: 600, Status: history.StatusOK},
		{Process: 4, Op: history.OpPut, Key: "other", Value: "z", Target: "node1", CallNS: 100, ReturnNS: 150, Status: history.StatusOK},
		{Process: 4, Op: history.OpGet, Key: "other", Value: "z", Target: "node1", CallNS: 160, ReturnNS: 180, Status: history.StatusOK},
	}
	events := []NemesisEvent{
		{TimestampNS: 10, Action: "pause_node", Targets: []string{"node2"}},
		{TimestampNS: 50, Action: "heal_all"},
		{TimestampNS: 450, Action: "isolate_node", Targets: []string{"node0"}, Mode: "reset", Direction: "both"},
		{TimestampNS: 900, Action: "heal_all"},
	}
	cr, html := runCoreChecks(coreSpec{
		ops:              ops,
		porcupine:        true,
		porcupineTimeout: time.Second,
		nemesis:          events,
	})
	if cr.Verdict != "NONLINEARIZABLE" {
		t.Fatalf("verdict %s", cr.Verdict)
	}
	if cr.Evidence != 6 {
		t.Fatalf("acks %d", cr.Evidence)
	}
	for _, want := range []string{"NONLINEARIZABLE key=k", "first illegal:", "op=get", "target=node0", "v1", "v2", "action=isolate_node", "ops:", "nemesis:"} {
		if !strings.Contains(cr.Summary, want) {
			t.Fatalf("summary missing %q:\n%s", want, cr.Summary)
		}
	}
	if strings.Contains(cr.Summary, "pause_node") {
		t.Fatalf("healed pause leaked into the window:\n%s", cr.Summary)
	}
	opLines := 0
	for _, line := range strings.Split(cr.Summary, "\n") {
		if strings.Contains(line, " put ") || strings.Contains(line, " get ") {
			opLines++
		}
	}
	if opLines < 3 || opLines > 6 {
		t.Fatalf("op rows %d\n%s", opLines, cr.Summary)
	}
	if len(html) == 0 {
		t.Fatal("no porcupine html")
	}

	dir := t.TempDir()
	scenario := filepath.Join(dir, "scenario.yaml")
	if err := os.WriteFile(scenario, []byte("name: repkv-bug\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	out := filepath.Join(dir, "bundle")
	if err := writeReplayBundle(out, scenario, scenario, "repkv-bug", 1, replayFacts{
		Verdict:        "NONLINEARIZABLE",
		History:        ops,
		HasHistory:     true,
		Nemesis:        events,
		HasNemesis:     true,
		PorcupineHTML:  html,
		FailureSummary: cr.Summary,
	}); err != nil {
		t.Fatal(err)
	}
	if _, err := os.Stat(filepath.Join(out, "porcupine.html")); err != nil {
		t.Fatal(err)
	}
	body, err := os.ReadFile(filepath.Join(out, "summary.txt"))
	if err != nil {
		t.Fatal(err)
	}
	text := string(body)
	if !strings.Contains(text, "op=get") || !strings.Contains(text, "v1") || !strings.Contains(text, "action=isolate_node") {
		t.Fatalf("summary.txt:\n%s", text)
	}
}

func TestErrorFromNestedObject(t *testing.T) {
	mux := http.NewServeMux()
	mux.HandleFunc("/err", func(w http.ResponseWriter, r *http.Request) {
		_, _ = io.WriteString(w, `{"Err":{"QuorumNotEnough":{"cluster":3}}}`)
	})
	mux.HandleFunc("/ok", func(w http.ResponseWriter, r *http.Request) {
		_, _ = io.WriteString(w, `{"Ok":{"value":"v1"}}`)
	})
	mux.HandleFunc("/false", func(w http.ResponseWriter, r *http.Request) {
		_, _ = io.WriteString(w, `{"Err":false}`)
	})
	mux.HandleFunc("/empty", func(w http.ResponseWriter, r *http.Request) {
		_, _ = io.WriteString(w, `{"Err":""}`)
	})
	mux.HandleFunc("/null", func(w http.ResponseWriter, r *http.Request) {
		_, _ = io.WriteString(w, `{"Err":null}`)
	})
	mux.HandleFunc("/obj", func(w http.ResponseWriter, r *http.Request) {
		_, _ = io.WriteString(w, `{"Err":{}}`)
	})
	srv := httptest.NewServer(mux)
	defer srv.Close()
	client := &http.Client{Timeout: time.Second}

	status, _, _, _ := applyHTTPCall(context.Background(), client, httpCall{
		Method:    http.MethodPut,
		URL:       srv.URL + "/err",
		ErrorFrom: []string{"Err"},
	}, history.OpPut)
	if status != history.StatusFail {
		t.Fatalf("nested Err: %s", status)
	}
	status, val, absent, _ := applyHTTPCall(context.Background(), client, httpCall{
		Method:    http.MethodGet,
		URL:       srv.URL + "/ok",
		ValueFrom: "Ok.value",
		ErrorFrom: []string{"Err"},
	}, history.OpGet)
	if status != history.StatusOK || absent || val != "v1" {
		t.Fatalf("ok body: %s %q absent=%v", status, val, absent)
	}
	for _, path := range []string{"/false", "/empty", "/null", "/obj"} {
		status, _, _, _ = applyHTTPCall(context.Background(), client, httpCall{
			Method:    http.MethodPut,
			URL:       srv.URL + path,
			ErrorFrom: []string{"Err"},
		}, history.OpPut)
		if status != history.StatusOK {
			t.Fatalf("%s: %s", path, status)
		}
	}
}

func TestErrorFromStringOrSlice(t *testing.T) {
	var one yamlKVCall
	if err := yaml.Unmarshal([]byte("error_from: results.0.error\n"), &one); err != nil {
		t.Fatal(err)
	}
	if strings.Join(one.ErrorFrom, ",") != "results.0.error" {
		t.Fatalf("string form: %#v", one.ErrorFrom)
	}
	var many yamlKVCall
	if err := yaml.Unmarshal([]byte("error_from: [error, results.0.error]\ninfo_on_error_contains: [\"leadership lost\"]\n"), &many); err != nil {
		t.Fatal(err)
	}
	if strings.Join(many.ErrorFrom, ",") != "error,results.0.error" || strings.Join(many.InfoOnErrorContains, ",") != "leadership lost" {
		t.Fatalf("list form: %#v info %#v", many.ErrorFrom, many.InfoOnErrorContains)
	}

	mux := http.NewServeMux()
	mux.HandleFunc("/lost", func(w http.ResponseWriter, r *http.Request) {
		_, _ = io.WriteString(w, `{"results":[],"error":"leadership lost while committing log"}`)
	})
	mux.HandleFunc("/ready", func(w http.ResponseWriter, r *http.Request) {
		_, _ = io.WriteString(w, `{"results":[],"error":"not ready"}`)
	})
	mux.HandleFunc("/stmt", func(w http.ResponseWriter, r *http.Request) {
		_, _ = io.WriteString(w, `{"results":[{"error":"no such table: kv"}]}`)
	})
	srv := httptest.NewServer(mux)
	defer srv.Close()
	client := &http.Client{Timeout: time.Second}
	call := httpCall{
		Method:              http.MethodPost,
		ErrorFrom:           []string(many.ErrorFrom),
		InfoOnErrorContains: many.InfoOnErrorContains,
	}
	call.URL = srv.URL + "/lost"
	if status, _, _, _ := applyHTTPCall(context.Background(), client, call, history.OpPut); status != history.StatusInfo {
		t.Fatalf("leadership lost: %s", status)
	}
	call.URL = srv.URL + "/ready"
	if status, _, _, _ := applyHTTPCall(context.Background(), client, call, history.OpPut); status != history.StatusFail {
		t.Fatalf("not ready: %s", status)
	}
	call.URL = srv.URL + "/stmt"
	if status, _, _, _ := applyHTTPCall(context.Background(), client, call, history.OpPut); status != history.StatusFail {
		t.Fatalf("statement error: %s", status)
	}
	oneCall := httpCall{Method: http.MethodPost, URL: srv.URL + "/stmt", ErrorFrom: []string(one.ErrorFrom)}
	if status, _, _, _ := applyHTTPCall(context.Background(), client, oneCall, history.OpPut); status != history.StatusFail {
		t.Fatalf("string error_from: %s", status)
	}
	oneCall.URL = srv.URL + "/lost"
	if status, _, _, _ := applyHTTPCall(context.Background(), client, oneCall, history.OpPut); status != history.StatusOK {
		t.Fatalf("string error_from ignores top-level error: %s", status)
	}
	getCall := call
	getCall.URL = srv.URL + "/ready"
	getCall.ValueFrom = "results.0.values.0.0"
	getCall.InfoOnErrorContains = nil
	status, val, absent, _ := applyHTTPCall(context.Background(), client, getCall, history.OpGet)
	if status != history.StatusFail || absent || val != "" {
		t.Fatalf("get not ready: %s %q absent=%v", status, val, absent)
	}
}

func readRESPCommand(r *bufio.Reader) ([]string, error) {
	line, err := r.ReadString('\n')
	if err != nil {
		return nil, err
	}
	if len(line) < 3 || line[0] != '*' || !strings.HasSuffix(line, "\r\n") {
		return nil, fmt.Errorf("bad array header: %q", line)
	}
	n, err := strconv.Atoi(line[1 : len(line)-2])
	if err != nil || n <= 0 {
		return nil, fmt.Errorf("bad array count: %q", line)
	}
	args := make([]string, 0, n)
	for i := 0; i < n; i++ {
		hdr, err := r.ReadString('\n')
		if err != nil {
			return nil, err
		}
		if len(hdr) < 3 || hdr[0] != '$' || !strings.HasSuffix(hdr, "\r\n") {
			return nil, fmt.Errorf("bad bulk header: %q", hdr)
		}
		sz, err := strconv.Atoi(hdr[1 : len(hdr)-2])
		if err != nil || sz < 0 {
			return nil, fmt.Errorf("bad bulk len: %q", hdr)
		}
		buf := make([]byte, sz+2)
		if _, err := io.ReadFull(r, buf); err != nil {
			return nil, err
		}
		if buf[sz] != '\r' || buf[sz+1] != '\n' {
			return nil, fmt.Errorf("missing CRLF")
		}
		args = append(args, string(buf[:sz]))
	}
	return args, nil
}

func startFakeRESPServer(t *testing.T) string {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	done := make(chan struct{})
	var (
		mu    sync.Mutex
		store = map[string]string{}
		wg    sync.WaitGroup
	)
	wg.Add(1)
	go func() {
		defer wg.Done()
		for {
			conn, err := ln.Accept()
			if err != nil {
				return
			}
			wg.Add(1)
			go func(c net.Conn) {
				defer wg.Done()
				defer c.Close()
				args, err := readRESPCommand(bufio.NewReader(c))
				if err != nil || len(args) < 2 {
					return
				}
				cmd, key := strings.ToUpper(args[0]), args[1]
				switch key {
				case "eof":
					return
				case "hang":
					<-done
					return
				case "err-try":
					_, _ = io.WriteString(c, "-TRY 127.0.0.1:6379\r\n")
					return
				case "err-generic":
					_, _ = io.WriteString(c, "-ERR write failed: not leader\r\n")
					return
				case "err-ambig":
					_, _ = io.WriteString(c, "-ERR leadership lost while committing\r\n")
					return
				}
				switch cmd {
				case "SET":
					if len(args) != 3 {
						_, _ = io.WriteString(c, "-ERR wrong arity\r\n")
						return
					}
					mu.Lock()
					store[key] = args[2]
					mu.Unlock()
					_, _ = io.WriteString(c, "+OK\r\n")
				case "GET":
					mu.Lock()
					val, ok := store[key]
					mu.Unlock()
					if !ok {
						_, _ = io.WriteString(c, "$-1\r\n")
						return
					}
					_, _ = fmt.Fprintf(c, "$%d\r\n%s\r\n", len(val), val)
				default:
					_, _ = io.WriteString(c, "-ERR unknown command\r\n")
				}
			}(conn)
		}
	}()
	t.Cleanup(func() {
		close(done)
		_ = ln.Close()
		wg.Wait()
	})
	return ln.Addr().String()
}

func TestRESPKVDriver(t *testing.T) {
	addr := startFakeRESPServer(t)
	ctx := context.Background()
	infoSubstrs := []string{"leadership lost"}

	// SET +OK
	status, val, absent := applyRESPOp(ctx, addr, history.OpPut, "k0", "v1-0", time.Second, infoSubstrs)
	if status != history.StatusOK || val != "" || absent {
		t.Fatalf("SET +OK: status=%s val=%q absent=%v", status, val, absent)
	}
	// GET existing value
	status, val, absent = applyRESPOp(ctx, addr, history.OpGet, "k0", "", time.Second, infoSubstrs)
	if status != history.StatusOK || val != "v1-0" || absent {
		t.Fatalf("GET value: status=%s val=%q absent=%v", status, val, absent)
	}
	// GET missing key ($-1) -> absent ok
	status, val, absent = applyRESPOp(ctx, addr, history.OpGet, "missing", "", time.Second, infoSubstrs)
	if status != history.StatusOK || val != "" || !absent {
		t.Fatalf("GET nil: status=%s val=%q absent=%v", status, val, absent)
	}
	// -TRY / -ERR -> fail
	status, _, _ = applyRESPOp(ctx, addr, history.OpPut, "err-try", "v", time.Second, infoSubstrs)
	if status != history.StatusFail {
		t.Fatalf("SET -TRY: status=%s", status)
	}
	status, _, _ = applyRESPOp(ctx, addr, history.OpGet, "err-generic", "", time.Second, infoSubstrs)
	if status != history.StatusFail {
		t.Fatalf("GET -ERR: status=%s", status)
	}
	// info_on_error_contains -> info on put, fail on get
	status, _, _ = applyRESPOp(ctx, addr, history.OpPut, "err-ambig", "v", time.Second, infoSubstrs)
	if status != history.StatusInfo {
		t.Fatalf("SET info_on_error_contains: status=%s", status)
	}
	status, _, _ = applyRESPOp(ctx, addr, history.OpGet, "err-ambig", "", time.Second, infoSubstrs)
	if status != history.StatusFail {
		t.Fatalf("GET matching info_on_error_contains should still fail: status=%s", status)
	}
	// EOF -> info
	status, _, _ = applyRESPOp(ctx, addr, history.OpPut, "eof", "v", time.Second, infoSubstrs)
	if status != history.StatusInfo {
		t.Fatalf("EOF: status=%s", status)
	}
	// Timeout -> info
	status, _, _ = applyRESPOp(ctx, addr, history.OpGet, "hang", "", 40*time.Millisecond, infoSubstrs)
	if status != history.StatusInfo {
		t.Fatalf("timeout: status=%s", status)
	}
	// Context cancellation unblocks a stalled read immediately even with a long timeout
	cancelCtx, cancelNow := context.WithCancel(ctx)
	time.AfterFunc(30*time.Millisecond, cancelNow)
	start := time.Now()
	status, _, _ = applyRESPOp(cancelCtx, addr, history.OpGet, "hang", "", 2*time.Second, infoSubstrs)
	if status != history.StatusInfo {
		t.Fatalf("cancel: status=%s", status)
	}
	if elapsed := time.Since(start); elapsed >= 500*time.Millisecond {
		t.Fatalf("cancel took %v, expected immediate unblock before 2s timeout", elapsed)
	}
	// Pre-cancelled context never stalls for timeout
	preCtx, preCancel := context.WithCancel(ctx)
	preCancel()
	start = time.Now()
	status, _, _ = applyRESPOp(preCtx, addr, history.OpGet, "hang", "", 2*time.Second, infoSubstrs)
	if status != history.StatusInfo {
		t.Fatalf("pre-cancelled: status=%s", status)
	}
	if elapsed := time.Since(start); elapsed >= 500*time.Millisecond {
		t.Fatalf("pre-cancelled took %v, expected immediate return", elapsed)
	}

	// End-to-end YAML workload + post-quiet readBack + CheckSet
	cfgPath := writeYAML(t, fmt.Sprintf(`name: resp-fixture
topology: {nodes: 1}
nemesis: {duration: 1s, interval: 1s, actions: [{type: heal_all}]}
workload:
  driver: resp_kv
  workers: 2
  rate: 80
  keyspace: 2
  timeout: 500ms
  targets: %q
  info_on_error_contains: ["leadership lost"]
check:
  set: {}
`, addr))
	y, err := LoadYAMLTarget(cfgPath)
	if err != nil {
		t.Fatal(err)
	}
	bt := NewBaseTrial(7, t.TempDir(), "", "acks")
	stop, err := y.startWorkload(bt, nil, rand.New(rand.NewSource(7)), time.Now())
	if err != nil {
		t.Fatal(err)
	}
	time.Sleep(120 * time.Millisecond)
	stop()

	log, _ := bt.Data()["history"].(*history.Log)
	ops := log.Snapshot()
	if len(ops) == 0 {
		t.Fatal("expected recorded resp_kv ops")
	}
	for _, op := range ops {
		if op.Target != addr {
			t.Fatalf("op missing target %q: %+v", addr, op)
		}
	}
	obs := y.readBack(bt, log, []string{addr})
	if len(obs) == 0 {
		t.Fatal("expected post-quiet read-back observations")
	}
	if kind, msg := history.CheckSet(log.Snapshot(), obs); kind != "pass" {
		t.Fatalf("CheckSet = %s (%s)", kind, msg)
	}
}

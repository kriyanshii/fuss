package engine

import (
	"bufio"
	"context"
	"encoding/json"
	"fmt"
	"math/rand"
	"os"
	"os/exec"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"

	"github.com/kriyanshii/fuss/history"
	"github.com/kriyanshii/fuss/pkg/elle"
)

func TestPipeHelperProcess(t *testing.T) {
	if os.Getenv("GO_WANT_PIPE_HELPER") != "1" {
		return
	}
	mode := os.Getenv("GO_PIPE_HELPER_MODE")
	if mode == "" {
		mode = "kv"
	}
	fmt.Fprintf(os.Stderr, "pipe-helper-diag mode=%s pid=%d\n", mode, os.Getpid())
	if mode == "crashinit" {
		fmt.Fprintln(os.Stderr, "pipe-helper-crashinit")
		os.Exit(1)
	}
	if mode == "crashloopmid" {
		flag := os.Getenv("GO_PIPE_CRASH_FLAG")
		if flag != "" {
			if _, err := os.Stat(flag); err == nil {
				fmt.Fprintln(os.Stderr, "pipe-helper-crashloopmid")
				os.Exit(1)
			}
		}
	}
	defer os.Exit(0)

	in := bufio.NewReader(os.Stdin)
	store := map[string]string{}
	strayOnce := false
	for {
		line, err := readBoundedLine(in, 8<<20)
		if err != nil {
			os.Exit(0)
		}
		var req PipeRequest
		if err := json.Unmarshal(line, &req); err != nil {
			os.Exit(2)
		}
		switch req.Op {
		case "init":
			writeHelperResp(PipeResponse{ID: req.ID, Status: PipeStatusOK, Protocol: 1})
			if mode == "blockstdin" {
				select {}
			}
			if mode == "hangclose" {
				startHangChild()
				select {}
			}
		case "shutdown":
			writeHelperResp(PipeResponse{ID: req.ID, Status: PipeStatusOK})
			os.Exit(0)
		case "put":
			store[req.Key] = req.Value
			writeHelperResp(PipeResponse{ID: req.ID, Status: PipeStatusOK})
		case "get":
			if (mode == "hang" || mode == "race") && req.Key == "hang" {
				startHangChild()
				select {}
			}
			if mode == "badjson" && req.Key == "badjson" {
				fmt.Fprintln(os.Stdout, "{not-json")
				continue
			}
			if mode == "idmismatch" && req.Key == "mismatch" {
				writeHelperResp(PipeResponse{ID: req.ID + 99, Status: PipeStatusOK, Found: boolPtr(true), Value: "x"})
				continue
			}
			if (mode == "crashop" || mode == "race" || mode == "crashloopmid") && req.Key == "crash" {
				if mode == "crashloopmid" {
					if flag := os.Getenv("GO_PIPE_CRASH_FLAG"); flag != "" {
						_ = os.WriteFile(flag, []byte("1"), 0o644)
					}
				}
				fmt.Fprintln(os.Stderr, "pipe-helper-crashop")
				os.Exit(1)
			}
			if (mode == "slow" || mode == "race") && req.Key == "slow" {
				time.Sleep(time.Second)
			}
			if mode == "omitfound" {
				fmt.Fprintf(os.Stdout, "{\"id\":%d,\"status\":\"ok\",\"value\":\"x\"}\n", req.ID)
				continue
			}
			if mode == "statusinfo" && req.Key == "info" {
				writeHelperResp(PipeResponse{ID: req.ID, Status: PipeStatusInfo, Error: "worker info"})
				continue
			}
			if mode == "trailgarbage" {
				fmt.Fprintf(os.Stdout, "{\"id\":%d,\"status\":\"ok\"} trailing\n", req.ID)
				continue
			}
			if mode == "nullresp" {
				fmt.Fprintln(os.Stdout, "null")
				continue
			}
			v, ok := store[req.Key]
			writeHelperResp(PipeResponse{ID: req.ID, Status: PipeStatusOK, Found: boolPtr(ok), Value: v})
			if mode == "strayline" && !strayOnce {
				strayOnce = true
				writeHelperResp(PipeResponse{ID: req.ID, Status: PipeStatusOK, Found: boolPtr(ok), Value: v})
			}
		case "cas":
			cur, ok := store[req.Key]
			if !ok || cur != req.Old {
				writeHelperResp(PipeResponse{ID: req.ID, Status: PipeStatusFail, Error: "cas mismatch"})
				continue
			}
			store[req.Key] = req.New
			writeHelperResp(PipeResponse{ID: req.ID, Status: PipeStatusOK})
		case "delete":
			delete(store, req.Key)
			writeHelperResp(PipeResponse{ID: req.ID, Status: PipeStatusOK})
		case "txn":
			if path := os.Getenv("GO_PIPE_TARGET_FILE"); path != "" {
				_ = os.WriteFile(path, []byte(req.Target), 0o644)
			}
			if mode == "toolong" {
				fmt.Fprintln(os.Stdout, strings.Repeat("x", 300))
				continue
			}
			if mode == "txnhang" {
				select {}
			}
			if mode == "crashloopmid" {
				if flag := os.Getenv("GO_PIPE_CRASH_FLAG"); flag != "" {
					_ = os.WriteFile(flag, []byte("1"), 0o644)
				}
				fmt.Fprintln(os.Stderr, "pipe-helper-crashop")
				os.Exit(1)
			}
			if mode == "txnnullread" {
				fmt.Fprintf(os.Stdout, "{\"id\":%d,\"status\":\"ok\",\"mops\":[[\"r\",\"k0\",null],[\"append\",\"k0\",1]]}\n", req.ID)
				continue
			}
			if mode == "txnomitread" {
				fmt.Fprintf(os.Stdout, "{\"id\":%d,\"status\":\"ok\",\"mops\":[[\"r\",\"k0\"],[\"append\",\"k0\",1]]}\n", req.ID)
				continue
			}
			if mode == "txnshortmops" {
				flag := os.Getenv("GO_PIPE_SHORT_FLAG")
				if flag == "" {
					flag = os.TempDir() + "/pipe-short-flag"
				}
				if _, err := os.Stat(flag); err != nil {
					_ = os.WriteFile(flag, []byte("1"), 0o644)
					fmt.Fprintf(os.Stdout, "{\"id\":%d,\"status\":\"ok\",\"mops\":[[\"r\",\"k0\",[]]]}\n", req.ID)
					continue
				}
			}
			writeHelperResp(PipeResponse{ID: req.ID, Status: PipeStatusOK, Mops: helperTxnMops(req.Mops, mode == "largetxn")})
			if mode == "txnstray" && !strayOnce {
				strayOnce = true
				writeHelperResp(PipeResponse{ID: req.ID, Status: PipeStatusOK, Mops: helperTxnMops(req.Mops, false)})
			}
		default:
			writeHelperResp(PipeResponse{ID: req.ID, Status: PipeStatusFail, Error: "unknown op"})
		}
	}
}

func boolPtr(v bool) *bool { return &v }

func writeHelperResp(resp PipeResponse) {
	body, _ := json.Marshal(resp)
	fmt.Fprintf(os.Stdout, "%s\n", body)
}

func startHangChild() {
	cmd := exec.Command("sleep", "60")
	if err := cmd.Start(); err != nil {
		fmt.Fprintf(os.Stderr, "sleep start: %v\n", err)
		return
	}
	if path := os.Getenv("GO_PIPE_CHILD_PID_FILE"); path != "" {
		_ = os.WriteFile(path, []byte(strconv.Itoa(cmd.Process.Pid)), 0o644)
	}
	fmt.Fprintf(os.Stderr, "grandchild=%d\n", cmd.Process.Pid)
}

func helperTxnMops(raw json.RawMessage, large bool) json.RawMessage {
	var rows [][]any
	if err := json.Unmarshal(raw, &rows); err != nil {
		return raw
	}
	out := make([]any, 0, len(rows))
	for _, row := range rows {
		if len(row) >= 1 {
			kind, _ := row[0].(string)
			if kind == "r" {
				key := ""
				if len(row) > 1 {
					key = fmt.Sprint(row[1])
				}
				read := []int64{}
				if large {
					read = make([]int64, 40<<10)
					for i := range read {
						read[i] = int64(i)
					}
				}
				out = append(out, []any{"r", key, read})
				continue
			}
		}
		out = append(out, row)
	}
	body, _ := json.Marshal(out)
	return body
}

func pipeHelperConfig(t *testing.T, mode string, extra map[string]string) PipeConfig {
	t.Helper()
	env := map[string]string{
		"GO_WANT_PIPE_HELPER": "1",
		"GO_PIPE_HELPER_MODE": mode,
	}
	for k, v := range extra {
		env[k] = v
	}
	return PipeConfig{
		Cmd:          []string{os.Args[0], "-test.run=TestPipeHelperProcess", "-test.count=1"},
		Env:          env,
		StartTimeout: 5 * time.Second,
		OpTimeout:    2 * time.Second,
		StopGrace:    200 * time.Millisecond,
		MaxLineBytes: pipeDefaultMaxLineBytes,
	}
}

func TestPipeWorkerKVThroughputAndCorrectness(t *testing.T) {
	pool, err := startPipePool(pipeHelperConfig(t, "kv", nil), 1, []string{"127.0.0.1:1"})
	if err != nil {
		t.Fatal(err)
	}
	defer pool.Close()

	pid0 := pool.OSPid(0)
	if pid0 == 0 {
		t.Fatal("missing worker pid")
	}
	ctx := context.Background()
	for i := 0; i < 1000; i++ {
		key := fmt.Sprintf("k%d", i%7)
		switch i % 4 {
		case 0:
			resp, _, err := pool.Call(ctx, 0, PipeRequest{Op: "put", Key: key, Value: fmt.Sprintf("v%d", i)})
			if err != nil || resp.Status != PipeStatusOK {
				t.Fatalf("put %d: resp=%+v err=%v", i, resp, err)
			}
		case 1:
			resp, _, err := pool.Call(ctx, 0, PipeRequest{Op: "get", Key: key})
			if err != nil || resp.Status != PipeStatusOK {
				t.Fatalf("get %d: resp=%+v err=%v", i, resp, err)
			}
		case 2:
			_, _, err := pool.Call(ctx, 0, PipeRequest{Op: "cas", Key: key, Old: "missing", New: "n"})
			if err != nil {
				t.Fatalf("cas %d: %v", i, err)
			}
		case 3:
			resp, _, err := pool.Call(ctx, 0, PipeRequest{Op: "delete", Key: key})
			if err != nil || resp.Status != PipeStatusOK {
				t.Fatalf("delete %d: resp=%+v err=%v", i, resp, err)
			}
		}
		if got := pool.OSPid(0); got != pid0 {
			t.Fatalf("worker pid changed at op %d: %d -> %d", i, pid0, got)
		}
	}

	if _, _, err := pool.Call(ctx, 0, PipeRequest{Op: "delete", Key: "absent"}); err != nil {
		t.Fatal(err)
	}
	missing, _, err := pool.Call(ctx, 0, PipeRequest{Op: "get", Key: "absent"})
	if err != nil {
		t.Fatal(err)
	}
	if missing.Found == nil || *missing.Found || missing.Value != "" {
		t.Fatalf("missing get = %+v, want found=false", missing)
	}
	if _, _, err := pool.Call(ctx, 0, PipeRequest{Op: "put", Key: "empty", Value: ""}); err != nil {
		t.Fatal(err)
	}
	empty, _, err := pool.Call(ctx, 0, PipeRequest{Op: "get", Key: "empty"})
	if err != nil {
		t.Fatal(err)
	}
	if empty.Found == nil || !*empty.Found || empty.Value != "" {
		t.Fatalf("empty get = %+v, want found=true value=\"\"", empty)
	}

	status, _, absent, _ := pool.kv(ctx, 0, history.OpGet, "absent", "", "", "")
	if status != history.StatusOK || !absent {
		t.Fatalf("kv absent = %s absent=%v", status, absent)
	}
	status, got, absent, _ := pool.kv(ctx, 0, history.OpGet, "empty", "", "", "")
	if status != history.StatusOK || absent || got != "" {
		t.Fatalf("kv empty = %s %q absent=%v", status, got, absent)
	}
}

func TestPipeWorkerTimeoutKillsPGIDAndRetiresPID(t *testing.T) {
	pidFile := t.TempDir() + "/child.pid"
	cfg := pipeHelperConfig(t, "hang", map[string]string{"GO_PIPE_CHILD_PID_FILE": pidFile})
	cfg.OpTimeout = 300 * time.Millisecond
	pool, err := startPipePool(cfg, 1, []string{"127.0.0.1:1"})
	if err != nil {
		t.Fatal(err)
	}
	defer pool.Close()

	oldPID := pool.PID(0)
	ctx, cancel := context.WithTimeout(context.Background(), cfg.OpTimeout)
	resp, used, err := pool.Call(ctx, 0, PipeRequest{Op: "get", Key: "hang", TimeoutMS: cfg.OpTimeout.Milliseconds()})
	cancel()
	if err == nil || !strings.Contains(err.Error(), ErrWorkerReset.Error()) {
		t.Fatalf("hang err=%v resp=%+v", err, resp)
	}
	if resp.Status != PipeStatusInfo {
		t.Fatalf("status %s, want info", resp.Status)
	}
	if used != oldPID {
		t.Fatalf("used pid %d, want old %d", used, oldPID)
	}
	if pool.PID(0) == oldPID {
		t.Fatalf("jepsen pid did not retire: %d", oldPID)
	}

	deadline := time.Now().Add(2 * time.Second)
	var childPID int
	for time.Now().Before(deadline) {
		b, rerr := os.ReadFile(pidFile)
		if rerr == nil {
			childPID, _ = strconv.Atoi(strings.TrimSpace(string(b)))
			if childPID > 0 {
				break
			}
		}
		time.Sleep(20 * time.Millisecond)
	}
	if childPID == 0 {
		t.Fatal("grandchild pid not reported")
	}
	dead := false
	for time.Now().Before(deadline) {
		if err := syscall.Kill(childPID, 0); err == syscall.ESRCH {
			dead = true
			break
		}
		time.Sleep(20 * time.Millisecond)
	}
	if !dead {
		t.Fatalf("grandchild %d still alive", childPID)
	}

	ok, _, err := pool.Call(context.Background(), 0, PipeRequest{Op: "put", Key: "after", Value: "1"})
	if err != nil || ok.Status != PipeStatusOK {
		t.Fatalf("respawn put: resp=%+v err=%v", ok, err)
	}
}

func TestPipeWorkerMalformedJSONAndIDMismatch(t *testing.T) {
	cfg := pipeHelperConfig(t, "badjson", nil)
	pool, err := startPipePool(cfg, 1, []string{"127.0.0.1:1"})
	if err != nil {
		t.Fatal(err)
	}
	resp, _, err := pool.Call(context.Background(), 0, PipeRequest{Op: "get", Key: "badjson"})
	if err == nil || !strings.Contains(err.Error(), ErrWorkerReset.Error()) {
		t.Fatalf("badjson err=%v resp=%+v", err, resp)
	}
	if resp.Status != PipeStatusInfo {
		t.Fatalf("status %s", resp.Status)
	}
	if !strings.Contains(resp.Error, "pipe-helper-diag") && !strings.Contains(err.Error(), "pipe-helper-diag") {
		t.Fatalf("missing stderr diagnostics: resp=%+v err=%v", resp, err)
	}
	ok, _, err := pool.Call(context.Background(), 0, PipeRequest{Op: "put", Key: "a", Value: "1"})
	if err != nil || ok.Status != PipeStatusOK {
		t.Fatalf("respawn after badjson: %+v %v", ok, err)
	}
	_ = pool.Close()

	cfg = pipeHelperConfig(t, "idmismatch", nil)
	pool, err = startPipePool(cfg, 1, []string{"127.0.0.1:1"})
	if err != nil {
		t.Fatal(err)
	}
	defer pool.Close()
	old := pool.PID(0)
	resp, used, err := pool.Call(context.Background(), 0, PipeRequest{Op: "get", Key: "mismatch"})
	if err == nil || !strings.Contains(err.Error(), ErrWorkerReset.Error()) {
		t.Fatalf("mismatch err=%v resp=%+v", err, resp)
	}
	if !strings.Contains(resp.Error, "pipe-helper-diag") && !strings.Contains(err.Error(), "pipe-helper-diag") {
		t.Fatalf("missing stderr diagnostics: resp=%+v err=%v", resp, err)
	}
	if used != old || pool.PID(0) == old {
		t.Fatalf("pid not retired: used=%d old=%d now=%d", used, old, pool.PID(0))
	}
	ok, _, err = pool.Call(context.Background(), 0, PipeRequest{Op: "put", Key: "b", Value: "2"})
	if err != nil || ok.Status != PipeStatusOK {
		t.Fatalf("respawn after mismatch: %+v %v", ok, err)
	}
}

func TestPipeWorkerLargeListAppendPayload(t *testing.T) {
	cfg := pipeHelperConfig(t, "largetxn", nil)
	pool, err := startPipePool(cfg, 1, []string{"127.0.0.1:1"})
	if err != nil {
		t.Fatal(err)
	}
	invoke := []elle.MicroOp{{Kind: elle.MicroRead, Key: "k0"}, {Kind: elle.MicroAppend, Key: "k0", Append: 1}}
	completed, status, _ := pool.txn(context.Background(), 0, "127.0.0.1:1", invoke)
	if status != elle.OpOk {
		t.Fatalf("large txn status %s", status)
	}
	if len(completed) != 2 || len(completed[0].Read) < 1000 {
		t.Fatalf("large txn read len %d", len(completed[0].Read))
	}
	raw, _ := encodeElleMops(completed)
	if len(raw) < 128<<10 {
		t.Fatalf("large txn payload %d bytes, want > 128KiB", len(raw))
	}
	_ = pool.Close()

	cfg = pipeHelperConfig(t, "toolong", nil)
	cfg.MaxLineBytes = 128
	pool, err = startPipePool(cfg, 1, []string{"127.0.0.1:1"})
	if err != nil {
		t.Fatal(err)
	}
	defer pool.Close()
	_, status, _ = pool.txn(context.Background(), 0, "", invoke)
	if status != elle.OpInfo {
		t.Fatalf("oversize status %s, want info", status)
	}
}

func TestPipeWorkerCrashLoopCircuitBreaker(t *testing.T) {
	cfg := pipeHelperConfig(t, "crashinit", nil)
	cfg.StartTimeout = time.Second
	start := time.Now()
	_, err := startPipePool(cfg, 1, []string{"127.0.0.1:1"})
	if err == nil {
		t.Fatal("expected crash loop")
	}
	if !strings.Contains(err.Error(), "worker_crash_loop") {
		t.Fatalf("err %v, want worker_crash_loop", err)
	}
	if !strings.Contains(err.Error(), "pipe-helper-crashinit") && !strings.Contains(err.Error(), "pipe-helper-diag") {
		t.Fatalf("err %v, want stderr snippet", err)
	}
	if time.Since(start) > 8*time.Second {
		t.Fatalf("crash loop hung for %s", time.Since(start))
	}
}

func TestPipeDriverConcurrentRace(t *testing.T) {
	cfg := pipeHelperConfig(t, "race", nil)
	cfg.OpTimeout = 400 * time.Millisecond
	pool, err := startPipePool(cfg, 8, []string{"127.0.0.1:1"})
	if err != nil {
		t.Fatal(err)
	}
	var wg sync.WaitGroup
	errCh := make(chan error, 8)
	for slot := 0; slot < 8; slot++ {
		wg.Add(1)
		go func(slot int) {
			defer wg.Done()
			for i := 0; i < 200; i++ {
				key := fmt.Sprintf("s%d-%d", slot, i%5)
				var req PipeRequest
				switch {
				case i%37 == 0:
					req = PipeRequest{Op: "get", Key: "slow"}
				case i%53 == 0:
					req = PipeRequest{Op: "get", Key: "crash"}
				default:
					req = PipeRequest{Op: "put", Key: key, Value: strconv.Itoa(i)}
				}
				ctx, cancel := context.WithTimeout(context.Background(), cfg.OpTimeout)
				resp, _, err := pool.Call(ctx, slot, req)
				cancel()
				if err != nil && !strings.Contains(err.Error(), ErrWorkerReset.Error()) && !strings.Contains(err.Error(), "worker_crash_loop") {
					errCh <- fmt.Errorf("slot %d op %d: %v resp=%+v", slot, i, err, resp)
					return
				}
			}
		}(slot)
	}
	wg.Wait()
	close(errCh)
	for err := range errCh {
		t.Fatal(err)
	}
	pids := make([]int, 8)
	for i := 0; i < 8; i++ {
		pids[i] = pool.OSPid(i)
	}
	if err := pool.Close(); err != nil {
		t.Fatal(err)
	}
	for i, pid := range pids {
		if pid == 0 {
			continue
		}
		if err := syscall.Kill(pid, 0); err != syscall.ESRCH {
			t.Fatalf("slot %d pid %d still alive after Close: %v", i, pid, err)
		}
	}
}

func TestPipeConfigValidation(t *testing.T) {
	head := `name: pipe-fixture
topology: {nodes: 1}
nemesis: {duration: 1s, interval: 1s, actions: [{type: heal_all}]}
`
	validKV := head + `
workload:
  driver: pipe_kv
  workers: 2
  rate: 5
  cmd: ["${dir}/worker", "${binary}"]
  env: {BIN: "${binary}", ROOT: "${dir}"}
  start_timeout: 3s
  stop_grace: 250ms
  max_line_bytes: 2048
`
	a, err := LoadYAMLTarget(writeYAML(t, validKV))
	if err != nil {
		t.Fatal(err)
	}
	w := a.cfg.Workload
	if w.Driver != "pipe_kv" || w.Workers != 2 || w.timeout != 2*time.Second || w.startTimeout != 3*time.Second || w.stopGrace != 250*time.Millisecond || w.maxLineBytes != 2048 {
		t.Fatalf("pipe_kv loaded %+v timeout=%s start=%s grace=%s max=%d", w, w.timeout, w.startTimeout, w.stopGrace, w.maxLineBytes)
	}
	vars := map[string]string{"dir": "/tmp/trial", "binary": "/opt/db"}
	gotCmd := expandPipeCmd(w.Cmd, vars)
	if strings.Join(gotCmd, " ") != "/tmp/trial/worker /opt/db" {
		t.Fatalf("cmd expansion %v", gotCmd)
	}
	gotEnv := expandPipeEnv(w.Env, vars)
	if gotEnv["BIN"] != "/opt/db" || gotEnv["ROOT"] != "/tmp/trial" {
		t.Fatalf("env expansion %v", gotEnv)
	}

	validOp := head + `
workload:
  driver: pipe_op
  cmd: ["${binary}"]
check:
  list_append:
    txns: 4
    min_ok_txns: 0
`
	a, err = LoadYAMLTarget(writeYAML(t, validOp))
	if err != nil {
		t.Fatal(err)
	}
	if a.cfg.Workload.Driver != "pipe_op" || a.cfg.Workload.timeout != 2*time.Second || a.cfg.Workload.maxLineBytes != pipeDefaultMaxLineBytes {
		t.Fatalf("pipe_op loaded %+v", a.cfg.Workload)
	}
	if !a.listAppendEnabled() {
		t.Fatal("pipe_op list_append should be enabled without endpoint")
	}

	rejects := []struct{ body, want string }{
		{head + "workload: {driver: pipe_kv}\n", "workload.cmd is required"},
		{head + "workload: {driver: pipe_op, cmd: [\"/bin/true\"], start_timeout: 0s}\n", "start_timeout"},
		{head + "workload: {driver: pipe_kv, cmd: [\"/bin/true\"], stop_grace: -1s}\n", "stop_grace"},
		{head + "workload: {driver: pipe_kv, cmd: [\"/bin/true\"], max_line_bytes: -1}\n", "max_line_bytes"},
		{head + "workload: {driver: pipe_kv, cmd: [\"/bin/true\"], max_line_bytes: 1}\n", "max_line_bytes"},
		{head + "workload: {driver: exec_op, exec: {command: [/bin/true]}, start_timeout: 1s}\n", "start_timeout requires pipe_kv or pipe_op"},
		{head + "workload: {driver: http_kv, targets: loopback, get: {url: /k}, stop_grace: 1s}\n", "stop_grace requires pipe_kv or pipe_op"},
		{head + "workload: {driver: http_kv, targets: loopback, get: {url: /k}, cmd: [\"/bin/true\"]}\n", "workload.cmd requires pipe_kv or pipe_op"},
		{head + "workload: {driver: http_kv, targets: loopback, get: {url: /k}, env: {A: b}}\n", "workload.env requires pipe_kv or pipe_op"},
		{head + "workload: {driver: exec_op, exec: {command: [/bin/true]}, cmd: [\"/bin/true\"]}\n", "workload.cmd requires pipe_kv or pipe_op"},
		{head + "workload: {driver: exec_op, exec: {command: [/bin/true]}, env: {A: b}}\n", "workload.env requires pipe_kv or pipe_op"},
	}
	for _, tc := range rejects {
		if _, err := LoadYAMLTarget(writeYAML(t, tc.body)); err == nil || !strings.Contains(err.Error(), tc.want) {
			t.Fatalf("load %q err=%v want %q", tc.body, err, tc.want)
		}
	}
}

func TestPipeReadBoundedLine(t *testing.T) {
	r := bufio.NewReader(strings.NewReader("hello\nworld\n"))
	got, err := readBoundedLine(r, 16)
	if err != nil || string(got) != "hello" {
		t.Fatalf("got %q err=%v", got, err)
	}
	long := strings.Repeat("a", 100) + "\n"
	r = bufio.NewReaderSize(strings.NewReader(long), 16)
	if _, err := readBoundedLine(r, 32); err != ErrLineTooLong {
		t.Fatalf("err=%v, want ErrLineTooLong", err)
	}
}

func TestPipeWorkerBlockedStdinWriteRespectsTimeout(t *testing.T) {
	cfg := pipeHelperConfig(t, "blockstdin", nil)
	cfg.OpTimeout = 300 * time.Millisecond
	pool, err := startPipePool(cfg, 1, []string{"127.0.0.1:1"})
	if err != nil {
		t.Fatal(err)
	}
	defer pool.Close()

	start := time.Now()
	ctx, cancel := context.WithTimeout(context.Background(), cfg.OpTimeout)
	resp, _, err := pool.Call(ctx, 0, PipeRequest{Op: "put", Key: "k", Value: strings.Repeat("x", 256<<10), TimeoutMS: cfg.OpTimeout.Milliseconds()})
	cancel()
	if time.Since(start) > 2*time.Second {
		t.Fatalf("blocked stdin write hung for %s", time.Since(start))
	}
	if err == nil || !strings.Contains(err.Error(), ErrWorkerReset.Error()) {
		t.Fatalf("blocked write err=%v resp=%+v", err, resp)
	}
}

func TestPipeWorkerCloseUnblocksHungStdinAndKillsGrandchild(t *testing.T) {
	pidFile := t.TempDir() + "/child.pid"
	cfg := pipeHelperConfig(t, "hangclose", map[string]string{"GO_PIPE_CHILD_PID_FILE": pidFile})
	cfg.StopGrace = 200 * time.Millisecond
	pool, err := startPipePool(cfg, 1, []string{"127.0.0.1:1"})
	if err != nil {
		t.Fatal(err)
	}

	deadline := time.Now().Add(2 * time.Second)
	var childPID int
	for time.Now().Before(deadline) {
		b, rerr := os.ReadFile(pidFile)
		if rerr == nil {
			childPID, _ = strconv.Atoi(strings.TrimSpace(string(b)))
			if childPID > 0 {
				break
			}
		}
		time.Sleep(20 * time.Millisecond)
	}
	if childPID == 0 {
		t.Fatal("grandchild pid not reported")
	}

	start := time.Now()
	if err := pool.Close(); err != nil {
		t.Fatal(err)
	}
	if time.Since(start) > 2*time.Second {
		t.Fatalf("Close hung for %s", time.Since(start))
	}
	dead := false
	for time.Now().Before(deadline) {
		if err := syscall.Kill(childPID, 0); err == syscall.ESRCH {
			dead = true
			break
		}
		time.Sleep(20 * time.Millisecond)
	}
	if !dead {
		t.Fatalf("grandchild %d still alive after Close", childPID)
	}
}

func TestPipePoolCloseUnblocksHungCall(t *testing.T) {
	cfg := pipeHelperConfig(t, "hang", nil)
	cfg.OpTimeout = 5 * time.Second
	pool, err := startPipePool(cfg, 1, []string{"127.0.0.1:1"})
	if err != nil {
		t.Fatal(err)
	}

	done := make(chan struct{})
	go func() {
		defer close(done)
		ctx, cancel := context.WithTimeout(context.Background(), cfg.OpTimeout)
		defer cancel()
		_, _, _ = pool.Call(ctx, 0, PipeRequest{Op: "get", Key: "hang", TimeoutMS: cfg.OpTimeout.Milliseconds()})
	}()
	time.Sleep(50 * time.Millisecond)

	start := time.Now()
	if err := pool.Close(); err != nil {
		t.Fatal(err)
	}
	if time.Since(start) > 2*time.Second {
		t.Fatalf("pool.Close hung for %s", time.Since(start))
	}
	select {
	case <-done:
	case <-time.After(2 * time.Second):
		t.Fatal("hung Call did not return after pool.Close")
	}
}

func TestPipeKVGetOmittedFoundTriggersReset(t *testing.T) {
	cfg := pipeHelperConfig(t, "omitfound", nil)
	pool, err := startPipePool(cfg, 1, []string{"127.0.0.1:1"})
	if err != nil {
		t.Fatal(err)
	}
	defer pool.Close()

	oldPID := pool.PID(0)
	status, _, absent, detail := pool.kv(context.Background(), 0, history.OpGet, "k", "", "", "")
	if status != history.StatusInfo {
		t.Fatalf("omitted found status %s absent=%v detail=%s, want info", status, absent, detail)
	}
	if pool.PID(0) == oldPID {
		t.Fatalf("omitted found did not retire pid %d", oldPID)
	}
}

func TestPipeWorkerStatusInfoRetiresPIDWithoutCrashLoop(t *testing.T) {
	cfg := pipeHelperConfig(t, "statusinfo", nil)
	pool, err := startPipePool(cfg, 1, []string{"127.0.0.1:1"})
	if err != nil {
		t.Fatal(err)
	}
	defer pool.Close()

	osPID := pool.OSPid(0)
	if osPID == 0 {
		t.Fatal("missing worker pid")
	}
	for i := 0; i < 8; i++ {
		old := pool.PID(0)
		resp, used, err := pool.Call(context.Background(), 0, PipeRequest{Op: "get", Key: "info"})
		if err != nil {
			t.Fatalf("info call %d: %v", i, err)
		}
		if resp.Status != PipeStatusInfo {
			t.Fatalf("info call %d status %s", i, resp.Status)
		}
		if used != old || pool.PID(0) == old {
			t.Fatalf("info call %d pid used=%d old=%d now=%d", i, used, old, pool.PID(0))
		}
		if got := pool.OSPid(0); got != osPID {
			t.Fatalf("info call %d killed healthy worker: %d -> %d", i, osPID, got)
		}
	}
	ok, _, err := pool.Call(context.Background(), 0, PipeRequest{Op: "put", Key: "after", Value: "1"})
	if err != nil || ok.Status != PipeStatusOK {
		t.Fatalf("put after info: resp=%+v err=%v", ok, err)
	}
	if pool.Fatal() != nil {
		t.Fatalf("info responses tripped crash loop: %v", pool.Fatal())
	}
}

func TestPipeWorkerTrailingGarbageAndNullRejected(t *testing.T) {
	for _, mode := range []string{"trailgarbage", "nullresp"} {
		cfg := pipeHelperConfig(t, mode, nil)
		pool, err := startPipePool(cfg, 1, []string{"127.0.0.1:1"})
		if err != nil {
			t.Fatal(err)
		}
		resp, _, err := pool.Call(context.Background(), 0, PipeRequest{Op: "get", Key: "k"})
		_ = pool.Close()
		if err == nil || !strings.Contains(err.Error(), ErrWorkerReset.Error()) {
			t.Fatalf("%s err=%v resp=%+v", mode, err, resp)
		}
		if resp.Status != PipeStatusInfo {
			t.Fatalf("%s status %s", mode, resp.Status)
		}
	}
}

func TestPipeWorkerStraySecondLineDoesNotPoisonNextOp(t *testing.T) {
	cfg := pipeHelperConfig(t, "strayline", nil)
	pool, err := startPipePool(cfg, 1, []string{"127.0.0.1:1"})
	if err != nil {
		t.Fatal(err)
	}
	defer pool.Close()

	first, _, err := pool.Call(context.Background(), 0, PipeRequest{Op: "get", Key: "missing"})
	if err != nil || first.Status != PipeStatusOK {
		t.Fatalf("first get: resp=%+v err=%v", first, err)
	}
	time.Sleep(50 * time.Millisecond)
	second, _, err := pool.Call(context.Background(), 0, PipeRequest{Op: "put", Key: "after", Value: "1"})
	if err != nil || second.Status != PipeStatusOK {
		t.Fatalf("second op after stray line: resp=%+v err=%v", second, err)
	}
}

func TestPipePoolMidTrialCrashLoopCancelsWorkloadAndPreservesStderr(t *testing.T) {
	flag := t.TempDir() + "/crashed"
	cfg := pipeHelperConfig(t, "crashloopmid", map[string]string{"GO_PIPE_CRASH_FLAG": flag})
	cfg.StartTimeout = time.Second
	pool, err := startPipePool(cfg, 2, []string{"127.0.0.1:1"})
	if err != nil {
		t.Fatal(err)
	}
	defer pool.Close()

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	pool.setCancel(cancel)
	sibling := pool.OSPid(1)
	if sibling == 0 {
		t.Fatal("missing sibling pid")
	}

	resp, _, err := pool.Call(ctx, 0, PipeRequest{Op: "get", Key: "crash"})
	if err == nil || !strings.Contains(err.Error(), "worker_crash_loop") {
		t.Fatalf("crash loop err=%v resp=%+v", err, resp)
	}
	fatal := pool.Fatal()
	if fatal == nil || !strings.Contains(fatal.Error(), "worker_crash_loop") {
		t.Fatalf("fatal=%v", fatal)
	}
	if !strings.Contains(fatal.Error(), "pipe-helper-crashloopmid") && !strings.Contains(fatal.Error(), "pipe-helper-crashop") && !strings.Contains(err.Error(), "pipe-helper-crashloopmid") && !strings.Contains(err.Error(), "pipe-helper-crashop") {
		t.Fatalf("missing stderr diagnostics: fatal=%v err=%v", fatal, err)
	}
	select {
	case <-ctx.Done():
	case <-time.After(2 * time.Second):
		t.Fatal("crash loop did not cancel workload context")
	}
	dead := false
	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		if err := syscall.Kill(sibling, 0); err == syscall.ESRCH {
			dead = true
			break
		}
		time.Sleep(20 * time.Millisecond)
	}
	if !dead {
		t.Fatalf("sibling pid %d still alive after crash loop", sibling)
	}
}

func TestPipeOpTxnRejectsNullAndOmittedReadOnOK(t *testing.T) {
	invoke := []elle.MicroOp{{Kind: elle.MicroRead, Key: "k0"}, {Kind: elle.MicroAppend, Key: "k0", Append: 1}}
	for _, mode := range []string{"txnnullread", "txnomitread"} {
		cfg := pipeHelperConfig(t, mode, nil)
		pool, err := startPipePool(cfg, 1, []string{"127.0.0.1:1"})
		if err != nil {
			t.Fatal(err)
		}
		oldPID := pool.PID(0)
		oldOS := pool.OSPid(0)
		_, status, used := pool.txn(context.Background(), 0, "127.0.0.1:1", invoke)
		if status != elle.OpInfo {
			_ = pool.Close()
			t.Fatalf("%s status %s, want info", mode, status)
		}
		if used != oldPID {
			_ = pool.Close()
			t.Fatalf("%s used pid %d, want %d", mode, used, oldPID)
		}
		if pool.PID(0) == oldPID {
			_ = pool.Close()
			t.Fatalf("%s did not retire pid %d", mode, oldPID)
		}
		if pool.OSPid(0) == oldOS {
			_ = pool.Close()
			t.Fatalf("%s did not replace worker pid %d", mode, oldOS)
		}
		_ = pool.Close()
	}
}

func TestPipeOpDecodeElleMopsRejectsNullElementsAndBadArity(t *testing.T) {
	invoke := []elle.MicroOp{{Kind: elle.MicroRead, Key: "k0"}, {Kind: elle.MicroAppend, Key: "k0", Append: 1}}
	rejects := []string{
		`[["r","k0",[null]],["append","k0",1]]`,
		`[["r","k0",[1,null]],["append","k0",1]]`,
		`[["r","k0",[1.5]],["append","k0",1]]`,
		`[["r","k0",["1"]],["append","k0",1]]`,
		`[[],["append","k0",1]]`,
		`[["r"],["append","k0",1]]`,
		`[["r","k0"],["append","k0",1]]`,
		`[["r","k0",[],"extra"],["append","k0",1]]`,
	}
	for _, raw := range rejects {
		if _, ok := decodeElleMops(json.RawMessage(raw), invoke); ok {
			t.Fatalf("decode accepted %s", raw)
		}
	}
	got, ok := decodeElleMops(json.RawMessage(`[["r","k0",[]],["append","k0",1]]`), invoke)
	if !ok || len(got) != 2 || got[0].Read == nil || len(got[0].Read) != 0 {
		t.Fatalf("empty read decode = %+v ok=%v, want non-nil empty []int64{}", got, ok)
	}
	got, ok = decodeElleMops(json.RawMessage(`[["r","k0",[1,1]],["append","k0",1]]`), invoke)
	if !ok || len(got[0].Read) != 2 || got[0].Read[0] != 1 || got[0].Read[1] != 1 {
		t.Fatalf("duplicate read decode = %+v ok=%v", got, ok)
	}
}

func TestPipeOpNeedsResetPreservesInvokeCompletePID(t *testing.T) {
	cfg := pipeHelperConfig(t, "txnstray", nil)
	pool, err := startPipePool(cfg, 1, []string{"127.0.0.1:1"})
	if err != nil {
		t.Fatal(err)
	}
	defer pool.Close()
	invoke := []elle.MicroOp{{Kind: elle.MicroRead, Key: "k0"}, {Kind: elle.MicroAppend, Key: "k0", Append: 1}}

	invokePID := pool.PID(0)
	_, status, completePID := pool.txn(context.Background(), 0, "127.0.0.1:1", invoke)
	if status != elle.OpOk {
		t.Fatalf("first txn status %s", status)
	}
	if completePID != invokePID {
		t.Fatalf("first pair invoke=%d complete=%d", invokePID, completePID)
	}
	time.Sleep(50 * time.Millisecond)

	invokePID = pool.PID(0)
	_, status, completePID = pool.txn(context.Background(), 0, "127.0.0.1:1", invoke)
	if status != elle.OpOk {
		t.Fatalf("second txn status %s", status)
	}
	if completePID != invokePID {
		t.Fatalf("second pair invoke=%d complete=%d", invokePID, completePID)
	}

	kvCfg := pipeHelperConfig(t, "strayline", nil)
	kvPool, err := startPipePool(kvCfg, 1, []string{"127.0.0.1:1"})
	if err != nil {
		t.Fatal(err)
	}
	defer kvPool.Close()
	if _, _, err := kvPool.Call(context.Background(), 0, PipeRequest{Op: "get", Key: "missing"}); err != nil {
		t.Fatal(err)
	}
	time.Sleep(50 * time.Millisecond)
	kvPID := kvPool.PID(0)
	resp, used, err := kvPool.Call(context.Background(), 0, PipeRequest{Op: "put", Key: "k", Value: "v"})
	if err != nil || resp.Status != PipeStatusOK {
		t.Fatalf("kv after stray: resp=%+v err=%v", resp, err)
	}
	if used != kvPID {
		t.Fatalf("pipe_kv call pid %d, want invoke pid %d", used, kvPID)
	}
}

func TestPipeOpMalformedOKMopsKillsWorkerAndRetiresPID(t *testing.T) {
	cfg := pipeHelperConfig(t, "txnshortmops", map[string]string{"GO_PIPE_SHORT_FLAG": t.TempDir() + "/short"})
	pool, err := startPipePool(cfg, 1, []string{"127.0.0.1:1"})
	if err != nil {
		t.Fatal(err)
	}
	defer pool.Close()
	invoke := []elle.MicroOp{{Kind: elle.MicroRead, Key: "k0"}, {Kind: elle.MicroAppend, Key: "k0", Append: 1}}
	oldPID := pool.PID(0)
	oldOS := pool.OSPid(0)
	_, status, used := pool.txn(context.Background(), 0, "127.0.0.1:1", invoke)
	if status != elle.OpInfo {
		t.Fatalf("status %s, want info", status)
	}
	if used != oldPID || pool.PID(0) == oldPID {
		t.Fatalf("pid used=%d old=%d now=%d", used, oldPID, pool.PID(0))
	}
	if pool.OSPid(0) == 0 || pool.OSPid(0) == oldOS {
		t.Fatalf("os pid did not change: old=%d now=%d", oldOS, pool.OSPid(0))
	}
	_, status, _ = pool.txn(context.Background(), 0, "127.0.0.1:1", invoke)
	if status != elle.OpOk {
		t.Fatalf("fresh worker txn status %s", status)
	}
}

func pipeOpListAppendAdapter(t *testing.T, mode string, extra map[string]string, timeout time.Duration, explicitTxn bool) (*YAMLAdapter, *pipePool, *BaseTrial) {
	t.Helper()
	cfg := pipeHelperConfig(t, mode, extra)
	cfg.OpTimeout = timeout
	pool, err := startPipePool(cfg, 1, []string{"127.0.0.1:9"})
	if err != nil {
		t.Fatal(err)
	}
	minOk := 0
	la := &yamlListAppend{
		present:            true,
		Txns:               1,
		OpsPerTxn:          2,
		KeyCount:           1,
		MaxWritesPerKey:    4,
		Concurrency:        1,
		txnTimeout:         timeout,
		txnTimeoutExplicit: explicitTxn,
		minOkTxns:          minOk,
		models:             []elle.Model{elle.ModelStrictSerializable},
		cycleSearchTimeout: time.Second,
	}
	y := &YAMLAdapter{cfg: yamlTarget{
		Workload: yamlWorkload{Driver: "pipe_op", Workers: 1, timeout: timeout, Cmd: cfg.Cmd},
		Check:    yamlCheck{ListAppend: la},
	}}
	trial := NewBaseTrial(1, t.TempDir(), os.Args[0], "pipeop")
	trial.Data()["pipe_pool"] = pool
	return y, pool, trial
}

func TestPipeOpListAppendHonorsHostTxnTimeout(t *testing.T) {
	y, pool, trial := pipeOpListAppendAdapter(t, "txnhang", nil, 200*time.Millisecond, true)
	defer pool.Close()
	stop, err := y.startListAppend(trial, rand.New(rand.NewSource(1)))
	if err != nil {
		t.Fatal(err)
	}
	time.Sleep(300 * time.Millisecond)
	start := time.Now()
	stop()
	if time.Since(start) > time.Second {
		t.Fatalf("stop hung for %s", time.Since(start))
	}
	raw, ok := trial.Data()["list_append"].(ListAppendReport)
	if !ok {
		t.Fatal("missing list_append report")
	}
	sawInfo := false
	for _, op := range raw.History {
		if op.Type == elle.OpInfo {
			sawInfo = true
			break
		}
	}
	if !sawInfo {
		t.Fatalf("hung txn history=%+v, want OpInfo", raw.History)
	}
}

func TestPipeOpListAppendDefaultsTargetsToClientAddrs(t *testing.T) {
	targetFile := t.TempDir() + "/target"
	y, pool, trial := pipeOpListAppendAdapter(t, "kv", map[string]string{"GO_PIPE_TARGET_FILE": targetFile}, time.Second, false)
	defer pool.Close()
	trial.Data()["topology"] = &topologyRuntime{ClientProxies: []string{"127.0.0.1:19001"}}
	y.cfg.Topology.ClientViaProxy = true
	stop, err := y.startListAppend(trial, rand.New(rand.NewSource(1)))
	if err != nil {
		t.Fatal(err)
	}
	deadline := time.Now().Add(2 * time.Second)
	var got string
	for time.Now().Before(deadline) {
		b, rerr := os.ReadFile(targetFile)
		if rerr == nil && len(b) > 0 {
			got = string(b)
			break
		}
		time.Sleep(20 * time.Millisecond)
	}
	stop()
	if got != "127.0.0.1:19001" {
		t.Fatalf("req.target %q, want client proxy 127.0.0.1:19001", got)
	}
}

func TestPipeOpListAppendClosesPoolBeforeElleAndSkipsElleOnCrashLoop(t *testing.T) {
	t.Run("close_before_elle", func(t *testing.T) {
		y, pool, trial := pipeOpListAppendAdapter(t, "kv", nil, time.Second, false)
		pid := pool.OSPid(0)
		if pid == 0 {
			t.Fatal("missing worker pid")
		}
		testListAppendBeforeElle = func() {
			if err := syscall.Kill(pid, 0); err != syscall.ESRCH {
				t.Errorf("worker pid %d still alive before Elle: %v", pid, err)
			}
		}
		t.Cleanup(func() { testListAppendBeforeElle = nil })
		stop, err := y.startListAppend(trial, rand.New(rand.NewSource(1)))
		if err != nil {
			t.Fatal(err)
		}
		time.Sleep(200 * time.Millisecond)
		stop()
		if _, ok := trial.Data()["list_append"]; !ok {
			t.Fatal("expected Elle report on normal completion")
		}
	})

	t.Run("crash_loop_skips_elle", func(t *testing.T) {
		flag := t.TempDir() + "/crashed"
		y, pool, trial := pipeOpListAppendAdapter(t, "crashloopmid", map[string]string{"GO_PIPE_CRASH_FLAG": flag}, time.Second, false)
		_ = pool.Close()
		cfg := pipeHelperConfig(t, "crashloopmid", map[string]string{"GO_PIPE_CRASH_FLAG": flag})
		cfg.StartTimeout = time.Second
		cfg.OpTimeout = time.Second
		pool, err := startPipePool(cfg, 2, []string{"127.0.0.1:1"})
		if err != nil {
			t.Fatal(err)
		}
		defer pool.Close()
		trial.Data()["pipe_pool"] = pool
		y.cfg.Workload.Workers = 2
		nemesisCtx, nemesisCancel := context.WithCancel(context.Background())
		defer nemesisCancel()
		pool.setTrialCancel(nemesisCancel)
		sibling := pool.OSPid(1)
		elleRan := false
		testListAppendBeforeElle = func() { elleRan = true }
		t.Cleanup(func() { testListAppendBeforeElle = nil })
		stop, err := y.startListAppend(trial, rand.New(rand.NewSource(1)))
		if err != nil {
			t.Fatal(err)
		}
		deadline := time.Now().Add(3 * time.Second)
		for time.Now().Before(deadline) {
			if pool.FatalErr() != nil {
				break
			}
			time.Sleep(20 * time.Millisecond)
		}
		if pool.FatalErr() == nil || !strings.Contains(pool.FatalErr().Error(), "worker_crash_loop") {
			stop()
			t.Fatalf("fatal=%v", pool.FatalErr())
		}
		select {
		case <-nemesisCtx.Done():
		case <-time.After(2 * time.Second):
			stop()
			t.Fatal("crash loop did not cancel nemesis context")
		}
		stop()
		if elleRan {
			t.Fatal("evaluateListAppend ran after worker_crash_loop")
		}
		if _, ok := trial.Data()["list_append"]; ok {
			t.Fatal("crash loop stored a list_append Elle report")
		}
		if skipped, _ := trial.Data()["list_append_skipped"].(bool); !skipped {
			t.Fatal("crash loop did not skip Elle")
		}
		if sibling != 0 {
			dead := false
			until := time.Now().Add(2 * time.Second)
			for time.Now().Before(until) {
				if err := syscall.Kill(sibling, 0); err == syscall.ESRCH {
					dead = true
					break
				}
				time.Sleep(20 * time.Millisecond)
			}
			if !dead {
				t.Fatalf("sibling pid %d still alive", sibling)
			}
		}
	})
}

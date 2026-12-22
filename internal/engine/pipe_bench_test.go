package engine

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	"github.com/kriyanshii/fuss/history"
)

const (
	benchOpTimeout     = 1 * time.Second
	benchKeyspace      = 8
	benchExecMarker    = "fuss-bench-exec"
	benchHelperEnv     = "GO_WANT_PIPE_BENCH_HELPER"
	benchHelperModeEnv = "GO_PIPE_BENCH_MODE"
)

func TestPipeBenchHelperProcess(t *testing.T) {
	switch {
	case os.Getenv(benchHelperEnv) == "1" && os.Getenv(benchHelperModeEnv) == "pipe":
		runPipeBenchHelper()
	case benchExecHelperArgs() != nil:
		runExecBenchHelper(benchExecHelperArgs())
	}
}

func benchExecHelperArgs() []string {
	for i, arg := range os.Args {
		if arg == benchExecMarker && i+4 < len(os.Args) {
			return os.Args[i+1 : i+5]
		}
	}
	return nil
}

func runExecBenchHelper(args []string) {
	defer os.Exit(0)
	op, target, key, value := args[0], args[1], args[2], args[3]
	client := &http.Client{Timeout: benchOpTimeout}
	body, found, err := benchHTTPOp(client, target, op, key, value)
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
	if op == history.OpGet && found {
		_, _ = os.Stdout.Write(body)
	}
}

func runPipeBenchHelper() {
	defer os.Exit(0)
	client := &http.Client{
		Timeout: benchOpTimeout,
		Transport: &http.Transport{
			MaxIdleConns:        8,
			MaxIdleConnsPerHost: 8,
			IdleConnTimeout:     30 * time.Second,
		},
	}
	in := bufio.NewReader(os.Stdin)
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
		case "shutdown":
			writeHelperResp(PipeResponse{ID: req.ID, Status: PipeStatusOK})
			os.Exit(0)
		case "put":
			if _, _, err := benchHTTPOp(client, req.Target, history.OpPut, req.Key, req.Value); err != nil {
				writeHelperResp(PipeResponse{ID: req.ID, Status: PipeStatusFail, Error: err.Error()})
				continue
			}
			writeHelperResp(PipeResponse{ID: req.ID, Status: PipeStatusOK})
		case "get":
			body, found, err := benchHTTPOp(client, req.Target, history.OpGet, req.Key, "")
			if err != nil {
				writeHelperResp(PipeResponse{ID: req.ID, Status: PipeStatusFail, Error: err.Error()})
				continue
			}
			writeHelperResp(PipeResponse{ID: req.ID, Status: PipeStatusOK, Found: boolPtr(found), Value: string(body)})
		default:
			writeHelperResp(PipeResponse{ID: req.ID, Status: PipeStatusFail, Error: "unknown op"})
		}
	}
}

func benchHTTPOp(client *http.Client, target, op, key, value string) ([]byte, bool, error) {
	url := strings.TrimRight(target, "/") + "/k/" + key
	var req *http.Request
	var err error
	switch op {
	case history.OpPut:
		req, err = http.NewRequest(http.MethodPut, url, strings.NewReader(value))
	case history.OpGet:
		req, err = http.NewRequest(http.MethodGet, url, nil)
	default:
		return nil, false, fmt.Errorf("unsupported op %q", op)
	}
	if err != nil {
		return nil, false, err
	}
	resp, err := client.Do(req)
	if err != nil {
		return nil, false, err
	}
	defer resp.Body.Close()
	body, err := io.ReadAll(resp.Body)
	if err != nil {
		return nil, false, err
	}
	if op == history.OpGet && resp.StatusCode == http.StatusNotFound {
		return nil, false, nil
	}
	if resp.StatusCode != http.StatusOK {
		return nil, false, fmt.Errorf("%s %s: status %d", op, url, resp.StatusCode)
	}
	return bytes.TrimRight(body, "\r\n"), true, nil
}

func BenchmarkExecOpVsPipeKV(b *testing.B) {
	bin := buildBenchToyKV(b)
	for _, workers := range []int{1, 4} {
		workers := workers
		b.Run(fmt.Sprintf("exec_op/workers=%d", workers), func(b *testing.B) {
			benchmarkExecOpToyKV(b, bin, workers)
		})
		b.Run(fmt.Sprintf("pipe_kv/workers=%d", workers), func(b *testing.B) {
			benchmarkPipeKVToyKV(b, bin, workers)
		})
	}
}

func buildBenchToyKV(b *testing.B) string {
	b.Helper()
	bin := filepath.Join(b.TempDir(), "toykv")
	cmd := exec.Command("go", "build", "-o", bin, "../../examples/toykv")
	cmd.Dir = benchEngineDir(b)
	out, err := cmd.CombinedOutput()
	if err != nil {
		b.Fatalf("go build toykv: %v\n%s", err, out)
	}
	return bin
}

func benchEngineDir(b *testing.B) string {
	b.Helper()
	wd, err := os.Getwd()
	if err != nil {
		b.Fatal(err)
	}
	if filepath.Base(wd) == "engine" {
		return wd
	}
	dir := filepath.Join(wd, "internal", "engine")
	if st, err := os.Stat(dir); err == nil && st.IsDir() {
		return dir
	}
	b.Fatalf("cannot resolve internal/engine from %s", wd)
	return ""
}

func startBenchToyKV(b *testing.B, bin string) string {
	b.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		b.Fatal(err)
	}
	addr := ln.Addr().String()
	if err := ln.Close(); err != nil {
		b.Fatal(err)
	}
	dataDir := b.TempDir()
	cmd := exec.Command(bin, "-data-dir", dataDir, "-addr", addr)
	cmd.Stdout = io.Discard
	cmd.Stderr = io.Discard
	if err := cmd.Start(); err != nil {
		b.Fatal(err)
	}
	b.Cleanup(func() {
		if cmd.Process != nil {
			_ = cmd.Process.Signal(syscall.SIGTERM)
			done := make(chan struct{})
			go func() {
				_ = cmd.Wait()
				close(done)
			}()
			select {
			case <-done:
			case <-time.After(2 * time.Second):
				_ = cmd.Process.Kill()
				<-done
			}
		}
	})
	deadline := time.Now().Add(5 * time.Second)
	for {
		conn, err := net.DialTimeout("tcp", addr, 50*time.Millisecond)
		if err == nil {
			_ = conn.Close()
			return "http://" + addr
		}
		if time.Now().After(deadline) {
			b.Fatalf("toykv did not accept on %s: %v", addr, err)
		}
		time.Sleep(10 * time.Millisecond)
	}
}

func benchKVOp(i int64) (op, key, value string) {
	key = fmt.Sprintf("k%d", i%benchKeyspace)
	value = fmt.Sprintf("v%d", i%benchKeyspace)
	if i%2 == 0 {
		return history.OpPut, key, value
	}
	return history.OpGet, key, value
}

func benchmarkExecOpToyKV(b *testing.B, bin string, workers int) {
	target := startBenchToyKV(b, bin)
	helper := os.Args[0]
	adapter := &YAMLAdapter{cfg: yamlTarget{Workload: yamlWorkload{
		Driver:  "exec_op",
		timeout: benchOpTimeout,
		Exec: yamlExecWorkload{
			Put: []string{helper, "-test.run=^TestPipeBenchHelperProcess$", "-test.count=1", benchExecMarker, history.OpPut, "${target}", "${key}", "${value}"},
			Get: []string{helper, "-test.run=^TestPipeBenchHelperProcess$", "-test.count=1", benchExecMarker, history.OpGet, "${target}", "${key}", "${value}"},
		},
	}}}
	base := map[string]string{}
	b.ResetTimer()
	runBenchWorkers(b, workers, func(slot int, i int64) {
		op, key, value := benchKVOp(i)
		ctx, cancel := context.WithTimeout(context.Background(), benchOpTimeout)
		status, _, _, _, detail := adapter.doOpDetail(ctx, base, nil, op, key, value, "", target, slot+1, 0)
		cancel()
		if status != history.StatusOK {
			b.Errorf("exec_op %s %s: status=%s detail=%s", op, key, status, detail)
		}
	})
	b.StopTimer()
	b.ReportMetric(float64(b.N)/b.Elapsed().Seconds(), "ops/s")
}

func benchmarkPipeKVToyKV(b *testing.B, bin string, workers int) {
	target := startBenchToyKV(b, bin)
	pool, err := startPipePool(PipeConfig{
		Cmd:          []string{os.Args[0], "-test.run=^TestPipeBenchHelperProcess$", "-test.count=1"},
		Env:          map[string]string{benchHelperEnv: "1", benchHelperModeEnv: "pipe"},
		StartTimeout: 5 * time.Second,
		OpTimeout:    benchOpTimeout,
		StopGrace:    500 * time.Millisecond,
		MaxLineBytes: pipeDefaultMaxLineBytes,
	}, workers, []string{target})
	if err != nil {
		b.Fatal(err)
	}
	b.Cleanup(func() { _ = pool.Close() })
	b.ResetTimer()
	runBenchWorkers(b, workers, func(slot int, i int64) {
		op, key, value := benchKVOp(i)
		ctx, cancel := context.WithTimeout(context.Background(), benchOpTimeout)
		status, _, _, detail := pool.kv(ctx, slot, op, key, value, "", target)
		cancel()
		if status != history.StatusOK {
			b.Errorf("pipe_kv %s %s: status=%s detail=%s", op, key, status, detail)
		}
	})
	b.StopTimer()
	b.ReportMetric(float64(b.N)/b.Elapsed().Seconds(), "ops/s")
}

func runBenchWorkers(b *testing.B, workers int, fn func(slot int, i int64)) {
	b.Helper()
	if workers <= 0 {
		workers = 1
	}
	var next atomic.Int64
	var wg sync.WaitGroup
	wg.Add(workers)
	for slot := 0; slot < workers; slot++ {
		go func(slot int) {
			defer wg.Done()
			for {
				i := next.Add(1) - 1
				if i >= int64(b.N) {
					return
				}
				fn(slot, i)
			}
		}(slot)
	}
	wg.Wait()
}

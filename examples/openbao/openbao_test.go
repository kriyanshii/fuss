package openbao_test

import (
	"bufio"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"syscall"
	"testing"
	"time"
)

func TestKVOpClassify(t *testing.T) {
	const key = "k"
	const value = "v"
	tests := []struct {
		name, op, old string
		code          int
		body          string
		exit          int
		stderr        string
	}{
		{"sealed-503", "put", "", 503, `{"errors":["OpenBao is sealed"]}`, 1, ""},
		{"vault-sealed-503", "put", "", 503, `{"errors":["Vault is sealed"]}`, 1, ""},
		{"not-leader-500", "put", "", 500, `{"errors":["not leader"]}`, 1, ""},
		{"cas-400", "cas", "old", 400, `{"errors":["check-and-set parameter did not match the current version"]}`, 1, ""},
		{"put-400-timeout-word", "put", "", 400, `{"errors":["timeout"]}`, 1, ""},
		{"ambiguous-500", "put", "", 500, `{"errors":["internal error"]}`, 120, "ambiguous_http status=500"},
		{"ambiguous-503", "put", "", 503, `{"errors":["temporarily unavailable"]}`, 120, "ambiguous_http status=503"},
		{"leadership-lost-500", "put", "", 500, `{"errors":["leadership lost"]}`, 120, "ambiguous_raft_err leadership_lost"},
		{"token-check-500", "put", "", 500, `{"errors":["error performing token check"]}`, 120, "ambiguous_raft_err token_check"},
		{"forwarding-500", "put", "", 500, `{"errors":["error forwarding request"]}`, 120, "ambiguous_raft_err forwarding"},
		{"get-500", "get", "", 500, `{"errors":["internal error"]}`, 1, ""},
		{"get-sealed-503", "get", "", 503, `{"errors":["OpenBao is sealed"]}`, 1, ""},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if tc.op == "cas" && r.Method == http.MethodGet {
					w.Header().Set("Content-Type", "application/json")
					fmt.Fprint(w, `{"data":{"data":{"v":"old"},"metadata":{"version":3}}}`)
					return
				}
				w.WriteHeader(tc.code)
				fmt.Fprint(w, tc.body)
			}))
			defer server.Close()
			stdout, stderr, code := runKVOp(t, tc.op, strings.TrimPrefix(server.URL, "http://"), key, value, tc.old)
			if code != tc.exit {
				t.Fatalf("exit %d stdout=%q stderr=%q; want %d", code, stdout, stderr, tc.exit)
			}
			if tc.stderr == "" && stderr != "" {
				t.Fatalf("stderr %q; want empty", stderr)
			}
			if tc.stderr != "" && !strings.Contains(stderr, tc.stderr) {
				t.Fatalf("stderr %q; want substring %q", stderr, tc.stderr)
			}
			if tc.stderr != "" && strings.Count(strings.TrimSuffix(stderr, "\n"), "\n") > 0 {
				t.Fatalf("stderr %q; want one line", stderr)
			}
		})
	}
}

func TestKVOpCurlTransport(t *testing.T) {
	readReq := func(c net.Conn) {
		_ = c.SetReadDeadline(time.Now().Add(2 * time.Second))
		req, err := http.ReadRequest(bufio.NewReader(c))
		if err == nil && req.Body != nil {
			_, _ = io.ReadAll(req.Body)
			_ = req.Body.Close()
		}
	}
	t.Run("curl-52", func(t *testing.T) {
		addr := serveOnce(t, func(c net.Conn) {
			readReq(c)
			_ = c.Close()
		})
		_, stderr, code := runKVOp(t, "put", addr, "k", "v", "")
		if code != 120 || !strings.Contains(stderr, "ambiguous_transport curl_rc=52") {
			t.Fatalf("exit %d stderr %q; want 120 ambiguous_transport curl_rc=52", code, stderr)
		}
	})
	t.Run("curl-56", func(t *testing.T) {
		addr := serveOnce(t, func(c net.Conn) {
			readReq(c)
			_, _ = c.Write([]byte("HTTP/1.1 200 OK\r\nContent-Length: 64\r\n\r\n"))
			if tcp, ok := c.(*net.TCPConn); ok {
				_ = tcp.SetLinger(0)
			}
			_ = c.Close()
		})
		_, stderr, code := runKVOp(t, "put", addr, "k", "v", "")
		if code != 120 || !strings.Contains(stderr, "ambiguous_transport curl_rc=56") {
			t.Fatalf("exit %d stderr %q; want 120 ambiguous_transport curl_rc=56", code, stderr)
		}
	})
	t.Run("get-curl-52", func(t *testing.T) {
		addr := serveOnce(t, func(c net.Conn) { c.Close() })
		_, stderr, code := runKVOp(t, "get", addr, "k", "", "")
		if code != 1 {
			t.Fatalf("exit %d stderr %q; want 1", code, stderr)
		}
	})
}

func TestStartNodeSealOutsideCrashFS(t *testing.T) {
	dir := t.TempDir()
	data := filepath.Join(dir, "node0")
	seal := filepath.Join(dir, "seal", "static.key")
	stub := filepath.Join(dir, "bao")
	if err := os.WriteFile(stub, []byte("#!/bin/sh\nexit 0\n"), 0o755); err != nil {
		t.Fatal(err)
	}
	cmd := exec.Command("./start-node.sh", "0", data, stub, "8201", "8200", "proxy", "client", "c0", "c1", "c2", "forward")
	cmd.Env = append(os.Environ(),
		"OPENBAO_SEAL_KEY_FILE="+seal,
		"OPENBAO_RAFT_TUNED=1",
	)
	out, err := cmd.CombinedOutput()
	if err != nil {
		t.Fatalf("start-node: %v\n%s", err, out)
	}
	key, err := os.ReadFile(seal)
	if err != nil {
		t.Fatal(err)
	}
	if len(key) != 32 {
		t.Fatalf("seal key length %d; want 32", len(key))
	}
	if strings.HasPrefix(seal, data+string(os.PathSeparator)) || seal == data {
		t.Fatal("seal key is inside the data directory")
	}
	hcl, err := os.ReadFile(filepath.Join(dir, "seal", "bao-node0.hcl"))
	if err != nil {
		t.Fatal(err)
	}
	text := string(hcl)
	for _, want := range []string{
		`current_key = "file://` + seal + `"`,
		"performance_multiplier = 1",
		"snapshot_threshold = 64",
		`snapshot_interval = "2s"`,
		"trailing_logs = 32",
		"path = \"" + data + "/raft\"",
	} {
		if !strings.Contains(text, want) {
			t.Fatalf("hcl missing %q\n%s", want, text)
		}
	}
	if _, err := os.Stat(filepath.Join(data, "bao.hcl")); !os.IsNotExist(err) {
		t.Fatalf("config landed in the data directory: %v", err)
	}
}

func TestLeaderPollerExitsWithParent(t *testing.T) {
	dir := t.TempDir()
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/v1/sys/health" {
			http.NotFound(w, r)
			return
		}
		fmt.Fprint(w, `{"initialized":true,"sealed":false,"standby":false}`)
	}))
	defer server.Close()
	port := strings.TrimPrefix(server.URL, "http://127.0.0.1:")
	stub := filepath.Join(dir, "bao")
	if err := os.WriteFile(stub, []byte("#!/bin/sh\nexec sleep 30\n"), 0o755); err != nil {
		t.Fatal(err)
	}
	data := filepath.Join(dir, "node0")
	cmd := exec.Command("./start-node.sh", "0", data, stub, "1", port, "proxy", "client", "c0", "c1", "c2", "forward", dir)
	cmd.SysProcAttr = &syscall.SysProcAttr{Setpgid: true}
	if err := cmd.Start(); err != nil {
		t.Fatal(err)
	}
	defer syscall.Kill(-cmd.Process.Pid, syscall.SIGKILL)
	defer func() {
		if cmd.ProcessState == nil {
			_ = cmd.Process.Kill()
			_ = cmd.Wait()
		}
	}()
	deadline := time.Now().Add(4 * time.Second)
	for {
		b, _ := os.ReadFile(filepath.Join(dir, "leader_node"))
		if string(b) == "node_0\n" {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("leader file never populated")
		}
		time.Sleep(20 * time.Millisecond)
	}
	if err := cmd.Process.Signal(syscall.SIGTERM); err != nil {
		t.Fatal(err)
	}
	_ = cmd.Wait()
	deadline = time.Now().Add(3 * time.Second)
	for pollAlive(t, dir) {
		if time.Now().After(deadline) {
			t.Fatal("poller survived SIGTERM of its parent")
		}
		time.Sleep(20 * time.Millisecond)
	}
}

func pollAlive(t *testing.T, dir string) bool {
	t.Helper()
	out, err := exec.Command("ps", "-axww", "-o", "command=").Output()
	if err != nil {
		t.Fatal(err)
	}
	return strings.Contains(string(out), "--poll "+dir+" ")
}

func runKVOp(t *testing.T, op, target, key, value, old string) (string, string, int) {
	t.Helper()
	cmd := exec.Command("./kv-op.sh", op, target, key, value, old)
	var stdout, stderr strings.Builder
	cmd.Stdout = &stdout
	cmd.Stderr = &stderr
	err := cmd.Run()
	code := 0
	if err != nil {
		if cmd.ProcessState == nil {
			t.Fatal(err)
		}
		code = cmd.ProcessState.ExitCode()
	}
	return stdout.String(), stderr.String(), code
}

func serveOnce(t *testing.T, handle func(net.Conn)) string {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = ln.Close() })
	go func() {
		c, err := ln.Accept()
		if err != nil {
			return
		}
		handle(c)
	}()
	return ln.Addr().String()
}

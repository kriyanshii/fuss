package rqlite_test

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"reflect"
	"strings"
	"syscall"
	"testing"
	"time"
)

func TestKVOp(t *testing.T) {
	const key = "k'\"?"
	const value = "v'\"?"
	upsert := []string{"INSERT INTO kv(k,v) VALUES(?,?) ON CONFLICT(k) DO UPDATE SET v=excluded.v", key, value}
	get := []string{"SELECT v FROM kv WHERE k = ?", key}
	create := []string{"INSERT OR IGNORE INTO kv(k,v) VALUES(?,?)", key, value}
	update := []string{"UPDATE kv SET v=? WHERE k=? AND v=?", value, key, "old"}
	tests := []struct {
		name, op, old string
		sql           []string
		code          int
		body, output  string
		exit          int // -1 means the request remains pending until cancelled
	}{
		{"put", "put", "", upsert, 200, `{"results":[{"rows_affected":1}]}`, "", 0},
		{"found", "get", "", get, 200, `{"results":[{"values":[["value"]]}]}`, "value", 0},
		{"absent", "get", "", get, 200, `{"results":[{"columns":["v"]}]}`, "", 0},
		{"cas-insert", "cas", "", create, 200, `{"results":[{"rows_affected":1}]}`, "", 0},
		{"cas-update", "cas", "old", update, 200, `{"results":[{"rows_affected":1}]}`, "", 0},
		{"cas-miss", "cas", "old", update, 200, `{"results":[{"rows_affected":0}]}`, "", 1},
		{"cas-zero-omitted", "cas", "", create, 200, `{"results":[{}]}`, "", 1},
		{"read-500", "get", "", get, 500, "failed", "", 1},
		{"malformed-read", "get", "", get, 200, `{"results":[{"values":"x"}]}`, "", 1},
		{"read-error", "get", "", get, 200, `{"results":[{"error":"query failed"}]}`, "", 1},
		{"read-error-v2", "get", "", get, 200, `{"results":[{"error_v2":{"message":"no leader"}}]}`, "", 1},
		{"server-error", "put", "", upsert, 500, "failed", "", -1},
		{"forward-error", "cas", "old", update, 200, `{"results":[{"error":"forward timeout"}]}`, "", -1},
		{"write-error-v2", "put", "", upsert, 200, `{"results":[{"error_v2":{"message":"timeout"}}]}`, "", -1},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			seen := make(chan struct{}, 1)
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				endpoint := "/db/execute"
				if tc.op == "get" {
					endpoint = "/db/query?level=linearizable"
				}
				var payload [][]string
				if r.Method != "POST" || r.URL.RequestURI() != endpoint || json.NewDecoder(r.Body).Decode(&payload) != nil || !reflect.DeepEqual(payload, [][]string{tc.sql}) {
					t.Errorf("unexpected request %s %s: %#v", r.Method, r.URL, payload)
				}
				w.WriteHeader(tc.code)
				fmt.Fprint(w, tc.body)
				seen <- struct{}{}
			}))
			defer server.Close()
			t.Setenv("RQLITE_READ_LEVEL", "")
			ctx, cancel := context.WithTimeout(context.Background(), 4*time.Second)
			defer cancel()
			cmd := exec.CommandContext(ctx, "./kv-op.sh", tc.op, strings.TrimPrefix(server.URL, "http://"), key, value, tc.old)
			var out strings.Builder
			cmd.Stdout = &out
			if err := cmd.Start(); err != nil {
				t.Fatal(err)
			}
			done := make(chan error, 1)
			go func() { done <- cmd.Wait() }()
			select {
			case <-seen:
			case <-ctx.Done():
				t.Fatal("request never reached server")
			}
			if tc.exit == -1 {
				select {
				case err := <-done:
					t.Fatalf("ambiguous write returned: %v", err)
				case <-time.After(250 * time.Millisecond):
				}
				cancel()
				if err := <-done; err == nil {
					t.Fatal("expected cancellation")
				}
			} else {
				err := <-done
				if got := cmd.ProcessState.ExitCode(); got != tc.exit {
					t.Fatalf("exit %d: %v", got, err)
				}
			}
			if out.String() != tc.output {
				t.Fatalf("stdout %q", out.String())
			}
		})
	}
}

// Wait for curl's own deadline, then check that an ambiguous CAS is still
// pending. Cancelling the process group matches applyExecOp.
func TestCASTransportTimeout(t *testing.T) {
	disconnected := make(chan struct{})
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = io.Copy(io.Discard, r.Body)
		<-r.Context().Done()
		close(disconnected)
	}))
	defer server.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 6*time.Second)
	defer cancel()
	cmd := exec.CommandContext(ctx, "./kv-op.sh", "cas", strings.TrimPrefix(server.URL, "http://"), "k", "new", "old")
	cmd.SysProcAttr = &syscall.SysProcAttr{Setpgid: true}
	cmd.Cancel = func() error { return syscall.Kill(-cmd.Process.Pid, syscall.SIGKILL) }
	if err := cmd.Start(); err != nil {
		t.Fatal(err)
	}
	done := make(chan error, 1)
	go func() { done <- cmd.Wait() }()
	select {
	case <-disconnected:
	case <-ctx.Done():
		t.Fatal("HTTP timeout never reached server")
	}
	select {
	case err := <-done:
		t.Fatalf("ambiguous timeout returned: %v", err)
	case <-time.After(250 * time.Millisecond):
	}
	cancel()
	if err := <-done; err == nil {
		t.Fatal("expected cancellation")
	}
}

func TestLeaderPollerExitsWithParent(t *testing.T) {
	dir := t.TempDir()
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		fmt.Fprint(w, `{"store":{"raft":{"state":"Leader"}}}`)
	}))
	defer server.Close()
	port := strings.TrimPrefix(server.URL, "http://127.0.0.1:")
	stub := filepath.Join(dir, "server")
	if err := os.WriteFile(stub, []byte("#!/bin/sh\nexec sleep 30\n"), 0755); err != nil {
		t.Fatal(err)
	}
	pollAlive := func() bool {
		out, err := exec.Command("ps", "-axww", "-o", "command=").Output()
		if err != nil {
			t.Fatal(err)
		}
		return strings.Contains(string(out), "--poll "+dir+" ")
	}
	cmd := exec.Command("./start-node.sh", "1", filepath.Join(dir, "data"), stub, "0", port, "a", "b", "c", dir)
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
		if string(b) == "node_1\n" {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("leader file never populated")
		}
		time.Sleep(20 * time.Millisecond)
	}
	if !pollAlive() {
		t.Fatal("missing live poller")
	}
	if err := cmd.Process.Signal(syscall.SIGTERM); err != nil {
		t.Fatal(err)
	}
	_ = cmd.Wait()
	deadline = time.Now().Add(3 * time.Second)
	for pollAlive() {
		if time.Now().After(deadline) {
			t.Fatal("poller survived SIGTERM of its parent")
		}
		time.Sleep(20 * time.Millisecond)
	}
}

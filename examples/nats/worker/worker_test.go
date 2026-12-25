package main

import (
	"bytes"
	"encoding/json"
	"io"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

func TestNATSHandshakeAndPing(t *testing.T) {
	srv, err := startMockNATS("fuss_kv")
	if err != nil {
		t.Fatal(err)
	}
	defer srv.Close()
	conn, err := dialNATS(srv.Addr(), time.Second)
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	msg, err := conn.request("$JS.API.INFO", nil, nil, time.Second)
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Contains(msg.Data, []byte("account_info_response")) {
		t.Fatalf("info %s", msg.Data)
	}

	w, err := NewWorker(Config{Endpoints: []string{srv.Addr()}, Bucket: "fuss_kv"})
	if err != nil {
		t.Fatal(err)
	}
	if err := w.Ping(); err != nil {
		t.Fatal(err)
	}
}

func TestPipeKVPutGetLeaderAndDirect(t *testing.T) {
	srv, err := startMockNATS("fuss_kv")
	if err != nil {
		t.Fatal(err)
	}
	defer srv.Close()
	ack := filepath.Join(t.TempDir(), "acked_kv.txt")

	for _, mode := range []string{"leader", "direct"} {
		t.Run(mode, func(t *testing.T) {
			w, err := NewWorker(Config{Endpoints: []string{srv.Addr()}, Bucket: "fuss_kv", ReadMode: mode, AckLog: ack})
			if err != nil {
				t.Fatal(err)
			}
			in := strings.Join([]string{
				`{"id":0,"op":"init","worker_id":0,"addrs":["` + srv.Addr() + `"]}`,
				`{"id":1,"op":"put","target":"` + srv.Addr() + `","key":"k0","value":"v1-0","timeout_ms":1000}`,
				`{"id":2,"op":"get","target":"` + srv.Addr() + `","key":"k0","timeout_ms":1000}`,
				`{"id":3,"op":"get","target":"` + srv.Addr() + `","key":"missing","timeout_ms":1000}`,
				`{"id":-1,"op":"shutdown"}`,
			}, "\n") + "\n"
			var out bytes.Buffer
			if err := w.Run(t.Context(), strings.NewReader(in), &out); err != nil {
				t.Fatal(err)
			}
			lines := strings.Split(strings.TrimSpace(out.String()), "\n")
			if len(lines) != 5 {
				t.Fatalf("lines %d: %q", len(lines), out.String())
			}
			var put, get, miss kvResponse
			if err := json.Unmarshal([]byte(lines[1]), &put); err != nil || put.Status != "ok" {
				t.Fatalf("put %+v err %v", put, err)
			}
			if err := json.Unmarshal([]byte(lines[2]), &get); err != nil || get.Status != "ok" || get.Found == nil || !*get.Found || get.Value != "v1-0" {
				t.Fatalf("get %+v err %v", get, err)
			}
			if err := json.Unmarshal([]byte(lines[3]), &miss); err != nil || miss.Status != "ok" || miss.Found == nil || *miss.Found {
				t.Fatalf("miss %+v err %v", miss, err)
			}
		})
	}
	body, err := os.ReadFile(ack)
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(string(body), "k0 v1-0") {
		t.Fatalf("ack log %q", body)
	}
}

func TestCASMismatchIsFail(t *testing.T) {
	srv, err := startMockNATS("fuss_kv")
	if err != nil {
		t.Fatal(err)
	}
	defer srv.Close()
	srv.put("k0", "v1")
	w, err := NewWorker(Config{Endpoints: []string{srv.Addr()}, Bucket: "fuss_kv", ReadMode: "leader"})
	if err != nil {
		t.Fatal(err)
	}
	resp := w.doCAS(t.Context(), kvRequest{ID: 1, Target: srv.Addr(), Key: "k0", Old: "other", New: "v2", TimeoutMS: 1000})
	if resp.Status != "fail" {
		t.Fatalf("status %s error %s", resp.Status, resp.Error)
	}

	// Force a sequence race: value matches, but publish uses a stale expected seq
	// by mutating the store after the worker's leader read is not possible here,
	// so publish with the wrong expected header through the wire helper.
	if err := w.ensureConn(srv.Addr(), time.Second); err != nil {
		t.Fatal(err)
	}
	ack, err := w.publishKV("k0", []byte("v2"), map[string]string{"Nats-Expected-Last-Subject-Sequence": "0"}, time.Second)
	w.Close()
	if err != nil {
		t.Fatal(err)
	}
	if ack.Error == nil || ack.Error.ErrCode != 10071 {
		t.Fatalf("want 10071, got %+v", ack)
	}
	resp = w.doCAS(t.Context(), kvRequest{ID: 2, Target: srv.Addr(), Key: "k0", Old: "v1", New: "v2", TimeoutMS: 1000})
	if resp.Status != "ok" {
		t.Fatalf("matching cas %+v", resp)
	}
}

func TestTimeoutAndEOFReturnInfoAndFailover(t *testing.T) {
	dead, err := startMockNATS("fuss_kv")
	if err != nil {
		t.Fatal(err)
	}
	live, err := startMockNATS("fuss_kv")
	if err != nil {
		t.Fatal(err)
	}
	defer live.Close()
	dead.setDropNext(true)

	w, err := NewWorker(Config{Endpoints: []string{dead.Addr(), live.Addr()}, Bucket: "fuss_kv", DialTimeout: 300 * time.Millisecond})
	if err != nil {
		t.Fatal(err)
	}
	resp := w.doPut(t.Context(), kvRequest{ID: 1, Target: dead.Addr(), Key: "k0", Value: "v1", TimeoutMS: 400})
	if resp.Status != "info" {
		t.Fatalf("drop status %s error %s", resp.Status, resp.Error)
	}
	dead.Close()

	resp = w.doPut(t.Context(), kvRequest{ID: 2, Target: dead.Addr(), Key: "k1", Value: "v2", TimeoutMS: 1000})
	if resp.Status != "ok" {
		t.Fatalf("failover put %+v", resp)
	}

	slow, err := startMockNATS("fuss_kv")
	if err != nil {
		t.Fatal(err)
	}
	defer slow.Close()
	slow.setDelay(400 * time.Millisecond)
	w2, err := NewWorker(Config{Endpoints: []string{slow.Addr()}, Bucket: "fuss_kv"})
	if err != nil {
		t.Fatal(err)
	}
	resp = w2.doPut(t.Context(), kvRequest{ID: 3, Target: slow.Addr(), Key: "k0", Value: "v1", TimeoutMS: 150})
	if resp.Status != "info" {
		t.Fatalf("timeout status %s error %s", resp.Status, resp.Error)
	}
}

func TestVerifyConvergencePassEmptyAndDivergent(t *testing.T) {
	a, err := startMockNATS("fuss_kv")
	if err != nil {
		t.Fatal(err)
	}
	b, err := startMockNATS("fuss_kv")
	if err != nil {
		t.Fatal(err)
	}
	c, err := startMockNATS("fuss_kv")
	if err != nil {
		t.Fatal(err)
	}
	defer a.Close()
	defer b.Close()
	defer c.Close()
	a.put("k0", "v1")
	b.put("k0", "v1")
	c.put("k0", "v1")
	m0 := startMockMonitor("node0", false)
	m1 := startMockMonitor("node0", false)
	m2 := startMockMonitor("node0", false)
	defer m0.Close()
	defer m1.Close()
	defer m2.Close()

	ack := filepath.Join(t.TempDir(), "acked_kv.txt")
	if err := os.WriteFile(ack, []byte("k0 v1\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	cfg := Config{
		Endpoints: []string{a.Addr(), b.Addr(), c.Addr()},
		Monitors:  []string{m0.Addr(), m1.Addr(), m2.Addr()},
		Bucket:    "fuss_kv",
		ReadMode:  "leader",
	}
	digest, err := VerifyConvergence(cfg, ack, false)
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(digest, "acks=1") || !strings.Contains(digest, "leader=node0") {
		t.Fatalf("digest %q", digest)
	}

	empty := filepath.Join(t.TempDir(), "empty.txt")
	if err := os.WriteFile(empty, nil, 0o644); err != nil {
		t.Fatal(err)
	}
	if _, err := VerifyConvergence(cfg, empty, false); err == nil {
		t.Fatal("expected empty ack log to fail")
	}

	c.put("k0", "other")
	if _, err := VerifyConvergence(cfg, ack, false); err == nil {
		t.Fatal("expected divergent value to fail")
	}
}

func TestVerifyConvergenceAcceptsFollowerJSZView(t *testing.T) {
	a, err := startMockNATS("fuss_kv")
	if err != nil {
		t.Fatal(err)
	}
	b, err := startMockNATS("fuss_kv")
	if err != nil {
		t.Fatal(err)
	}
	c, err := startMockNATS("fuss_kv")
	if err != nil {
		t.Fatal(err)
	}
	defer a.Close()
	defer b.Close()
	defer c.Close()
	a.put("k0", "v1")
	b.put("k0", "v1")
	c.put("k0", "v1")
	m0 := startMockMonitorView("node0", true)
	m1 := startMockMonitorView("node0", false)
	m2 := startMockMonitorView("node0", false)
	defer m0.Close()
	defer m1.Close()
	defer m2.Close()
	ack := filepath.Join(t.TempDir(), "acked_kv.txt")
	if err := os.WriteFile(ack, []byte("k0 v1\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	cfg := Config{
		Endpoints: []string{a.Addr(), b.Addr(), c.Addr()},
		Monitors:  []string{m0.Addr(), m1.Addr(), m2.Addr()},
		Bucket:    "fuss_kv",
		ReadMode:  "leader",
	}
	if _, err := VerifyConvergence(cfg, ack, false); err != nil {
		t.Fatal(err)
	}
}

func TestMetaClusterHealthy2121FollowerOmitsReplicas(t *testing.T) {
	if err := metaClusterHealthy(&jszCluster{Leader: "node2", ClusterSize: 3}, 3); err != nil {
		t.Fatal(err)
	}
	if err := metaClusterHealthy(&jszCluster{Leader: "node0", ClusterSize: 3, Replicas: []jszReplica{{Name: "node1", Current: true}, {Name: "node2", Current: true}}}, 3); err != nil {
		t.Fatal(err)
	}
	if err := metaClusterHealthy(&jszCluster{ClusterSize: 3}, 3); err == nil {
		t.Fatal("expected missing meta leader to fail")
	}
	if err := metaClusterHealthy(&jszCluster{Leader: "node0", ClusterSize: 2}, 3); err == nil {
		t.Fatal("expected wrong cluster_size to fail")
	}
	if err := metaClusterHealthy(&jszCluster{Leader: "node0", ClusterSize: 3, Replicas: []jszReplica{{Name: "node1", Current: false}}}, 3); err == nil {
		t.Fatal("expected present meta replica current=false to fail")
	}
	if err := metaClusterHealthy(nil, 3); err == nil {
		t.Fatal("expected missing meta_cluster to fail")
	}
}

func TestGetJetStreamUnavailableIsInfo(t *testing.T) {
	srv, err := startMockNATS("fuss_kv")
	if err != nil {
		t.Fatal(err)
	}
	defer srv.Close()
	srv.put("k0", "v1")
	srv.setUnavailable(true)
	w, err := NewWorker(Config{Endpoints: []string{srv.Addr()}, Bucket: "fuss_kv", ReadMode: "leader"})
	if err != nil {
		t.Fatal(err)
	}
	resp := w.doGet(t.Context(), kvRequest{ID: 1, Target: srv.Addr(), Key: "k0", TimeoutMS: 1000})
	if resp.Status != "info" {
		t.Fatalf("status %s error %s", resp.Status, resp.Error)
	}
}

func TestHTTPBridgeReadBack(t *testing.T) {
	srv, err := startMockNATS("fuss_kv")
	if err != nil {
		t.Fatal(err)
	}
	defer srv.Close()
	srv.put("k0", "bridge-v")
	lnAddr := "127.0.0.1:0"
	ln, err := net.Listen("tcp", lnAddr)
	if err != nil {
		t.Fatal(err)
	}
	addr := ln.Addr().String()
	_ = ln.Close()
	done := make(chan error, 1)
	go func() {
		done <- ServeHTTPBridge(addr, Config{Endpoints: []string{srv.Addr()}, Bucket: "fuss_kv", ReadMode: "leader"})
	}()
	var resp *http.Response
	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		resp, err = http.Get("http://" + addr + "/kv/k0")
		if err == nil {
			break
		}
		time.Sleep(20 * time.Millisecond)
	}
	if err != nil {
		t.Fatal(err)
	}
	body, _ := io.ReadAll(resp.Body)
	_ = resp.Body.Close()
	if resp.StatusCode != 200 || string(body) != "bridge-v" {
		t.Fatalf("status %d body %q", resp.StatusCode, body)
	}
	miss, err := http.Get("http://" + addr + "/kv/missing")
	if err != nil {
		t.Fatal(err)
	}
	_ = miss.Body.Close()
	if miss.StatusCode != 404 {
		t.Fatalf("missing status %d", miss.StatusCode)
	}
}

func TestHTTPBridgeRetriesUnavailable(t *testing.T) {
	srv, err := startMockNATS("fuss_kv")
	if err != nil {
		t.Fatal(err)
	}
	defer srv.Close()
	srv.put("k0", "bridge-v")
	srv.setUnavailable(true)
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	addr := ln.Addr().String()
	_ = ln.Close()
	go func() {
		_ = ServeHTTPBridge(addr, Config{Endpoints: []string{srv.Addr()}, Bucket: "fuss_kv", ReadMode: "leader"})
	}()
	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		conn, derr := net.DialTimeout("tcp", addr, 50*time.Millisecond)
		if derr == nil {
			_ = conn.Close()
			break
		}
		time.Sleep(20 * time.Millisecond)
	}
	go func() {
		time.Sleep(200 * time.Millisecond)
		srv.setUnavailable(false)
	}()
	resp, err := http.Get("http://" + addr + "/kv/k0")
	if err != nil {
		t.Fatal(err)
	}
	body, _ := io.ReadAll(resp.Body)
	_ = resp.Body.Close()
	if resp.StatusCode != 200 || string(body) != "bridge-v" {
		t.Fatalf("status %d body %q", resp.StatusCode, body)
	}
}

func TestHPUBAndHMSGFraming(t *testing.T) {
	srv, err := startMockNATS("fuss_kv")
	if err != nil {
		t.Fatal(err)
	}
	defer srv.Close()
	srv.put("k0", "direct-v")
	conn, err := dialNATS(srv.Addr(), time.Second)
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	msg, err := conn.request("$JS.API.DIRECT.GET.KV_fuss_kv.$KV.fuss_kv.k0", nil, nil, time.Second)
	if err != nil {
		t.Fatal(err)
	}
	if string(msg.Data) != "direct-v" {
		t.Fatalf("direct payload %q", msg.Data)
	}
	msg, err = conn.request("$KV.fuss_kv.k1", []byte("cas-v"), map[string]string{"Nats-Expected-Last-Subject-Sequence": "0"}, time.Second)
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Contains(msg.Data, []byte(`"seq":`)) {
		t.Fatalf("hpub ack %s", msg.Data)
	}
}

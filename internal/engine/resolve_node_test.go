package engine

import (
	"encoding/json"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/kriyanshii/fuss/history"
	"github.com/kriyanshii/fuss/proxy"
)

func TestResolveTargetNodeID(t *testing.T) {
	nodes := []TopologyNode{
		{
			ID:              "node_0",
			ClientAddr:      "127.0.0.1:54401",
			PeerAddr:        "127.0.0.1:54402",
			ClientProxyAddr: "127.0.0.1:54407",
			PeerProxyAddr:   "127.0.0.1:54408",
		},
		{
			ID:              "node_1",
			ClientAddr:      "127.0.0.1:54403",
			ClientProxyAddr: "127.0.0.1:54409",
		},
	}
	index := BuildAddrNodeIndex(nodes)
	cases := []struct {
		target string
		want   string
	}{
		{target: "127.0.0.1:54407", want: "node_0"},
		{target: "http://127.0.0.1:54407/db/query", want: "node_0"},
		{target: "https://127.0.0.1:54409/db/query?x=1", want: "node_1"},
		{target: "HTTP://LocalHost:54407/db", want: "node_0"},
		{target: "localhost:54407", want: "node_0"},
		{target: " 127.0.0.1:54401 ", want: "node_0"},
		{target: "127.0.0.1:54402", want: ""},
		{target: "127.0.0.1:54408", want: ""},
		{target: "[::1]:54407", want: ""},
		{target: "http://127.0.0.1/db", want: ""},
		{target: "", want: ""},
		{target: "   ", want: ""},
		{target: "127.0.0.1:1", want: ""},
		{target: "127.0.0.1:54407,127.0.0.1:54409", want: ""},
		{target: "node_0", want: ""},
	}
	for _, tc := range cases {
		if got := ResolveTargetNodeID(tc.target, index); got != tc.want {
			t.Errorf("%q -> %q, want %q", tc.target, got, tc.want)
		}
	}
	v6 := []TopologyNode{{ID: "node_0", ClientProxyAddr: " [::1]:54407 "}}
	v6Index := BuildAddrNodeIndex(v6)
	for _, target := range []string{"[::1]:54407", "  [::1]:54407  ", "http://[::1]:54407/db/query"} {
		if got := ResolveTargetNodeID(target, v6Index); got != "node_0" {
			t.Errorf("ipv6 %q -> %q", target, got)
		}
	}
	mixed := []TopologyNode{{ID: "node_0", ClientAddr: "LocalHost:54411"}}
	mixedIndex := BuildAddrNodeIndex(mixed)
	for _, target := range []string{"127.0.0.1:54411", "localhost:54411", "LOCALHOST:54411"} {
		if got := ResolveTargetNodeID(target, mixedIndex); got != "node_0" {
			t.Errorf("localhost %q -> %q", target, got)
		}
	}
}

func TestResolveSkipsEmptyIDAndIgnoresPeers(t *testing.T) {
	nodes := []TopologyNode{
		{ID: "", ClientAddr: "127.0.0.1:54401", ClientProxyAddr: "127.0.0.1:54407"},
		{ID: "   ", ClientAddr: "127.0.0.1:54403"},
		{
			ID:            "node_0",
			ClientAddr:    "127.0.0.1:54401",
			PeerAddr:      "127.0.0.1:54402",
			PeerProxyAddr: "127.0.0.1:54408",
		},
	}
	index := BuildAddrNodeIndex(nodes)
	if got := ResolveTargetNodeID("127.0.0.1:54401", index); got != "node_0" {
		t.Fatalf("direct client -> %q", got)
	}
	if got := ResolveTargetNodeID("127.0.0.1:54407", index); got != "" {
		t.Fatalf("empty-id proxy -> %q", got)
	}
	if got := ResolveTargetNodeID("127.0.0.1:54408", index); got != "" {
		t.Fatalf("peer proxy -> %q", got)
	}
	plain := []TopologyNode{{ID: "node_2", ClientAddr: "127.0.0.1:9"}}
	if got := ResolveTargetNodeID("127.0.0.1:9", BuildAddrNodeIndex(plain)); got != "node_2" {
		t.Fatalf("no-proxy fallback -> %q", got)
	}
}

func TestResolveProxyPrecedesDirectListen(t *testing.T) {
	nodes := []TopologyNode{
		{ID: "node_0", ClientProxyAddr: "127.0.0.1:54407"},
		{ID: "node_1", ClientAddr: "127.0.0.1:54407"},
	}
	if got := ResolveTargetNodeID("127.0.0.1:54407", BuildAddrNodeIndex(nodes)); got != "node_0" {
		t.Fatalf("proxy precedence -> %q", got)
	}
	clash := []TopologyNode{
		{ID: "node_0", ClientProxyAddr: "127.0.0.1:54407"},
		{ID: "node_1", ClientProxyAddr: "127.0.0.1:54407"},
	}
	if got := ResolveTargetNodeID("127.0.0.1:54407", BuildAddrNodeIndex(clash)); got != "node_1" {
		t.Fatalf("later proxy -> %q", got)
	}
}

func TestLegacyTopologyOmitsUnresolvedNodeID(t *testing.T) {
	var bundle replayBundle
	if err := json.Unmarshal([]byte(`{"format":1,"verdict":"FAIL","seed":1}`), &bundle); err != nil {
		t.Fatal(err)
	}
	if len(bundle.Evidence.Topology) != 0 {
		t.Fatalf("legacy bundle topology %+v", bundle.Evidence.Topology)
	}
	var nodes []TopologyNode
	if err := json.Unmarshal([]byte(`[{"i":0,"pid":1,"port":54401}]`), &nodes); err != nil {
		t.Fatal(err)
	}
	if nodes[0].ClientProxyAddr != "" || nodes[0].PeerProxyAddr != "" || nodes[0].ID != "" {
		t.Fatalf("legacy node %+v", nodes[0])
	}
	direct := []TopologyNode{{ID: "node_0", ClientAddr: "127.0.0.1:54401"}}
	facts := replayFacts{
		Verdict:    "FAIL",
		HasHistory: true,
		History: []history.OpRecord{
			{Op: history.OpGet, Key: "k", Target: "127.0.0.1:54407", CallNS: 1, ReturnNS: 2, Status: history.StatusOK},
			{Op: history.OpGet, Key: "k", Target: "127.0.0.1:54401", CallNS: 3, ReturnNS: 4, Status: history.StatusOK},
			{Op: history.OpGet, Key: "k", Target: "127.0.0.1:54407,127.0.0.1:54409", CallNS: 5, ReturnNS: 6, Status: history.StatusOK},
		},
		Topology: direct,
	}
	doc := buildTriage("scenario.yaml", "demo", 1, facts)
	if doc.OpExcerpt[0].NodeID != "" || doc.OpExcerpt[1].NodeID != "node_0" || doc.OpExcerpt[2].NodeID != "" {
		t.Fatalf("node ids %+v %+v %+v", doc.OpExcerpt[0].NodeID, doc.OpExcerpt[1].NodeID, doc.OpExcerpt[2].NodeID)
	}
	body, err := json.Marshal(doc.OpExcerpt[0])
	if err != nil {
		t.Fatal(err)
	}
	if strings.Contains(string(body), "node_id") {
		t.Fatalf("omitted node_id was encoded: %s", body)
	}
	hit, err := json.Marshal(doc.OpExcerpt[1])
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(string(hit), `"node_id":"node_0"`) || !strings.Contains(string(hit), `"target":"127.0.0.1:54401"`) {
		t.Fatalf("excerpt %s", hit)
	}
}

func TestEvidenceRecordsProxyAddrs(t *testing.T) {
	rt := &topologyRuntime{
		Nodes: []*topologyNode{{
			Index: 0, PID: 4, Port: 54402, DataDir: "/tmp/n0", Ready: true,
		}},
		ClientProxies: []string{"127.0.0.1:54407"},
		NodeProxies:   []string{"127.0.0.1:54408"},
		clientListen:  []string{"127.0.0.1:54401"},
		peerListen:    []string{"127.0.0.1:54402"},
	}
	ev := rt.evidence()
	if len(ev) != 1 {
		t.Fatalf("nodes %d", len(ev))
	}
	n := ev[0]
	if n.ID != "node_0" || n.ClientAddr != "127.0.0.1:54401" || n.PeerAddr != "127.0.0.1:54402" || n.ClientProxyAddr != "127.0.0.1:54407" || n.PeerProxyAddr != "127.0.0.1:54408" {
		t.Fatalf("%+v", n)
	}
	body, err := json.Marshal(n)
	if err != nil {
		t.Fatal(err)
	}
	for _, key := range []string{"client_addr", "peer_addr", "client_proxy_addr", "peer_proxy_addr", `"id":"node_0"`} {
		if !strings.Contains(string(body), key) {
			t.Fatalf("missing %s in %s", key, body)
		}
	}

	plain := &topologyRuntime{
		Nodes:      []*topologyNode{{Index: 0, Port: 9}},
		peerListen: []string{"127.0.0.1:9"},
	}
	got := plain.evidence()
	if got[0].ClientProxyAddr != "" || got[0].PeerProxyAddr != "" || got[0].ClientAddr != "127.0.0.1:9" {
		t.Fatalf("no-proxy %+v", got[0])
	}
	plainBody, err := json.Marshal(got[0])
	if err != nil {
		t.Fatal(err)
	}
	if strings.Contains(string(plainBody), "proxy_addr") {
		t.Fatalf("no-proxy encoded a proxy field: %s", plainBody)
	}
}

func TestProxySnapshotSurvivesTeardown(t *testing.T) {
	rt := &topologyRuntime{
		Nodes:         []*topologyNode{{Index: 0}},
		ClientProxies: []string{"127.0.0.1:54407"},
		clientListen:  []string{"127.0.0.1:54401"},
		peerListen:    []string{"127.0.0.1:54402"},
	}
	rt.captureProxyListeners()
	rt.ClientProxies = nil
	ev := rt.evidence()
	if len(ev) != 1 || ev[0].ClientProxyAddr != "127.0.0.1:54407" || ev[0].ClientAddr != "127.0.0.1:54401" {
		t.Fatalf("%+v", ev)
	}
}

func TestBundleTopologyJoinsTriageWithoutTouchingHistory(t *testing.T) {
	dir := t.TempDir()
	scenario := filepath.Join(dir, "scenario.yaml")
	if err := os.WriteFile(scenario, []byte("name: demo\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	bin := filepath.Join(dir, "bin")
	if err := os.WriteFile(bin, []byte("#!/bin/sh\n"), 0o755); err != nil {
		t.Fatal(err)
	}
	out := filepath.Join(dir, "bundle")
	facts := replayFacts{
		Verdict:    "NONLINEARIZABLE",
		HasHistory: true,
		History: []history.OpRecord{{
			Op:       history.OpGet,
			Key:      "k1",
			Value:    "v2-49",
			Target:   "http://127.0.0.1:54407/db/query",
			CallNS:   13406016541,
			ReturnNS: 13406016542,
			Status:   history.StatusOK,
		}},
		Topology: []TopologyNode{{
			ID:              "node_0",
			ClientAddr:      "127.0.0.1:54401",
			ClientProxyAddr: "127.0.0.1:54407",
		}},
		NodeLogs: []nodeLogTail{{ID: 0, Lines: []string{"ready"}}},
	}
	if err := writeReplayBundle(out, scenario, bin, "demo", 1, facts); err != nil {
		t.Fatal(err)
	}
	var saved replayBundle
	if err := json.Unmarshal(readTestFile(t, filepath.Join(out, "bundle.json")), &saved); err != nil {
		t.Fatal(err)
	}
	if len(saved.Evidence.Topology) != 1 || saved.Evidence.Topology[0].ID != "node_0" || saved.Evidence.Topology[0].ClientProxyAddr != "127.0.0.1:54407" {
		t.Fatalf("bundle topology %+v", saved.Evidence.Topology)
	}
	if strings.Contains(string(readTestFile(t, filepath.Join(out, "history.jsonl"))), "node_id") {
		t.Fatal("history.jsonl recorded node_id")
	}
	var doc triageDoc
	if err := json.Unmarshal(readTestFile(t, filepath.Join(out, "triage.json")), &doc); err != nil {
		t.Fatal(err)
	}
	if len(doc.OpExcerpt) != 1 || doc.OpExcerpt[0].NodeID != "node_0" || doc.OpExcerpt[0].Target != "http://127.0.0.1:54407/db/query" {
		t.Fatalf("excerpt %+v", doc.OpExcerpt)
	}
	if len(doc.LogTails) != 1 || doc.LogTails[0].Node != "node_0" {
		t.Fatalf("log tails %+v", doc.LogTails)
	}
}

func TestFirstIllegalAppendsNodeID(t *testing.T) {
	op := history.OpRecord{Process: 1, Op: history.OpGet, Key: "k1", Value: "v2", Target: "127.0.0.1:54407", CallNS: 3, ReturnNS: 4, Status: history.StatusOK}
	got := formatOpFields(op, "node_0")
	if !strings.Contains(got, "target=127.0.0.1:54407 (node_0)") {
		t.Fatalf("%s", got)
	}
	plain := formatOpFields(op, "")
	if strings.Contains(plain, "(") || !strings.Contains(plain, "target=127.0.0.1:54407 ") {
		t.Fatalf("%s", plain)
	}
}

func TestLegacyBundleReplayWithoutProxyAddrs(t *testing.T) {
	dir := t.TempDir()
	scenario := []byte(`name: legacy-replay
binary:
  default: "true"
  extra: ["/bin/true"]
check:
  command:
    command: ["/bin/echo", "nope"]
    as: out
  rules:
    - if: { out_contains: "MISSING" }
      verdict: PASS
    - else: FAIL
`)
	scenarioPath := filepath.Join(dir, "scenario.yaml")
	if err := os.WriteFile(scenarioPath, scenario, 0o644); err != nil {
		t.Fatal(err)
	}
	sum, err := fileSHA256(scenarioPath)
	if err != nil {
		t.Fatal(err)
	}
	body := `{
  "format": 1,
  "fuss_revision": "v0.8.0",
  "target": {"name": "legacy-replay", "binary": "true", "checksum": "sha256:legacy"},
  "seed": 1,
  "scenario": "scenario.yaml",
  "scenario_sha256": "` + sum + `",
  "inputs": {"seed": 1, "n": 1, "scenario": "scenario.yaml"},
  "ack": {"line": ""},
  "cut": {"target": "", "direction": "", "trigger_fired": false, "links_cut": 0, "links_total": 0},
  "read": {"text": "", "ok": false, "missing": false},
  "verdict": "FAIL",
  "evidence": {
    "topology": [{
      "i": 0,
      "id": "node_0",
      "pid": 1,
      "port": 54401,
      "data_dir": "/tmp/n0",
      "start_time": "",
      "ready": true,
      "stop": "",
      "exit_status": null,
      "client_addr": "127.0.0.1:54401",
      "peer_addr": "127.0.0.1:54402"
    }]
  }
}
`
	if err := os.WriteFile(filepath.Join(dir, "bundle.json"), []byte(body), 0o644); err != nil {
		t.Fatal(err)
	}
	loaded, err := openReplayBundle(dir)
	if err != nil {
		t.Fatal(err)
	}
	if len(loaded.Evidence.Topology) != 1 {
		t.Fatalf("topology %+v", loaded.Evidence.Topology)
	}
	n := loaded.Evidence.Topology[0]
	if n.ClientProxyAddr != "" || n.PeerProxyAddr != "" || n.ClientAddr != "127.0.0.1:54401" || n.ID != "node_0" {
		t.Fatalf("legacy node %+v", n)
	}
	index := BuildAddrNodeIndex(loaded.Evidence.Topology)
	if got := ResolveTargetNodeID("127.0.0.1:54401", index); got != "node_0" {
		t.Fatalf("legacy client_addr -> %q", got)
	}
	if got := ResolveTargetNodeID("127.0.0.1:59999", index); got != "" {
		t.Fatalf("unrecorded legacy proxy -> %q", got)
	}
	old := bundleRun
	t.Cleanup(func() { bundleRun = old })
	if code := replaySavedBundle(dir, "", false, 1, false, 0); code != exitPass {
		t.Fatalf("legacy replay exit %d", code)
	}
}

func TestProxiedWorkloadTriageSurvivesTeardown(t *testing.T) {
	client, err := proxy.New("127.0.0.1:0", "127.0.0.1:1")
	if err != nil {
		t.Fatal(err)
	}
	peer, err := proxy.New("127.0.0.1:0", "127.0.0.1:1")
	if err != nil {
		t.Fatal(err)
	}
	if err := client.Start(); err != nil {
		t.Fatal(err)
	}
	if err := peer.Start(); err != nil {
		t.Fatal(err)
	}
	clientAddr := client.Addr().String()
	peerAddr := peer.Addr().String()
	rt := &topologyRuntime{
		Nodes:        []*topologyNode{{Index: 0, PID: 1, Port: 9, DataDir: t.TempDir(), Ready: true}},
		clientListen: []string{"127.0.0.1:54401"},
		peerListen:   []string{"127.0.0.1:54402"},
		ClientLinks: []*topologyLink{{
			From: -1, To: 0, Kind: "client", Link: client, Listen: "stale-client",
		}},
		Links: []*topologyLink{{
			From: -1, To: 0, Link: peer, Listen: "stale-peer",
		}},
	}
	rt.captureProxyListeners()
	if !rt.proxyCaptured {
		t.Fatal("captureProxyListeners left proxyCaptured false")
	}
	if err := client.Close(); err != nil {
		t.Fatal(err)
	}
	if err := peer.Close(); err != nil {
		t.Fatal(err)
	}
	if client.Addr() != nil || peer.Addr() != nil {
		t.Fatal("closed proxy still reports Addr")
	}
	rt.ClientProxies = nil
	rt.NodeProxies = nil
	ev := rt.evidence()
	if len(ev) != 1 || ev[0].ID != "node_0" || ev[0].ClientProxyAddr != clientAddr || ev[0].PeerProxyAddr != peerAddr {
		t.Fatalf("snapshot lost after close: %+v want client %s peer %s", ev, clientAddr, peerAddr)
	}
	if clientAddr == "" || peerAddr == "" || strings.Contains(ev[0].ClientProxyAddr, "stale") || strings.Contains(ev[0].PeerProxyAddr, "stale") {
		t.Fatalf("snapshot used the placeholder listen: %+v", ev[0])
	}

	ops := []history.OpRecord{
		{Process: 1, Op: history.OpPut, Key: "k", Value: "a", Target: clientAddr, CallNS: 0, ReturnNS: 10, Status: history.StatusOK},
		{Process: 2, Op: history.OpGet, Key: "k", Value: "", Target: clientAddr, CallNS: 20, ReturnNS: 30, Status: history.StatusOK},
	}
	report := history.CheckPorcupine(ops, time.Second)
	if report.Kind != history.PorcupineIllegal {
		t.Fatalf("porcupine %s", report.Kind)
	}
	summary := formatFailureSummary(ops, report, nil, BuildAddrNodeIndex(ev))
	if !strings.Contains(summary, "first illegal:") || !strings.Contains(summary, "(node_0)") {
		t.Fatalf("summary:\n%s", summary)
	}
	facts := replayFacts{
		Verdict:     "NONLINEARIZABLE",
		CheckReason: "NONLINEARIZABLE",
		HasHistory:  true,
		History:     ops,
		Topology:    ev,
		NodeLogs:    []nodeLogTail{{ID: 0, Lines: []string{"ready"}}},
	}
	doc := buildTriage("scenario.yaml", "proxy-kv", 1, facts)
	if len(doc.OpExcerpt) != 2 || len(doc.LogTails) != 1 || doc.LogTails[0].Node != ev[0].ID {
		t.Fatalf("triage excerpt %d tails %+v", len(doc.OpExcerpt), doc.LogTails)
	}
	var illegal *opExcerpt
	for i := range doc.OpExcerpt {
		if doc.OpExcerpt[i].Op == history.OpGet {
			illegal = &doc.OpExcerpt[i]
		}
	}
	if illegal == nil || illegal.NodeID != "node_0" || illegal.NodeID != ev[0].ID {
		t.Fatalf("illegal excerpt %+v", illegal)
	}
	body, err := json.Marshal(illegal)
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(string(body), `"node_id":"node_0"`) {
		t.Fatalf("excerpt json %s", body)
	}
	nodeBody, err := json.Marshal(ev[0])
	if err != nil {
		t.Fatal(err)
	}
	t.Logf("topology0 %s", nodeBody)
	t.Logf("excerpt0 %s", body)

	dir := t.TempDir()
	scenarioPath := filepath.Join(dir, "scenario.yaml")
	scenario := []byte("name: proxy-kv\ntopology:\n  nodes: 1\n  client_via_proxy: true\nworkload:\n  driver: http_kv\n  targets: \"${client_addrs}\"\n")
	if err := os.WriteFile(scenarioPath, scenario, 0o644); err != nil {
		t.Fatal(err)
	}
	bin := filepath.Join(dir, "bin")
	if err := os.WriteFile(bin, []byte("#!/bin/sh\n"), 0o755); err != nil {
		t.Fatal(err)
	}
	out := filepath.Join(dir, "bundle")
	if err := writeReplayBundle(out, scenarioPath, bin, "proxy-kv", 1, facts); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(out, "node_0.log"), []byte("ready\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	root := repoRoot(t)
	cmd := exec.Command("python3", "-c", `
import json, sys
sys.path.insert(0, sys.argv[1])
from assert_planted_bundle import assert_cold_triage_joins
bundle_dir = sys.argv[2]
with open(bundle_dir + "/bundle.json") as f:
    bundle = json.load(f)
with open(bundle_dir + "/triage.json") as f:
    triage = json.load(f)
ok = assert_cold_triage_joins(bundle, triage, bundle_dir=bundle_dir)
sys.exit(0 if ok else 1)
`, filepath.Join(root, "scripts"), out)
	cmdOut, err := cmd.CombinedOutput()
	if err != nil {
		t.Fatalf("assert_cold_triage_joins: %v\n%s", err, cmdOut)
	}
	if !strings.Contains(string(cmdOut), "resolved_ops=") || strings.Contains(string(cmdOut), "resolved_ops=0") {
		t.Fatalf("python output:\n%s", cmdOut)
	}
	t.Logf("python %s", strings.TrimSpace(string(cmdOut)))
}

func repoRoot(t *testing.T) string {
	t.Helper()
	dir, err := os.Getwd()
	if err != nil {
		t.Fatal(err)
	}
	for {
		if _, err := os.Stat(filepath.Join(dir, "scripts", "assert_planted_bundle.py")); err == nil {
			return dir
		}
		parent := filepath.Dir(dir)
		if parent == dir {
			t.Fatal("scripts/assert_planted_bundle.py not found")
		}
		dir = parent
	}
}

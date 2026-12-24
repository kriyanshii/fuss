package engine

import (
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"reflect"
	"strconv"
	"strings"
	"syscall"
	"testing"
	"time"

	"gopkg.in/yaml.v3"
)

func TestExpandTemplates(t *testing.T) {
	got := expandTemplates("http://${addr}/k/${seed}-${n}", map[string]string{
		"addr": "127.0.0.1:18701",
		"seed": "1",
		"n":    "3",
	})
	want := "http://127.0.0.1:18701/k/1-3"
	if got != want {
		t.Fatalf("expandTemplates = %q, want %q", got, want)
	}
}

func TestParseAckKeys(t *testing.T) {
	got := parseAckKeys("ack planted\nack 1-0\n")
	if len(got) != 2 || got[0] != "planted" || got[1] != "1-0" {
		t.Fatalf("parseAckKeys = %v", got)
	}
}

func TestMatchYAMLRule(t *testing.T) {
	vals := map[string]any{"starts": 1, "items": 0, "status_out": "Result: Queued\n"}
	if !matchYAMLRule(map[string]any{"starts_eq": 1}, vals) {
		t.Fatal("starts_eq 1")
	}
	if !matchYAMLRule(map[string]any{"status_contains": "Queued", "items_eq": 0}, vals) {
		t.Fatal("status_contains should read status_out")
	}
	if matchYAMLRule(map[string]any{"starts_gte": 2}, vals) {
		t.Fatal("starts_gte 2 should miss")
	}
}

func TestWaitFileContains(t *testing.T) {
	dir := t.TempDir()
	p := filepath.Join(dir, "ready.txt")
	go func() {
		time.Sleep(30 * time.Millisecond)
		os.WriteFile(p, []byte("READY"), 0o644)
	}()
	if err := waitFileContains(p, "READY", 5*time.Millisecond, time.Second); err != nil {
		t.Fatal(err)
	}
}

func TestLoadYAMLFileKill(t *testing.T) {
	a, err := LoadYAMLTarget("testdata/yaml/filekill/target.yaml")
	if err != nil {
		t.Fatal(err)
	}
	if a.cfg.Kill.At != "file" || a.cfg.Kill.File.Contains != "READY" {
		t.Fatalf("kill %+v", a.cfg.Kill)
	}
	if a.cfg.Kill.File.Poll == "" {
		t.Fatal("poll interval required")
	}
}

func TestYAMLFileKillFixture(t *testing.T) {
	a, err := LoadYAMLTarget("testdata/yaml/filekill/target.yaml")
	if err != nil {
		t.Fatal(err)
	}
	bin, _, err := a.ResolveBinary("")
	if err != nil {
		t.Fatal(err)
	}
	dir := t.TempDir()
	at, err := a.Init(1, dir, bin)
	if err != nil {
		t.Fatal(err)
	}
	log, err := os.Create(filepath.Join(dir, "log"))
	if err != nil {
		t.Fatal(err)
	}
	defer log.Close()
	cmd, err := a.Start(at, log)
	if err != nil {
		t.Fatal(err)
	}
	waited, handled, err := a.WaitBeforeKill(at, 1)
	if err != nil {
		t.Fatal(err)
	}
	if !handled || waited <= 0 {
		t.Fatalf("file kill not handled waited=%v", waited)
	}
	if err := kill(cmd); err != nil {
		t.Fatal(err)
	}
	cmd.Wait()
	cr := a.CheckNamed(at, true, "file")
	if cr.Verdict != "PASS" {
		t.Fatalf("verdict %s problems %v", cr.Verdict, cr.Problems)
	}
}

func TestYAMLStepsFixture(t *testing.T) {
	a, err := LoadYAMLTarget("testdata/yaml/steps/target.yaml")
	if err != nil {
		t.Fatal(err)
	}
	bin, _, err := a.ResolveBinary("")
	if err != nil {
		t.Fatal(err)
	}
	dir := t.TempDir()
	at, err := a.Init(1, dir, bin)
	if err != nil {
		t.Fatal(err)
	}
	log, err := os.Create(filepath.Join(dir, "log"))
	if err != nil {
		t.Fatal(err)
	}
	defer log.Close()
	cmd, err := a.Start(at, log)
	if err != nil {
		t.Fatal(err)
	}
	if _, handled, err := a.WaitBeforeKill(at, 1); err != nil || !handled {
		t.Fatalf("wait file kill handled=%v err=%v", handled, err)
	}
	_ = kill(cmd)
	cmd.Wait()
	cr := a.CheckNamed(at, true, "steps")
	if cr.Verdict != "PASS" {
		t.Fatalf("verdict %s problems %v seq=%q", cr.Verdict, cr.Problems, mustRead(filepath.Join(dir, "seq.txt")))
	}
	seq := mustRead(filepath.Join(dir, "seq.txt"))
	if seq != "A\nB\nC\n" {
		t.Fatalf("seq %q", seq)
	}
}

func TestYAMLCountsRules(t *testing.T) {
	a, err := LoadYAMLTarget("testdata/yaml/counts/target.yaml")
	if err != nil {
		t.Fatal(err)
	}
	bin, _, err := a.ResolveBinary("")
	if err != nil {
		t.Fatal(err)
	}
	dir := t.TempDir()
	at, err := a.Init(1, dir, bin)
	if err != nil {
		t.Fatal(err)
	}
	log, err := os.Create(filepath.Join(dir, "log"))
	if err != nil {
		t.Fatal(err)
	}
	defer log.Close()
	cmd, err := a.Start(at, log)
	if err != nil {
		t.Fatal(err)
	}
	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		b, _ := os.ReadFile(filepath.Join(dir, "runs.txt"))
		if strings.Contains(string(b), "start after") {
			break
		}
		time.Sleep(5 * time.Millisecond)
	}
	_ = kill(cmd)
	cmd.Wait()
	cr := a.CheckNamed(at, true, "counts")
	if cr.Verdict != "PASS" {
		t.Fatalf("verdict %s problems %v", cr.Verdict, cr.Problems)
	}
}

func TestHraftdYAMLLoads(t *testing.T) {
	a, err := LoadYAMLTarget("examples/hraftd/hraftd.yaml")
	if err != nil {
		t.Fatal(err)
	}
	if a.cfg.Topology.Nodes != 3 || !a.cfg.Topology.ClientViaProxy || !a.cfg.Topology.Peers.ViaProxy {
		t.Fatalf("topology %+v", a.cfg.Topology)
	}
	if a.cfg.Workload.Driver != "http_kv" || a.cfg.Workload.Get.ValueFrom != "${key}" {
		t.Fatalf("workload %+v", a.cfg.Workload)
	}
	if a.cfg.Workload.Workers != 4 || a.cfg.Workload.Keyspace != 3 || a.cfg.Workload.timeout != 1500*time.Millisecond {
		t.Fatalf("workload pace workers=%d keyspace=%d timeout=%s", a.cfg.Workload.Workers, a.cfg.Workload.Keyspace, a.cfg.Workload.timeout)
	}
	p := a.cfg.Properties
	if len(p.Always) != 2 || p.Always[0].Name != "porcupine" || p.Always[0].Porcupine.timeout != 10*time.Second || p.Always[1].Name != "set" {
		t.Fatalf("always %+v", p.Always)
	}
	if len(p.Eventually) != 1 || p.Eventually[0].Name != "eventually_available" || p.Eventually[0].Eventually.N != 5 {
		t.Fatalf("eventually %+v", p.Eventually)
	}
	if len(p.Sometimes) != 2 || p.Sometimes[0].Name != "fault_during_inflight" || p.Sometimes[0].MinHits != 1 {
		t.Fatalf("sometimes0 %+v", p.Sometimes)
	}
	if p.Sometimes[1].Name != "fault_action_fired_isolate_node" || p.Sometimes[1].MinHits != 1 || p.Sometimes[1].FaultActionFired.Action != "isolate_node" {
		t.Fatalf("sometimes1 %+v", p.Sometimes[1])
	}
	weights := map[string]int{}
	for _, act := range a.cfg.Nemesis.Actions {
		weights[act.Type] = act.Weight
	}
	if weights["isolate_node"] != 3 || weights["partition_halves"] != 2 || weights["kill_node"] != 2 || weights["heal_all"] != 2 {
		t.Fatalf("weights %+v", weights)
	}
}

func TestConsulYAMLLoads(t *testing.T) {
	consistent, err := LoadYAMLTarget("examples/consul/consul-consistent.yaml")
	if err != nil {
		t.Fatal(err)
	}
	stale, err := LoadYAMLTarget("examples/consul/consul-stale.yaml")
	if err != nil {
		t.Fatal(err)
	}
	for _, a := range []*YAMLAdapter{consistent, stale} {
		topo := a.cfg.Topology
		if topo.Nodes != 3 || !topo.ClientViaProxy || !topo.Peers.ViaProxy || topo.Peers.PortName != "server" {
			t.Fatalf("%s topology %+v", a.cfg.Name, topo)
		}
		if topo.ProxyMode != "per_node_owned" {
			t.Fatalf("%s proxy_mode %s", a.cfg.Name, topo.ProxyMode)
		}
		if len(topo.Ports.Names) != 2 || topo.Ports.Names[0] != "server" || topo.Ports.Names[1] != "serf" {
			t.Fatalf("%s names %+v", a.cfg.Name, topo.Ports.Names)
		}
		w := a.cfg.Workload
		if w.Driver != "http_kv" || w.Workers != 4 || w.Keyspace != 3 || w.timeout != 1500*time.Millisecond {
			t.Fatalf("%s workload %+v timeout %s", a.cfg.Name, w, w.timeout)
		}
		if w.Targets != "${client_addrs}" || w.Put.Method != "PUT" || w.Get.ValueFrom != "" {
			t.Fatalf("%s calls put=%+v get=%+v", a.cfg.Name, w.Put, w.Get)
		}
		n := a.cfg.Nemesis
		if n.warmup != 4*time.Second || n.duration != 25*time.Second || n.interval != 3*time.Second || n.quiet != 5*time.Second {
			t.Fatalf("%s nemesis warmup %s duration %s interval %s quiet %s", a.cfg.Name, n.warmup, n.duration, n.interval, n.quiet)
		}
		if len(n.Actions) != 5 {
			t.Fatalf("%s actions %+v", a.cfg.Name, n.Actions)
		}
		got := make([]string, len(n.Actions))
		for i, act := range n.Actions {
			got[i] = fmt.Sprintf("%s mode=%s weight=%d restart=%s pause=%s", act.Type, act.Mode, act.Weight, act.RestartDelay, act.PauseDuration)
		}
		want := []string{
			"isolate_client mode=blackhole weight=3 restart= pause=",
			"isolate_client mode=reset weight=2 restart= pause=",
			"kill_node mode= weight=2 restart=2s pause=",
			"pause_node mode= weight=2 restart= pause=2s",
			"heal_all mode= weight=2 restart= pause=",
		}
		if strings.Join(got, "\n") != strings.Join(want, "\n") {
			t.Fatalf("%s actions\n%s", a.cfg.Name, strings.Join(got, "\n"))
		}
		p := a.cfg.Properties
		if len(p.Always) != 2 || p.Always[0].Name != "porcupine" || p.Always[0].Porcupine.timeout != 10*time.Second || p.Always[1].Name != "set" {
			t.Fatalf("%s always %+v", a.cfg.Name, p.Always)
		}
		if len(p.Eventually) != 1 || p.Eventually[0].Eventually == nil || p.Eventually[0].Eventually.N != 5 {
			t.Fatalf("%s eventually %+v", a.cfg.Name, p.Eventually)
		}
		if len(p.Sometimes) != 3 || p.Sometimes[0].Name != "fault_during_inflight" || p.Sometimes[1].Name != "info_ops_observed" || p.Sometimes[2].Name != "fault_action_fired_kill_node" || p.Sometimes[2].FaultActionFired.Action != "kill_node" {
			t.Fatalf("%s sometimes %+v", a.cfg.Name, p.Sometimes)
		}
	}
	if consistent.cfg.Workload.Get.URL != "http://${target}/v1/kv/${key}?consistent&raw" {
		t.Fatalf("consistent get %s", consistent.cfg.Workload.Get.URL)
	}
	if stale.cfg.Workload.Get.URL != "http://${target}/v1/kv/${key}?stale&raw" {
		t.Fatalf("stale get %s", stale.cfg.Workload.Get.URL)
	}
}

func TestOpenBaoYAMLLoads(t *testing.T) {
	forward, err := LoadYAMLTarget("examples/openbao/openbao-forward.yaml")
	if err != nil {
		t.Fatal(err)
	}
	noStandby, err := LoadYAMLTarget("examples/openbao/openbao-no-standby.yaml")
	if err != nil {
		t.Fatal(err)
	}
	if forward.cfg.Name != "openbao-forward" || noStandby.cfg.Name != "openbao-no-standby" {
		t.Fatalf("names %s %s", forward.cfg.Name, noStandby.cfg.Name)
	}
	for _, tc := range []struct {
		adapter          *YAMLAdapter
		workers          int
		rate             float64
		requestTimeout   time.Duration
		porcupineTimeout time.Duration
	}{
		{forward, 3, 12, 1500 * time.Millisecond, 30 * time.Second},
		{noStandby, 4, 20, 2 * time.Second, 10 * time.Second},
	} {
		a := tc.adapter
		topo := a.cfg.Topology
		if topo.Nodes != 3 || !topo.ClientViaProxy || !topo.Peers.ViaProxy || topo.Peers.PortName != "cluster" || topo.ProxyMode != "per_node_owned" {
			t.Fatalf("%s topology %+v", a.cfg.Name, topo)
		}
		if len(topo.Ports.Names) != 1 || topo.Ports.Names[0] != "cluster" {
			t.Fatalf("%s ports %+v", a.cfg.Name, topo.Ports.Names)
		}
		ready := strings.Join(topo.Ready.Command, " ")
		if !strings.Contains(ready, "/v1/sys/health?standbyok=true") || topo.Ready.Contains != "initialized" {
			t.Fatalf("%s ready %v contains %q", a.cfg.Name, topo.Ready.Command, topo.Ready.Contains)
		}
		if !strings.Contains(strings.Join(topo.Start, " "), "examples/openbao/start-node.sh") {
			t.Fatalf("%s start %v", a.cfg.Name, topo.Start)
		}
		w := a.cfg.Workload
		if w.Driver != "http_kv" || w.Workers != tc.workers || w.Rate != tc.rate || w.Keyspace != 3 || w.timeout != tc.requestTimeout || w.Targets != "${client_addrs}" {
			t.Fatalf("%s workload %+v timeout %s", a.cfg.Name, w, w.timeout)
		}
		if w.Put.Method != "POST" || w.Put.URL != "http://${target}/v1/secret/data/${key}" || w.Put.Body != `{"data":{"v":"${value}"}}` || w.Put.Headers["X-Vault-Token"] != "fuss-root-token" || strings.Join(w.Put.ErrorFrom, ",") != "errors" {
			t.Fatalf("%s put %+v", a.cfg.Name, w.Put)
		}
		if w.Get.Method != "GET" || w.Get.URL != "http://${target}/v1/secret/data/${key}" || w.Get.ValueFrom != "data.data.v" || w.Get.Headers["X-Vault-Token"] != "fuss-root-token" || strings.Join(w.Get.ErrorFrom, ",") != "errors" {
			t.Fatalf("%s get %+v", a.cfg.Name, w.Get)
		}
		n := a.cfg.Nemesis
		if n.warmup != 4*time.Second || n.duration != 25*time.Second || n.interval != 3*time.Second || n.quiet != 6*time.Second {
			t.Fatalf("%s nemesis warmup %s duration %s interval %s quiet %s", a.cfg.Name, n.warmup, n.duration, n.interval, n.quiet)
		}
		if len(n.Actions) != 6 {
			t.Fatalf("%s actions %d", a.cfg.Name, len(n.Actions))
		}
		got := make([]string, len(n.Actions))
		for i, act := range n.Actions {
			got[i] = fmt.Sprintf("%s from=%s to=%s target=%s mode=%s dir=%s flow=%s weight=%d restart=%s pause=%s", act.Type, act.From, act.To, act.Target, act.Mode, act.Direction, act.Flow, act.Weight, act.RestartDelay, act.PauseDuration)
		}
		want := []string{
			"cut_link from=random to=random target= mode=blackhole dir=both flow=both weight=3 restart= pause=",
			"cut_link from=random to=random target= mode=blackhole dir=outbound flow=both weight=2 restart= pause=",
			"isolate_node from= to= target=random mode=blackhole dir=both flow=both weight=3 restart= pause=",
			"kill_node from= to= target=random mode= dir= flow= weight=2 restart=2s pause=",
			"pause_node from= to= target=random mode= dir= flow= weight=2 restart= pause=2s",
			"heal_all from= to= target= mode= dir= flow= weight=2 restart= pause=",
		}
		if strings.Join(got, "\n") != strings.Join(want, "\n") {
			t.Fatalf("%s actions\n%s", a.cfg.Name, strings.Join(got, "\n"))
		}
		p := a.cfg.Properties
		if len(p.Always) != 2 || p.Always[0].Name != "porcupine" || p.Always[0].Porcupine.timeout != tc.porcupineTimeout || p.Always[1].Name != "set" {
			t.Fatalf("%s always %+v", a.cfg.Name, p.Always)
		}
		if len(p.Eventually) != 1 || p.Eventually[0].Name != "eventually_available" || p.Eventually[0].Eventually.N != 5 {
			t.Fatalf("%s eventually %+v", a.cfg.Name, p.Eventually)
		}
		if len(p.Sometimes) != 5 {
			t.Fatalf("%s sometimes %d", a.cfg.Name, len(p.Sometimes))
		}
		wantSometimes := []string{
			"fault_during_inflight",
			"info_ops_observed",
			"fault_action_fired_cut_link",
			"fault_action_fired_isolate_node",
			"fault_action_fired_kill_node",
		}
		for i, name := range wantSometimes {
			if p.Sometimes[i].Name != name || p.Sometimes[i].MinHits != 1 {
				t.Fatalf("%s sometimes[%d] %+v", a.cfg.Name, i, p.Sometimes[i])
			}
		}
		if p.Sometimes[2].FaultActionFired.Action != "cut_link" || p.Sometimes[3].FaultActionFired.Action != "isolate_node" || p.Sometimes[4].FaultActionFired.Action != "kill_node" {
			t.Fatalf("%s fault actions %+v", a.cfg.Name, p.Sometimes)
		}
	}
	if forward.cfg.Topology.Start[len(forward.cfg.Topology.Start)-1] != "forward" {
		t.Fatalf("forward mode %v", forward.cfg.Topology.Start)
	}
	if noStandby.cfg.Topology.Start[len(noStandby.cfg.Topology.Start)-1] != "no-standby" {
		t.Fatalf("no-standby mode %v", noStandby.cfg.Topology.Start)
	}
	if strings.Join(forward.cfg.Topology.Start[:len(forward.cfg.Topology.Start)-1], "\n") != strings.Join(noStandby.cfg.Topology.Start[:len(noStandby.cfg.Topology.Start)-1], "\n") {
		t.Fatal("start arguments drifted")
	}
}

func TestOxiaYAMLLoads(t *testing.T) {
	a, err := LoadYAMLTarget("examples/oxia/oxia.yaml")
	if err != nil {
		t.Fatal(err)
	}
	if a.cfg.Name != "oxia" {
		t.Fatalf("name %s", a.cfg.Name)
	}
	topo := a.cfg.Topology
	if topo.Nodes != 3 || !topo.ClientViaProxy || !topo.Peers.ViaProxy || topo.Peers.PortName != "internal" || topo.ProxyMode != "per_node_owned" {
		t.Fatalf("topology %+v", topo)
	}
	if len(topo.Ports.Names) != 1 || topo.Ports.Names[0] != "internal" {
		t.Fatalf("ports %+v", topo.Ports.Names)
	}
	if !strings.Contains(strings.Join(topo.Start, " "), "examples/oxia/start-node.sh") {
		t.Fatalf("start %v", topo.Start)
	}
	ready := strings.Join(topo.Ready.Command, " ")
	if !strings.Contains(ready, "examples/oxia/kv-op.sh") || !strings.Contains(ready, "ready") || !strings.Contains(ready, "${client_proxy}") || topo.Ready.Contains != "READY" || topo.Ready.Timeout != "60s" {
		t.Fatalf("ready %v contains %q timeout %s", topo.Ready.Command, topo.Ready.Contains, topo.Ready.Timeout)
	}
	w := a.cfg.Workload
	if w.Driver != "exec_op" || w.Workers != 4 || w.Rate != 15 || w.Keyspace != 3 || w.timeout != 2000*time.Millisecond || w.Targets != "${client_addrs}" {
		t.Fatalf("workload %+v timeout %s", w, w.timeout)
	}
	put := strings.Join(w.Exec.Put, " ")
	get := strings.Join(w.Exec.Get, " ")
	if !strings.Contains(put, "examples/oxia/kv-op.sh") || !strings.Contains(put, "put") || !strings.Contains(put, "${key}") || !strings.Contains(put, "${value}") {
		t.Fatalf("put %v", w.Exec.Put)
	}
	if !strings.Contains(get, "examples/oxia/kv-op.sh") || !strings.Contains(get, "get") || !strings.Contains(get, "${key}") {
		t.Fatalf("get %v", w.Exec.Get)
	}
	n := a.cfg.Nemesis
	if n.warmup != 4*time.Second || n.duration != 25*time.Second || n.interval != 3*time.Second || n.quiet != 6*time.Second {
		t.Fatalf("nemesis warmup %s duration %s interval %s quiet %s", n.warmup, n.duration, n.interval, n.quiet)
	}
	if len(n.Actions) != 6 {
		t.Fatalf("actions %d", len(n.Actions))
	}
	got := make([]string, len(n.Actions))
	for i, act := range n.Actions {
		got[i] = fmt.Sprintf("%s from=%s to=%s target=%s mode=%s dir=%s flow=%s weight=%d restart=%s pause=%s", act.Type, act.From, act.To, act.Target, act.Mode, act.Direction, act.Flow, act.Weight, act.RestartDelay, act.PauseDuration)
	}
	want := []string{
		"cut_link from=random to=random target= mode=blackhole dir=both flow=both weight=3 restart= pause=",
		"cut_link from=random to=random target= mode=blackhole dir=outbound flow=both weight=2 restart= pause=",
		"isolate_node from= to= target=random mode=blackhole dir=both flow=both weight=3 restart= pause=",
		"kill_node from= to= target=random mode= dir= flow= weight=2 restart=2s pause=",
		"pause_node from= to= target=random mode= dir= flow= weight=2 restart= pause=2s",
		"heal_all from= to= target= mode= dir= flow= weight=2 restart= pause=",
	}
	if strings.Join(got, "\n") != strings.Join(want, "\n") {
		t.Fatalf("actions\n%s", strings.Join(got, "\n"))
	}
	p := a.cfg.Properties
	if len(p.Always) != 2 || p.Always[0].Name != "porcupine" || p.Always[0].Porcupine.timeout != 10*time.Second || p.Always[1].Name != "set" {
		t.Fatalf("always %+v", p.Always)
	}
	if len(p.Eventually) != 1 || p.Eventually[0].Name != "eventually_available" || p.Eventually[0].Eventually.N != 5 {
		t.Fatalf("eventually %+v", p.Eventually)
	}
	if len(p.Sometimes) != 5 {
		t.Fatalf("sometimes %d", len(p.Sometimes))
	}
	wantSometimes := []string{
		"fault_during_inflight",
		"info_ops_observed",
		"fault_action_fired_cut_link",
		"fault_action_fired_isolate_node",
		"fault_action_fired_kill_node",
	}
	for i, name := range wantSometimes {
		if p.Sometimes[i].Name != name || p.Sometimes[i].MinHits != 1 {
			t.Fatalf("sometimes[%d] %+v", i, p.Sometimes[i])
		}
	}
	if p.Sometimes[2].FaultActionFired.Action != "cut_link" || p.Sometimes[3].FaultActionFired.Action != "isolate_node" || p.Sometimes[4].FaultActionFired.Action != "kill_node" {
		t.Fatalf("fault actions %+v", p.Sometimes)
	}
}

func TestOpenRaftRocksDBYAMLLoads(t *testing.T) {
	a, err := LoadYAMLTarget("examples/openraft-rocksdb/openraft-rocksdb.yaml")
	if err != nil {
		t.Fatal(err)
	}
	if a.cfg.Name != "openraft-rocksdb" {
		t.Fatalf("name %s", a.cfg.Name)
	}
	topo := a.cfg.Topology
	if topo.Nodes != 3 || !topo.ClientViaProxy || !topo.Peers.ViaProxy || topo.Peers.PortName != "raft" || topo.ProxyMode != "per_node_owned" {
		t.Fatalf("topology %+v", topo)
	}
	if len(topo.Ports.Names) != 1 || topo.Ports.Names[0] != "raft" {
		t.Fatalf("ports %+v", topo.Ports.Names)
	}
	if !strings.Contains(strings.Join(topo.Start, " "), "examples/openraft-rocksdb/start-node.sh") {
		t.Fatalf("start %v", topo.Start)
	}
	ready := strings.Join(topo.Ready.Command, " ")
	if !strings.Contains(ready, "examples/openraft-rocksdb/ready.sh") || topo.Ready.Contains != "READY" || topo.Ready.Timeout != "60s" {
		t.Fatalf("ready %v contains %q timeout %s", topo.Ready.Command, topo.Ready.Contains, topo.Ready.Timeout)
	}
	w := a.cfg.Workload
	if w.Driver != "http_kv" || w.Workers != 4 || w.Rate != 15 || w.Keyspace != 3 || w.timeout != 2000*time.Millisecond || w.Targets != "${client_addrs}" {
		t.Fatalf("workload %+v timeout %s", w, w.timeout)
	}
	if w.Put.Method != "POST" || w.Put.URL != "http://${target}/write" || w.Put.Body != `{"Set":{"key":"${key}","value":"${value}"}}` || strings.Join(w.Put.ErrorFrom, ",") != "Err" {
		t.Fatalf("put %+v", w.Put)
	}
	if w.Get.Method != "POST" || w.Get.URL != "http://${target}/linearizable_read" || w.Get.Body != `"${key}"` || w.Get.ValueFrom != "Ok.value.value" || strings.Join(w.Get.ErrorFrom, ",") != "Err" {
		t.Fatalf("get %+v", w.Get)
	}
	n := a.cfg.Nemesis
	if n.warmup != 4*time.Second || n.duration != 25*time.Second || n.interval != 3*time.Second || n.quiet != 6*time.Second || len(n.Actions) != 6 {
		t.Fatalf("nemesis %+v", n)
	}
	if n.Actions[0].Type != "cut_link" || n.Actions[0].Direction != "both" || n.Actions[0].Weight != 3 || n.Actions[1].Type != "cut_link" || n.Actions[1].Direction != "outbound" || n.Actions[1].Weight != 2 {
		t.Fatalf("cut_link %+v %+v", n.Actions[0], n.Actions[1])
	}
	if n.Actions[2].Type != "isolate_node" || n.Actions[3].Type != "kill_node" || n.Actions[3].RestartDelay != "2s" || n.Actions[4].Type != "pause_node" || n.Actions[4].PauseDuration != "2s" || n.Actions[5].Type != "heal_all" {
		t.Fatalf("actions %+v", n.Actions)
	}
	p := a.cfg.Properties
	if len(p.Always) != 2 || p.Always[0].Name != "porcupine" || p.Always[0].Porcupine.timeout != 10*time.Second || p.Always[1].Name != "set" {
		t.Fatalf("always %+v", p.Always)
	}
	if len(p.Eventually) != 1 || p.Eventually[0].Eventually == nil ||
		*p.Eventually[0].Eventually != (yamlEventuallyCheck{MinOK: 5}) || len(p.Sometimes) != 5 {
		t.Fatalf("properties %+v", p)
	}
}

func TestDgraphYAMLLoads(t *testing.T) {
	a, err := LoadYAMLTarget("examples/dgraph/dgraph.yaml")
	if err != nil {
		t.Fatal(err)
	}
	topo := a.cfg.Topology
	if a.cfg.Name != "dgraph" || topo.Nodes != 3 || !topo.ClientViaProxy || !topo.Peers.ViaProxy || topo.ProxyMode != "per_node_owned" {
		t.Fatalf("topology %+v", topo)
	}
	if topo.Ports.Base != 7080 || topo.Ports.clientBase() != 8080 || !topo.Ports.hasClientBase() || topo.Peers.PortName != "" || len(topo.Ports.Names) != 0 {
		t.Fatalf("ports %+v, peer port %q", topo.Ports, topo.Peers.PortName)
	}
	wantStart := []string{"/bin/sh", "examples/dgraph/start-node.sh", "${i}", "${dir}", "${data_dir}", "${binary}", "${port}", "${client_port}", "${node_proxy_addr_0}", "${node_proxy_addr_1}", "${node_proxy_addr_2}"}
	if !reflect.DeepEqual(topo.Start, wantStart) {
		t.Fatalf("start %v", topo.Start)
	}
	w := a.cfg.Workload
	if w.Driver != "http_kv" || w.Targets != "${client_addrs}" {
		t.Fatalf("workload %+v", w)
	}
	if w.Put.Method != "POST" || w.Put.URL != "http://${target}/mutate?commitNow=true" || w.Put.Headers["Content-Type"] != "application/rdf" || !reflect.DeepEqual([]string(w.Put.ErrorFrom), []string{"errors"}) || len(w.Put.InfoOnErrorContains) == 0 {
		t.Fatalf("put %+v", w.Put)
	}
	if w.Get.Method != "POST" || w.Get.URL != "http://${target}/query" || w.Get.Headers["Content-Type"] != "application/dql" || w.Get.ValueFrom != "data.q.0.v" || !reflect.DeepEqual([]string(w.Get.ErrorFrom), []string{"errors"}) {
		t.Fatalf("get %+v", w.Get)
	}
	baseline, err := LoadYAMLTarget("examples/openraft-rocksdb/openraft-rocksdb.yaml")
	if err != nil {
		t.Fatal(err)
	}
	wantProperties := baseline.cfg.Properties
	wantProperties.Eventually = []yamlProperty{{
		Name:      "eventually_available",
		yamlCheck: yamlCheck{Eventually: &yamlEventuallyCheck{N: 5}},
	}}
	if !reflect.DeepEqual(a.cfg.Nemesis, baseline.cfg.Nemesis) || !reflect.DeepEqual(a.cfg.Properties, wantProperties) {
		t.Fatal("Dgraph fault schedule and properties differ from the OpenRaft profile")
	}
}

func TestSeaweedfsYAMLLoads(t *testing.T) {
	a, err := LoadYAMLTarget("examples/seaweedfs/seaweedfs.yaml")
	if err != nil {
		t.Fatal(err)
	}
	topo := a.cfg.Topology
	if topo.Nodes != 3 || !topo.ClientViaProxy || topo.Peers.ViaProxy {
		t.Fatalf("topology %+v", topo)
	}
	if topo.ProxyMode != "per_pair" {
		t.Fatalf("proxy_mode %s", topo.ProxyMode)
	}
	if topo.Ports.clientBase() != 0 || !topo.Ports.hasClientBase() || len(topo.Ports.Names) != 5 ||
		topo.Ports.Names[0] != "master" || topo.Ports.Names[1] != "master_grpc" ||
		topo.Ports.Names[2] != "volume" || topo.Ports.Names[3] != "volume_grpc" ||
		topo.Ports.Names[4] != "filer_grpc" {
		t.Fatalf("ports %+v", topo.Ports)
	}
	if !strings.Contains(strings.Join(topo.Start, " "), "examples/seaweedfs/start-node.sh") {
		t.Fatalf("start %v", topo.Start)
	}
	w := a.cfg.Workload
	if w.Driver != "http_kv" || w.Workers != 4 || w.Keyspace != 3 || w.Rate != 20 || w.timeout != 2000*time.Millisecond {
		t.Fatalf("workload %+v timeout %s", w, w.timeout)
	}
	if w.Targets != "${client_addr_0}" || w.Put.Method != "PUT" || w.Get.Method != "GET" || w.Get.ValueFrom != "" {
		t.Fatalf("calls put=%+v get=%+v", w.Put, w.Get)
	}
	if w.Put.URL != "http://${target}/kv/${key}" || w.Get.URL != "http://${target}/kv/${key}" {
		t.Fatalf("urls put=%s get=%s", w.Put.URL, w.Get.URL)
	}
	n := a.cfg.Nemesis
	if n.warmup != 4*time.Second || n.duration != 25*time.Second || n.interval != 3*time.Second || n.quiet != 5*time.Second {
		t.Fatalf("nemesis warmup %s duration %s interval %s quiet %s", n.warmup, n.duration, n.interval, n.quiet)
	}
	if len(n.Actions) != 7 {
		t.Fatalf("actions %+v", n.Actions)
	}
	got := make([]string, len(n.Actions))
	for i, act := range n.Actions {
		got[i] = fmt.Sprintf("%s target=%s mode=%s weight=%d restart=%s pause=%s", act.Type, act.Target, act.Mode, act.Weight, act.RestartDelay, act.PauseDuration)
	}
	want := []string{
		"isolate_client target=0 mode=blackhole weight=3 restart= pause=",
		"isolate_client target=0 mode=reset weight=2 restart= pause=",
		"kill_node target=1 mode= weight=1 restart=2s pause=",
		"kill_node target=2 mode= weight=1 restart=2s pause=",
		"pause_node target=1 mode= weight=1 restart= pause=2s",
		"pause_node target=2 mode= weight=1 restart= pause=2s",
		"heal_all target= mode= weight=2 restart= pause=",
	}
	if strings.Join(got, "\n") != strings.Join(want, "\n") {
		t.Fatalf("actions\n%s", strings.Join(got, "\n"))
	}
	for _, act := range n.Actions {
		if act.Type == "isolate_node" || act.Type == "partition_halves" {
			t.Fatalf("peer action %s", act.Type)
		}
	}
	p := a.cfg.Properties
	if len(p.Always) != 2 || p.Always[0].Name != "porcupine" || p.Always[0].Porcupine.timeout != 10*time.Second || p.Always[1].Name != "set" {
		t.Fatalf("always %+v", p.Always)
	}
	if len(p.Eventually) != 1 || p.Eventually[0].Eventually == nil || p.Eventually[0].Eventually.N != 5 {
		t.Fatalf("eventually %+v", p.Eventually)
	}
	if len(p.Sometimes) != 3 || p.Sometimes[0].Name != "fault_during_inflight" || p.Sometimes[1].Name != "info_ops_observed" || p.Sometimes[2].Name != "fault_action_fired_kill_node" || p.Sometimes[2].FaultActionFired.Action != "kill_node" {
		t.Fatalf("sometimes %+v", p.Sometimes)
	}
}

func TestNatsKVYAMLLoads(t *testing.T) {
	a, err := LoadYAMLTarget("examples/nats-kv/nats-kv.yaml")
	if err != nil {
		t.Fatal(err)
	}
	topo := a.cfg.Topology
	if topo.Nodes != 3 || !topo.ClientViaProxy || !topo.Peers.ViaProxy || topo.Peers.PortName != "cluster" {
		t.Fatalf("topology %+v", topo)
	}
	if topo.ProxyMode != "per_node_owned" {
		t.Fatalf("proxy_mode %s", topo.ProxyMode)
	}
	if len(topo.Ports.Names) != 2 || topo.Ports.Names[0] != "cluster" || topo.Ports.Names[1] != "monitor" {
		t.Fatalf("names %+v", topo.Ports.Names)
	}
	w := a.cfg.Workload
	if w.Driver != "exec_op" || w.Workers != 4 || w.Keyspace != 3 || w.timeout != 2*time.Second {
		t.Fatalf("workload %+v timeout %s", w, w.timeout)
	}
	if w.Targets != "${client_addrs}" {
		t.Fatalf("targets %s", w.Targets)
	}
	put := strings.Join(w.Exec.Put, " ")
	get := strings.Join(w.Exec.Get, " ")
	if !strings.Contains(put, "examples/nats-kv/kv-op.sh") || !strings.Contains(put, "put") || !strings.Contains(put, "${key}") {
		t.Fatalf("put %v", w.Exec.Put)
	}
	if !strings.Contains(get, "examples/nats-kv/kv-op.sh") || !strings.Contains(get, "get") || !strings.Contains(get, "${key}") {
		t.Fatalf("get %v", w.Exec.Get)
	}
	n := a.cfg.Nemesis
	if n.warmup != 4*time.Second || n.duration != 25*time.Second || n.interval != 3*time.Second || n.quiet != 5*time.Second {
		t.Fatalf("nemesis warmup %s duration %s interval %s quiet %s", n.warmup, n.duration, n.interval, n.quiet)
	}
	weights := map[string]int{}
	modes := map[string]string{}
	for _, act := range n.Actions {
		weights[act.Type] = act.Weight
		modes[act.Type] = act.Mode
	}
	if weights["isolate_node"] != 3 || modes["isolate_node"] != "blackhole" || weights["partition_halves"] != 2 || modes["partition_halves"] != "reset" || weights["kill_node"] != 2 || weights["heal_all"] != 2 {
		t.Fatalf("weights %+v modes %+v", weights, modes)
	}
	p := a.cfg.Properties
	if len(p.Always) != 2 || p.Always[0].Name != "porcupine" || p.Always[0].Porcupine.timeout != 10*time.Second || p.Always[1].Name != "set" {
		t.Fatalf("always %+v", p.Always)
	}
	if len(p.Eventually) != 1 || p.Eventually[0].Eventually == nil || p.Eventually[0].Eventually.N != 5 {
		t.Fatalf("eventually %+v", p.Eventually)
	}
	if len(p.Sometimes) != 3 || p.Sometimes[0].Name != "fault_during_inflight" || p.Sometimes[1].Name != "info_ops_observed" || p.Sometimes[2].Name != "fault_action_fired_isolate_node" || p.Sometimes[2].FaultActionFired.Action != "isolate_node" {
		t.Fatalf("sometimes %+v", p.Sometimes)
	}
}

func TestNatsKVNoDirectYAMLLoads(t *testing.T) {
	base, err := LoadYAMLTarget("examples/nats-kv/nats-kv.yaml")
	if err != nil {
		t.Fatal(err)
	}
	a, err := LoadYAMLTarget("examples/nats-kv/nats-kv-no-direct.yaml")
	if err != nil {
		t.Fatal(err)
	}
	if a.cfg.Name != "nats-kv-no-direct" {
		t.Fatalf("name %s", a.cfg.Name)
	}
	ready := strings.Join(a.cfg.Topology.Ready.Command, " ")
	if !strings.Contains(ready, "examples/nats-kv/ready.sh") || !strings.HasSuffix(strings.TrimSpace(ready), "no-direct") {
		t.Fatalf("ready %v", a.cfg.Topology.Ready.Command)
	}
	if strings.Join(base.cfg.Topology.Ready.Command, " ") == ready {
		t.Fatal("no-direct ready command matches the default scenario")
	}
	if a.cfg.Workload.Driver != base.cfg.Workload.Driver || a.cfg.Workload.Workers != base.cfg.Workload.Workers || a.cfg.Workload.Keyspace != base.cfg.Workload.Keyspace || a.cfg.Workload.Targets != base.cfg.Workload.Targets {
		t.Fatalf("workload %+v", a.cfg.Workload)
	}
	if len(a.cfg.Nemesis.Actions) != len(base.cfg.Nemesis.Actions) {
		t.Fatalf("actions %d", len(a.cfg.Nemesis.Actions))
	}
	for i := range a.cfg.Nemesis.Actions {
		got, want := a.cfg.Nemesis.Actions[i], base.cfg.Nemesis.Actions[i]
		if got.Type != want.Type || got.Mode != want.Mode || got.Weight != want.Weight || got.RestartDelay != want.RestartDelay {
			t.Fatalf("action %d %+v want %+v", i, got, want)
		}
	}
	if len(a.cfg.Properties.Sometimes) != 3 || a.cfg.Properties.Sometimes[2].FaultActionFired.Action != "isolate_node" {
		t.Fatalf("sometimes %+v", a.cfg.Properties.Sometimes)
	}
}

func TestRqliteV108ScenariosLoad(t *testing.T) {
	part, err := LoadYAMLTarget("examples/rqlite/rqlite-partition.yaml")
	if err != nil {
		t.Fatal(err)
	}
	if part.cfg.Name != "rqlite-partition" {
		t.Fatalf("name %s", part.cfg.Name)
	}
	if part.cfg.Topology.CrashFS {
		t.Fatal("partition scenario enables crashfs")
	}
	topo := part.cfg.Topology
	if topo.Nodes != 3 || !topo.ClientViaProxy || !topo.Peers.ViaProxy || topo.Peers.PortName != "raft" || topo.ProxyMode != "per_node_owned" {
		t.Fatalf("topology %+v", topo)
	}
	start := strings.Join(topo.Start, " ")
	if !strings.Contains(start, "examples/rqlite/start-node.sh") || !strings.Contains(start, "${data_dir}") || strings.Contains(start, "${data_dir}/rqlite") || !strings.Contains(start, "${node_proxy_addr_0},${node_proxy_addr_1},${node_proxy_addr_2}") {
		t.Fatalf("start %v", topo.Start)
	}
	ready := strings.Join(topo.Ready.Command, " ")
	if !strings.Contains(ready, "examples/rqlite/ready.sh") || topo.Ready.Contains != "READY" {
		t.Fatalf("ready %+v", topo.Ready)
	}
	w := part.cfg.Workload
	if w.Driver != "exec_op" || w.Workers != 4 || w.Rate != 20 || w.Keyspace != 3 || w.timeout != 3*time.Second || w.Targets != "${client_addrs}" {
		t.Fatalf("workload %+v timeout %s", w, w.timeout)
	}
	if !strings.Contains(strings.Join(w.Exec.Put, " "), "examples/rqlite/kv-op.sh put") || !strings.Contains(strings.Join(w.Exec.Get, " "), "examples/rqlite/kv-op.sh get") {
		t.Fatalf("exec %+v", w.Exec)
	}
	p := part.cfg.Properties
	if len(p.Always) != 2 || p.Always[0].Name != "porcupine" || p.Always[0].Porcupine.timeout != 10*time.Second || p.Always[1].Name != "set" {
		t.Fatalf("always %+v", p.Always)
	}
	if len(p.Eventually) != 1 || p.Eventually[0].Eventually == nil || p.Eventually[0].Eventually.N != 5 {
		t.Fatalf("eventually %+v", p.Eventually)
	}
	pn := part.cfg.Nemesis
	if pn.warmup != 6*time.Second || pn.duration != 30*time.Second || pn.interval != 6*time.Second || pn.quiet != 6*time.Second || len(pn.Actions) != 2 {
		t.Fatalf("partition nemesis %+v", pn)
	}
	if pn.Actions[0].Type != "isolate_node" || pn.Actions[0].Target != "random" || pn.Actions[0].Mode != "reset" || pn.Actions[0].Direction != "both" || pn.Actions[1].Type != "heal_all" {
		t.Fatalf("partition actions %+v", pn.Actions)
	}
	if len(part.cfg.Properties.Sometimes) != 3 || part.cfg.Properties.Sometimes[2].Name != "fault_action_fired_isolate_node" {
		t.Fatalf("partition sometimes %+v", part.cfg.Properties.Sometimes)
	}

	mem, err := LoadYAMLTarget("examples/rqlite/rqlite-membership.yaml")
	if err != nil {
		t.Fatal(err)
	}
	if mem.cfg.Name != "rqlite-membership" {
		t.Fatalf("name %s", mem.cfg.Name)
	}
	if mem.cfg.Topology.Nodes != 3 || !mem.cfg.Topology.ClientViaProxy || !mem.cfg.Topology.Peers.ViaProxy || mem.cfg.Topology.ProxyMode != "per_node_owned" {
		t.Fatalf("membership topology %+v", mem.cfg.Topology)
	}
	if strings.Join(mem.cfg.Topology.Start, "\n") != strings.Join(part.cfg.Topology.Start, "\n") {
		t.Fatalf("membership start drifted:\n%s", strings.Join(mem.cfg.Topology.Start, "\n"))
	}
	mw := mem.cfg.Workload
	if mw.Driver != part.cfg.Workload.Driver || mw.Workers != part.cfg.Workload.Workers || mw.Rate != part.cfg.Workload.Rate || mw.Keyspace != part.cfg.Workload.Keyspace || mw.timeout != part.cfg.Workload.timeout || mw.Targets != part.cfg.Workload.Targets {
		t.Fatalf("membership workload %+v", mw)
	}
	if len(mem.cfg.Properties.Always) != 2 || mem.cfg.Properties.Always[0].Name != "porcupine" || mem.cfg.Properties.Always[1].Name != "set" {
		t.Fatalf("membership always %+v", mem.cfg.Properties.Always)
	}
	if len(mem.cfg.Properties.Eventually) != 1 || mem.cfg.Properties.Eventually[0].Eventually == nil || mem.cfg.Properties.Eventually[0].Eventually.N != 5 {
		t.Fatalf("membership eventually %+v", mem.cfg.Properties.Eventually)
	}
	if len(mem.cfg.Properties.Sometimes) != 1 || mem.cfg.Properties.Sometimes[0].FaultActionFired == nil || mem.cfg.Properties.Sometimes[0].FaultActionFired.Action != "run_command" {
		t.Fatalf("membership sometimes %+v", mem.cfg.Properties.Sometimes)
	}
	mn := mem.cfg.Nemesis
	if len(mn.Actions) != 1 {
		t.Fatalf("membership actions %d", len(mn.Actions))
	}
	act := mn.Actions[0]
	if act.Type != "run_command" || act.Name != "rqlite_demote_promote" || act.Target != "random" || act.OnError != "record" || act.Duration != "4s" || act.Timeout != "5s" || act.holdFor != 4*time.Second || act.cmdTimeout != 5*time.Second {
		t.Fatalf("membership action %+v hold %s timeout %s", act, act.holdFor, act.cmdTimeout)
	}
	cmd := strings.Join(act.Cmd, "\n")
	heal := strings.Join(act.HealCmd, "\n")
	if !strings.Contains(cmd, "/demote") || !strings.Contains(cmd, "FUSS_OTHER_CLIENT_ADDRS") || !strings.Contains(cmd, "FUSS_TARGET_ID") {
		t.Fatalf("demote cmd %q", cmd)
	}
	if !strings.Contains(heal, "/promote") || !strings.Contains(heal, "FUSS_OTHER_CLIENT_ADDRS") || !strings.Contains(heal, "FUSS_TARGET_ID") {
		t.Fatalf("promote heal %q", heal)
	}
}

func TestRqliteKVOpClassifies(t *testing.T) {
	var landed string
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body, _ := io.ReadAll(r.Body)
		if r.URL.Path == "/db/execute" && strings.Contains(string(body), `"go"`) {
			http.Redirect(w, r, "/landed", http.StatusMovedPermanently)
			return
		}
		if r.URL.Path == "/landed" {
			landed = r.Method + " " + string(body)
			fmt.Fprint(w, `{"results":[{"rows_affected":1}]}`)
			return
		}
		switch r.URL.RawQuery {
		case "":
		default:
			if !strings.Contains(r.URL.RawQuery, "level=strong") {
				http.Error(w, "level", http.StatusBadRequest)
				return
			}
		}
		switch {
		case strings.Contains(string(body), `"ok"`):
			fmt.Fprint(w, `{"results":[{"rows_affected":1}]}`)
		case strings.Contains(string(body), `"present"`):
			fmt.Fprint(w, `{"results":[{"values":[["hello"]]}]}`)
		case strings.Contains(string(body), `"missing"`):
			fmt.Fprint(w, `{"results":[{"values":[]}]}`)
		case strings.Contains(string(body), `"absent"`):
			fmt.Fprint(w, `{"results":[{}]}`)
		case strings.Contains(string(body), `"sql"`):
			fmt.Fprint(w, `{"results":[{"error":"no such table"}]}`)
		case strings.Contains(string(body), `"top"`):
			fmt.Fprint(w, `{"error":"leader unknown"}`)
		case strings.Contains(string(body), `"status"`):
			http.Error(w, "down", http.StatusInternalServerError)
		case strings.Contains(string(body), `"lost"`):
			fmt.Fprint(w, `{"results":[{"error":"leadership lost"}]}`)
		case strings.Contains(string(body), "CREATE TABLE"):
			fmt.Fprint(w, `{"results":[{"rows_affected":0}]}`)
		default:
			http.Error(w, "unmatched", http.StatusBadRequest)
		}
	}))
	t.Cleanup(srv.Close)
	host := strings.TrimPrefix(srv.URL, "http://")

	putOK := runRqliteKV(t, "put", host, "ok", "v1")
	if putOK.err != nil || putOK.out != "" {
		t.Fatalf("put ok: %v %q", putOK.err, putOK.out)
	}
	getOK := runRqliteKV(t, "get", host, "present", "")
	if getOK.err != nil || getOK.out != "hello" {
		t.Fatalf("get value: %v %q", getOK.err, getOK.out)
	}
	for _, key := range []string{"missing", "absent"} {
		got := runRqliteKV(t, "get", host, key, "")
		if got.err != nil || got.out != "" {
			t.Fatalf("get %s: %v %q", key, got.err, got.out)
		}
	}
	for _, tc := range []struct{ op, key string }{{"get", "sql"}, {"get", "top"}, {"get", "status"}} {
		got := runRqliteKV(t, tc.op, host, tc.key, "v")
		if got.err == nil || got.out != "" {
			t.Fatalf("%s %s: err=%v out=%q", tc.op, tc.key, got.err, got.out)
		}
	}
	redirected := runRqliteKV(t, "put", host, "go", "v1")
	if redirected.err != nil || !strings.HasPrefix(landed, "POST ") || !strings.Contains(landed, `"go"`) || !strings.Contains(landed, `"v1"`) {
		t.Fatalf("redirect: err=%v landed=%q", redirected.err, landed)
	}

	// Deterministic SQL error exits 1 (StatusFail); indeterminate Raft/HTTP errors exit 120 (StatusInfo).
	sqlFail := exec.Command("/bin/sh", "examples/rqlite/kv-op.sh", "put", host, "sql", "v")
	_ = sqlFail.Run()
	if got := sqlFail.ProcessState.ExitCode(); got != 1 {
		t.Fatalf("put deterministic sql error exit = %d; want 1", got)
	}
	for _, key := range []string{"lost", "status"} {
		ambig := exec.Command("/bin/sh", "examples/rqlite/kv-op.sh", "put", host, key, "v")
		var stderr strings.Builder
		ambig.Stderr = &stderr
		_ = ambig.Run()
		if got := ambig.ProcessState.ExitCode(); got != ExecOpInfoExitCode {
			t.Fatalf("put %s exit = %d (stderr=%q); want %d", key, got, stderr.String(), ExecOpInfoExitCode)
		}
		if strings.TrimSpace(stderr.String()) == "" {
			t.Fatalf("put %s exited %d with empty stderr", key, ExecOpInfoExitCode)
		}
	}

	ready := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/readyz" {
			fmt.Fprint(w, "node ok")
			return
		}
		body, _ := io.ReadAll(r.Body)
		if !strings.Contains(string(body), "CREATE TABLE") {
			http.Error(w, "body", http.StatusBadRequest)
			return
		}
		fmt.Fprint(w, `{"results":[{"rows_affected":0}]}`)
	}))
	t.Cleanup(ready.Close)
	port := strings.TrimPrefix(strings.TrimPrefix(ready.URL, "http://127.0.0.1:"), "http://[::1]:")
	out, err := exec.Command("/bin/sh", "examples/rqlite/ready.sh", "0", port).Output()
	if err != nil || string(out) != "READY\n" {
		t.Fatalf("ready: %v %q", err, out)
	}
}

type rqliteKVResult struct {
	out string
	err error
}

func runRqliteKV(t *testing.T, op, host, key, value string) rqliteKVResult {
	t.Helper()
	cmd := exec.Command("/bin/sh", "examples/rqlite/kv-op.sh", op, host, key, value)
	out, err := cmd.Output()
	return rqliteKVResult{out: string(out), err: err}
}

func TestRqliteStressYAMLLoads(t *testing.T) {
	base, err := LoadYAMLTarget("examples/rqlite/rqlite-http.yaml")
	if err != nil {
		t.Fatal(err)
	}
	a, err := LoadYAMLTarget("examples/rqlite/rqlite-stress.yaml")
	if err != nil {
		t.Fatal(err)
	}
	if a.cfg.Name != "rqlite-stress" {
		t.Fatalf("name %s", a.cfg.Name)
	}
	if strings.Join(a.cfg.Topology.Start, "\n") != strings.Join(base.cfg.Topology.Start, "\n") {
		t.Fatalf("start drifted from rqlite-http:\n%s", strings.Join(a.cfg.Topology.Start, "\n"))
	}
	if strings.Join(a.cfg.Topology.Ready.Command, "\n") != strings.Join(base.cfg.Topology.Ready.Command, "\n") || a.cfg.Topology.Ready.Contains != base.cfg.Topology.Ready.Contains || a.cfg.Topology.Ready.Timeout != base.cfg.Topology.Ready.Timeout {
		t.Fatalf("ready %+v", a.cfg.Topology.Ready)
	}
	topo := a.cfg.Topology
	if topo.Nodes != 3 || !topo.ClientViaProxy || !topo.Peers.ViaProxy || topo.Peers.PortName != "raft" || topo.ProxyMode != "per_node_owned" {
		t.Fatalf("topology %+v", topo)
	}
	w := a.cfg.Workload
	if w.Driver != "http_kv" || w.Workers != 4 || w.Keyspace != 3 || w.Rate != 20 || w.timeout != 2000*time.Millisecond || w.Targets != "${client_addrs}" {
		t.Fatalf("workload %+v timeout %s", w, w.timeout)
	}
	if w.Put.URL != base.cfg.Workload.Put.URL || w.Put.Body != base.cfg.Workload.Put.Body || strings.Join(w.Put.ErrorFrom, ",") != "error,results.0.error" || strings.Join(w.Put.InfoOnErrorContains, ",") != "leadership lost" {
		t.Fatalf("put %+v", w.Put)
	}
	if w.Get.URL != base.cfg.Workload.Get.URL || !strings.Contains(w.Get.URL, "level=strong") || w.Get.ValueFrom != "results.0.values.0.0" || strings.Join(w.Get.ErrorFrom, ",") != "error,results.0.error" || len(w.Get.InfoOnErrorContains) != 0 {
		t.Fatalf("get %+v", w.Get)
	}
	n := a.cfg.Nemesis
	if n.warmup != 3*time.Second || n.duration != 25*time.Second || n.interval != 3*time.Second || n.quiet != 6*time.Second {
		t.Fatalf("nemesis warmup %s duration %s interval %s quiet %s", n.warmup, n.duration, n.interval, n.quiet)
	}
	if len(n.Actions) != 6 {
		t.Fatalf("actions %d", len(n.Actions))
	}
	got := make([]string, len(n.Actions))
	for i, act := range n.Actions {
		got[i] = fmt.Sprintf("%s target=%s mode=%s dir=%s weight=%d latency=%s jitter=%s drop=%g restart=%s pause=%s", act.Type, act.Target, act.Mode, act.Direction, act.Weight, act.Latency, act.Jitter, act.DropRate, act.RestartDelay, act.PauseDuration)
		if act.Type == "isolate_node" || act.Type == "partition_halves" {
			if act.Direction != "both" || act.Flow != "both" {
				t.Fatalf("action %d direction %s flow %s", i, act.Direction, act.Flow)
			}
		}
		if act.Type == "isolate_node" && act.Mode == "degraded" {
			if act.latency != 80*time.Millisecond || act.jitter != 40*time.Millisecond || act.DropRate != 0.05 {
				t.Fatalf("degraded latency %s jitter %s drop %g", act.latency, act.jitter, act.DropRate)
			}
		}
	}
	want := []string{
		"isolate_node target=random mode=blackhole dir=both weight=3 latency= jitter= drop=0 restart= pause=",
		"isolate_node target=random mode=degraded dir=both weight=2 latency=80ms jitter=40ms drop=0.05 restart= pause=",
		"partition_halves target= mode=reset dir=both weight=2 latency= jitter= drop=0 restart= pause=",
		"pause_node target=random mode= dir= weight=2 latency= jitter= drop=0 restart= pause=2s",
		"kill_node target=random mode= dir= weight=2 latency= jitter= drop=0 restart=2s pause=",
		"heal_all target= mode= dir= weight=2 latency= jitter= drop=0 restart= pause=",
	}
	if strings.Join(got, "\n") != strings.Join(want, "\n") {
		t.Fatalf("actions\n%s", strings.Join(got, "\n"))
	}
	p := a.cfg.Properties
	if len(p.Always) != 2 || p.Always[0].Name != "porcupine" || p.Always[0].Porcupine.timeout != 10*time.Second || p.Always[1].Name != "set" {
		t.Fatalf("always %+v", p.Always)
	}
	if len(p.Eventually) != 1 || p.Eventually[0].Name != "eventually_available" || p.Eventually[0].Eventually.N != 5 {
		t.Fatalf("eventually %+v", p.Eventually)
	}
	if len(p.Sometimes) != 5 {
		t.Fatalf("sometimes %d", len(p.Sometimes))
	}
	wantSometimes := []string{
		"fault_during_inflight",
		"info_ops_observed",
		"fault_action_fired_isolate_node",
		"fault_action_fired_pause_node",
		"fault_action_fired_kill_node",
	}
	for i, name := range wantSometimes {
		if p.Sometimes[i].Name != name || p.Sometimes[i].MinHits != 1 {
			t.Fatalf("sometimes[%d] %+v", i, p.Sometimes[i])
		}
	}
	if p.Sometimes[2].FaultActionFired.Action != "isolate_node" || p.Sometimes[3].FaultActionFired.Action != "pause_node" || p.Sometimes[4].FaultActionFired.Action != "kill_node" {
		t.Fatalf("fault actions %+v", p.Sometimes)
	}
}

func TestRqliteResultControls(t *testing.T) {
	a, err := LoadYAMLTarget("examples/rqlite/rqlite.yaml")
	if err != nil {
		t.Fatal(err)
	}
	if err := a.RunControl("lost_write", 1, "/bin/true"); err != nil {
		t.Fatal(err)
	}
	if err := a.RunControl("result_absent", 1, "/bin/true"); err != nil {
		t.Fatal(err)
	}
}

func TestYAMLPlantDirControl(t *testing.T) {
	a, err := LoadYAMLTarget("testdata/yaml/plant/target.yaml")
	if err != nil {
		t.Fatal(err)
	}
	bin, _, err := a.ResolveBinary("")
	if err != nil {
		t.Fatal(err)
	}
	if err := a.RunControl("planted", 1, bin); err != nil {
		t.Fatal(err)
	}
}

func TestCountMatchingFilesJSONFieldIgnoresFilename(t *testing.T) {
	dir := t.TempDir()
	q := filepath.Join(dir, "queue")
	if err := os.MkdirAll(q, 0o755); err != nil {
		t.Fatal(err)
	}
	// Filename does not contain the id; nested JSON path does.
	if err := os.WriteFile(filepath.Join(q, "item.json"), []byte(`{"dagRun":{"id":"abc-1"}}`), 0o644); err != nil {
		t.Fatal(err)
	}
	// Filename contains the id; JSON path does not.
	if err := os.WriteFile(filepath.Join(q, "item_abc-1.json"), []byte(`{"dagRun":{"id":"other"}}`), 0o644); err != nil {
		t.Fatal(err)
	}
	got := countMatchingFiles(filepath.Join(q, "*.json"), "", "dagRun.id", "abc-1")
	if got != 1 {
		t.Fatalf("countMatchingFiles = %d, want 1", got)
	}
	// Bare key name still finds a nested id.
	if got := countMatchingFiles(filepath.Join(q, "*.json"), "", "id", "abc-1"); got != 1 {
		t.Fatalf("bare id countMatchingFiles = %d, want 1", got)
	}
}

func TestYAMLFileCountJSONFieldIgnoresFilename(t *testing.T) {
	a, err := LoadYAMLTarget("testdata/yaml/filematch/target.yaml")
	if err != nil {
		t.Fatal(err)
	}
	bin, _, err := a.ResolveBinary("")
	if err != nil {
		t.Fatal(err)
	}
	if err := a.RunControl("json-id", 1, bin); err != nil {
		t.Fatal(err)
	}
}

func TestLoadYAMLStepDelayReject(t *testing.T) {
	dir := t.TempDir()
	cfg := filepath.Join(dir, "bad-delay.yaml")
	body := `
name: bad-delay
binary:
  default: true
  extra: ["/bin/true"]
steps:
  - name: wait
    delay: "35"
  - name: live
    command: ["/bin/true"]
`
	if err := os.WriteFile(cfg, []byte(body), 0o644); err != nil {
		t.Fatal(err)
	}
	if _, err := LoadYAMLTarget(cfg); err == nil {
		t.Fatal("expected load error for delay without unit")
	}
}

func TestExpandClientProxyVars(t *testing.T) {
	got := expandTemplates("${client_port} ${client_proxy} ${client_addr_1} ${client_addrs}", map[string]string{
		"client_port":   "9",
		"client_proxy":  "127.0.0.1:10",
		"client_addr_1": "127.0.0.1:11",
		"client_addrs":  "127.0.0.1:10,127.0.0.1:11",
	})
	want := "9 127.0.0.1:10 127.0.0.1:11 127.0.0.1:10,127.0.0.1:11"
	if got != want {
		t.Fatalf("expandTemplates = %q, want %q", got, want)
	}
}

func TestClientPortRangeOverlap(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "overlap.yaml")
	body := []byte(`
name: overlap
binary:
  default: hold
topology:
  nodes: 2
  ports:
    base: 20000
    client_base: 20001
  client_via_proxy: true
  start: ["${binary}", "${data_dir}"]
`)
	if err := os.WriteFile(path, body, 0o644); err != nil {
		t.Fatal(err)
	}
	if _, err := LoadYAMLTarget(path); err == nil {
		t.Fatal("expected overlapping client_base to be rejected")
	}
}

func TestExpandTemplatesName(t *testing.T) {
	got := expandTemplates("${dir}/${name}.yaml", map[string]string{
		"dir":  "/tmp/t",
		"name": "ht",
	})
	if got != "/tmp/t/ht.yaml" {
		t.Fatalf("expandTemplates = %q", got)
	}
}

func TestYAMLStepDelay(t *testing.T) {
	dir := t.TempDir()
	cfg := filepath.Join(dir, "delay.yaml")
	marker := filepath.Join(dir, "after.txt")
	body := fmt.Sprintf(`
name: delay-step
binary:
  default: true
  extra: ["/bin/true"]
steps:
  - name: live
    command: ["/bin/sleep", "0.01"]
  - name: wait
    delay: 80ms
  - name: mark
    command: ["/bin/sh", "-c", "echo done > %s"]
    wait_exit: true
    timeout: 2s
check:
  command:
    command: ["/bin/cat", "%s"]
    as: out
  rules:
    - if: { out_contains: done }
      verdict: PASS
    - else: FAIL
`, marker, marker)
	if err := os.WriteFile(cfg, []byte(body), 0o644); err != nil {
		t.Fatal(err)
	}
	a, err := LoadYAMLTarget(cfg)
	if err != nil {
		t.Fatal(err)
	}
	bin, _, err := a.ResolveBinary("")
	if err != nil {
		t.Fatal(err)
	}
	trialDir := t.TempDir()
	at, err := a.Init(1, trialDir, bin)
	if err != nil {
		t.Fatal(err)
	}
	log, err := os.Create(filepath.Join(trialDir, "log"))
	if err != nil {
		t.Fatal(err)
	}
	defer log.Close()
	start := time.Now()
	cmd, err := a.Start(at, log)
	if err != nil {
		t.Fatal(err)
	}
	cmd.Wait()
	cr := a.CheckNamed(at, true, "delay")
	if cr.Verdict != "PASS" {
		t.Fatalf("verdict %s problems %v", cr.Verdict, cr.Problems)
	}
	if elapsed := time.Since(start); elapsed < 80*time.Millisecond {
		t.Fatalf("elapsed %v; step delay should have waited >= 80ms", elapsed)
	}
}

func TestStartArgsReuseOnEmptyRestart(t *testing.T) {
	a := &YAMLAdapter{cfg: yamlTarget{
		Args:    []string{"-data-dir", "${home}"},
		Restart: yamlRestart{},
	}}
	t0 := NewBaseTrial(1, t.TempDir(), "/bin/false", "demo")
	t0.Data()["addr"] = "127.0.0.1:1"
	t0.Data()["workload"] = false
	got := a.startArgs(t0)
	if len(got) != 2 || got[0] != "-data-dir" || got[1] != t0.Home() {
		t.Fatalf("startArgs without restart.args = %v", got)
	}
}

func mustRead(p string) string {
	b, _ := os.ReadFile(p)
	return string(b)
}

func TestWriteIsolateApplied(t *testing.T) {
	dir := t.TempDir()
	writeIsolateApplied(dir, map[string]any{
		"target":        "node_0",
		"direction":     "both",
		"links_cut":     4,
		"links_total":   6,
		"trigger_fired": true,
		"cut_time":      "2026-11-25T00:00:00Z",
	})
	b, err := os.ReadFile(filepath.Join(dir, "isolate_applied.json"))
	if err != nil {
		t.Fatal(err)
	}
	var doc isolateAppliedDoc
	if err := json.Unmarshal(b, &doc); err != nil {
		t.Fatal(err)
	}
	if doc.Target != "node_0" || doc.Direction != "both" || doc.LinksCut != 4 || doc.LinksTotal != 6 || !doc.TriggerFired {
		t.Fatalf("%+v", doc)
	}
	if _, err := os.Stat(filepath.Join(dir, ".isolate_applied.json.tmp")); !os.IsNotExist(err) {
		t.Fatalf("temp file left behind: %v", err)
	}
}

func TestWaitBeforeKillErrorReapsProcess(t *testing.T) {
	dir := t.TempDir()
	pidPath := filepath.Join(dir, "pid")
	missing := filepath.Join(dir, "never")
	body := fmt.Sprintf(`
name: reap
binary:
  default: sh
  extra: ["/bin/sh"]
args: ["-c", "echo $$ > '%s'; exec sleep 30"]
kill:
  at: file
  file:
    glob: %q
    contains: NEVER
    poll: 5ms
    timeout: 200ms
`, pidPath, missing)
	path := filepath.Join(dir, "target.yaml")
	if err := os.WriteFile(path, []byte(body), 0o644); err != nil {
		t.Fatal(err)
	}
	a, err := LoadYAMLTarget(path)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		b, err := os.ReadFile(pidPath)
		if err != nil {
			return
		}
		pid, err := strconv.Atoi(strings.TrimSpace(string(b)))
		if err != nil {
			return
		}
		if pidLive(pid) {
			_ = syscall.Kill(pid, syscall.SIGKILL)
		}
	})
	if _, err := runAdapterTrial(a, 1, "/bin/sh", true); err == nil {
		t.Fatal("expected wait kill error")
	}
	b, err := os.ReadFile(pidPath)
	if err != nil {
		t.Fatal(err)
	}
	pid, err := strconv.Atoi(strings.TrimSpace(string(b)))
	if err != nil {
		t.Fatal(err)
	}
	alive, zombie := inspectProc(pid)
	if alive || zombie {
		t.Fatalf("pid %d alive=%v zombie=%v", pid, alive, zombie)
	}
}

func TestStopTopologyCancelsPendingRestart(t *testing.T) {
	for i := 0; i < 8; i++ {
		stopCancelsRestart(t, time.Millisecond)
	}
	stopCancelsRestart(t, 300*time.Millisecond)
}

func stopCancelsRestart(t *testing.T, delay time.Duration) {
	t.Helper()
	y := &YAMLAdapter{}
	marker := filepath.Join(t.TempDir(), "restart.pid")
	cmd := exec.Command("/bin/sleep", "30")
	if err := cmd.Start(); err != nil {
		t.Fatal(err)
	}
	pid := cmd.Process.Pid
	done := make(chan struct{})
	node := &topologyNode{
		cmd:      cmd,
		PID:      pid,
		waitDone: done,
		args:     []string{"/bin/sh", "-c", fmt.Sprintf("echo $$ > %q; exec sleep 30", marker)},
	}
	rt := &topologyRuntime{Nodes: []*topologyNode{node}}
	go y.watchCmd(rt, node, cmd, done, pid)
	t.Cleanup(func() {
		rt.mu.Lock()
		c := node.cmd
		d := node.waitDone
		rt.mu.Unlock()
		if c != nil && c.Process != nil {
			_ = c.Process.Kill()
		}
		if d != nil {
			select {
			case <-d:
			case <-time.After(2 * time.Second):
			}
		}
		if b, err := os.ReadFile(marker); err == nil {
			if p, err := strconv.Atoi(strings.TrimSpace(string(b))); err == nil {
				_ = syscall.Kill(p, syscall.SIGKILL)
			}
		}
	})
	if got := y.killNodeLater(nil, rt, 0, delay, nil, 0); strings.HasPrefix(got, "error=") {
		t.Fatal(got)
	}
	y.stopTopology(rt)
	rt.mu.Lock()
	stoppedPID := node.PID
	pending := len(rt.restarts)
	rt.mu.Unlock()
	if pending != 0 {
		t.Fatalf("pending restarts %d", pending)
	}
	time.Sleep(delay + 200*time.Millisecond)
	rt.mu.Lock()
	laterPID := node.PID
	rt.mu.Unlock()
	if laterPID != stoppedPID {
		t.Fatalf("restart published after stop: pid %d -> %d", stoppedPID, laterPID)
	}
	if pidLive(laterPID) {
		t.Fatalf("pid %d still live", laterPID)
	}
	if b, err := os.ReadFile(marker); err == nil {
		p, err := strconv.Atoi(strings.TrimSpace(string(b)))
		if err != nil {
			t.Fatal(err)
		}
		alive, zombie := inspectProc(p)
		if alive || zombie {
			t.Fatalf("restart pid %d alive=%v zombie=%v", p, alive, zombie)
		}
	}
}

func TestQuickstartYAML(t *testing.T) {
	raw := quickstartExample(t)
	var doc yaml.Node
	if err := yaml.Unmarshal(raw, &doc); err != nil {
		t.Fatal(err)
	}
	if err := checkYAMLKeys(reflect.TypeOf(yamlTarget{}), &doc, "fuss.yaml"); err != nil {
		t.Fatal(err)
	}
	path := filepath.Join(t.TempDir(), "fuss.yaml")
	if err := os.WriteFile(path, raw, 0o644); err != nil {
		t.Fatal(err)
	}
	a, err := LoadYAMLTarget(path)
	if err != nil {
		t.Fatal(err)
	}
	topo := a.cfg.Topology
	if topo.Nodes != 3 || !topo.ClientViaProxy || !topo.Peers.ViaProxy || topo.ProxyMode != "per_node_owned" {
		t.Fatalf("topology %+v", topo)
	}
	if a.cfg.Nemesis.duration != 8*time.Second || a.cfg.Nemesis.interval != 2*time.Second || a.cfg.Nemesis.quiet != 2*time.Second {
		t.Fatalf("nemesis %+v", a.cfg.Nemesis)
	}
	got := make([]string, len(a.cfg.Nemesis.Actions))
	for i, act := range a.cfg.Nemesis.Actions {
		got[i] = fmt.Sprintf("%s target=%s mode=%s restart=%s", act.Type, act.Target, act.Mode, act.RestartDelay)
	}
	want := []string{
		"isolate_node target=random mode=blackhole restart=",
		"kill_node target=random mode= restart=1s",
		"heal_all target= mode= restart=",
	}
	if strings.Join(got, "\n") != strings.Join(want, "\n") {
		t.Fatalf("actions:\n%s", strings.Join(got, "\n"))
	}
	w := a.cfg.Workload
	if w.Driver != "http_kv" || w.Workers != 3 || w.Targets != "${client_addrs}" || w.timeout != 500*time.Millisecond {
		t.Fatalf("workload %+v timeout %s", w, w.timeout)
	}
	if w.Get.ValueFrom != "value" || strings.Join(w.Get.ErrorFrom, ",") != "error" || w.Put.Method != "PUT" {
		t.Fatalf("calls put=%+v get=%+v", w.Put, w.Get)
	}
	p := a.cfg.Properties
	if len(p.Always) != 2 || p.Always[0].Name != "porcupine" || p.Always[0].Porcupine.timeout != 8*time.Second || p.Always[1].Name != "set" {
		t.Fatalf("always %+v", p.Always)
	}
	if len(p.Eventually) != 1 || p.Eventually[0].Name != "eventually_available" || p.Eventually[0].Eventually.N != 1 {
		t.Fatalf("eventually %+v", p.Eventually)
	}
	if len(p.Sometimes) != 1 || p.Sometimes[0].Name != "fault_during_inflight" || !p.Sometimes[0].FaultDuringInflight.enabled() || p.Sometimes[0].MinHits != 1 {
		t.Fatalf("sometimes %+v", p.Sometimes)
	}

	bad := strings.Replace(string(raw), "n: 1", "n: 1, consecutive_ok: 5", 1)
	var badDoc yaml.Node
	if err := yaml.Unmarshal([]byte(bad), &badDoc); err != nil {
		t.Fatal(err)
	}
	if err := checkYAMLKeys(reflect.TypeOf(yamlTarget{}), &badDoc, "fuss.yaml"); err == nil || !strings.Contains(err.Error(), "consecutive_ok") {
		t.Fatalf("unknown key: %v", err)
	}
}

func quickstartExample(t *testing.T) []byte {
	t.Helper()
	body, err := os.ReadFile("docs/quickstart.md")
	if err != nil {
		t.Fatal(err)
	}
	const fence = "```yaml\n"
	rest := string(body)
	for {
		i := strings.Index(rest, fence)
		if i < 0 {
			t.Fatal("docs/quickstart.md has no fuss.yaml example")
		}
		rest = rest[i+len(fence):]
		j := strings.Index(rest, "\n```")
		if j < 0 {
			t.Fatal("docs/quickstart.md yaml fence is unclosed")
		}
		block := rest[:j]
		rest = rest[j:]
		if strings.Contains(block, "client_via_proxy:") {
			return []byte(block + "\n")
		}
	}
}

func checkYAMLKeys(t reflect.Type, n *yaml.Node, path string) error {
	if n == nil {
		return nil
	}
	if n.Kind == yaml.DocumentNode {
		if len(n.Content) != 1 {
			return fmt.Errorf("%s: document has %d roots", path, len(n.Content))
		}
		return checkYAMLKeys(t, n.Content[0], path)
	}
	if n.Kind == yaml.AliasNode {
		return checkYAMLKeys(t, n.Alias, path)
	}
	for t.Kind() == reflect.Pointer {
		t = t.Elem()
	}
	if n.Kind == yaml.ScalarNode && yamlUnmarshaler(t) {
		return nil
	}
	switch t.Kind() {
	case reflect.Struct:
		if n.Kind == yaml.ScalarNode && yamlUnmarshaler(t) {
			return nil
		}
		if n.Kind != yaml.MappingNode {
			return fmt.Errorf("%s: want a mapping for %s, got kind %d", path, t.Name(), n.Kind)
		}
		fields := yamlFieldTypes(t)
		for i := 0; i < len(n.Content); i += 2 {
			key := n.Content[i].Value
			ft, ok := fields[key]
			if !ok {
				return fmt.Errorf("%s: unknown key %q", path, key)
			}
			if err := checkYAMLKeys(ft, n.Content[i+1], path+"."+key); err != nil {
				return err
			}
		}
		return nil
	case reflect.Slice, reflect.Array:
		if n.Kind != yaml.SequenceNode {
			return fmt.Errorf("%s: want a sequence, got kind %d", path, n.Kind)
		}
		for i, c := range n.Content {
			if err := checkYAMLKeys(t.Elem(), c, fmt.Sprintf("%s[%d]", path, i)); err != nil {
				return err
			}
		}
		return nil
	case reflect.Map:
		if n.Kind != yaml.MappingNode {
			return fmt.Errorf("%s: want a mapping, got kind %d", path, n.Kind)
		}
		for i := 0; i < len(n.Content); i += 2 {
			if err := checkYAMLKeys(t.Elem(), n.Content[i+1], path+"."+n.Content[i].Value); err != nil {
				return err
			}
		}
		return nil
	default:
		if n.Kind != yaml.ScalarNode {
			return fmt.Errorf("%s: want a scalar, got kind %d", path, n.Kind)
		}
		return nil
	}
}

func TestCrashFSPowerCutScenariosLoad(t *testing.T) {
	for _, path := range []string{
		"examples/rqlite/rqlite-powercut-crashfs-leader.yaml",
		"examples/rqlite/rqlite-powercut-crashfs-all.yaml",
		"examples/openbao/openbao-powercut-leader.yaml",
		"examples/openbao/openbao-powercut-all.yaml",
	} {
		t.Run(path, func(t *testing.T) {
			a, err := LoadYAMLTarget(path)
			if err != nil {
				t.Fatal(err)
			}
			topo := a.cfg.Topology
			if topo.Nodes != 3 || !topo.CrashFS || topo.CrashFSIOMode != "write_through" {
				t.Fatalf("topology crashfs %+v", topo)
			}
			w := a.cfg.Workload
			if w.Driver != "exec_op" || w.Keyspace != 5 {
				t.Fatalf("workload driver %s keyspace %d", w.Driver, w.Keyspace)
			}
			if nemesisFireCount(a.cfg.Nemesis.duration, a.cfg.Nemesis.interval) != 2 {
				t.Fatalf("fires duration %s interval %s", a.cfg.Nemesis.duration, a.cfg.Nemesis.interval)
			}
			if len(a.cfg.Nemesis.Actions) == 0 {
				t.Fatal("no nemesis actions")
			}
			for _, act := range a.cfg.Nemesis.Actions {
				if act.Type != "power_cut" || !act.TornWrites || act.SectorSize != 4096 {
					t.Fatalf("action %+v", act)
				}
			}
			switch a.cfg.Name {
			case "rqlite-powercut-crashfs-leader":
				if a.cfg.Env["RQLITE_RAFT_SNAP"] != "64" || a.cfg.Env["RQLITE_RAFT_SNAP_INT"] != "2s" {
					t.Fatalf("env %+v", a.cfg.Env)
				}
				if len(a.cfg.Nemesis.Actions) != 2 || a.cfg.Nemesis.Actions[0].Target != "leader" || a.cfg.Nemesis.Actions[1].Target != "random" {
					t.Fatalf("actions %+v", a.cfg.Nemesis.Actions)
				}
			case "rqlite-powercut-crashfs-all":
				if a.cfg.Env["RQLITE_RAFT_SNAP"] != "64" || a.cfg.Nemesis.Actions[0].Scope != "all" {
					t.Fatalf("env %+v action %+v", a.cfg.Env, a.cfg.Nemesis.Actions[0])
				}
			case "openbao-powercut-leader":
				if a.cfg.Env["OPENBAO_SEAL_KEY_FILE"] != "${dir}/seal/static.key" || a.cfg.Env["OPENBAO_RAFT_TUNED"] != "1" {
					t.Fatalf("env %+v", a.cfg.Env)
				}
				if a.cfg.Nemesis.Actions[0].Target != "leader" || a.cfg.Nemesis.Actions[0].NodeFile != "${dir}/leader_node" {
					t.Fatalf("action %+v", a.cfg.Nemesis.Actions[0])
				}
				if !strings.Contains(strings.Join(topo.Start, " "), "examples/openbao/start-node.sh") {
					t.Fatalf("start %v", topo.Start)
				}
			case "openbao-powercut-all":
				if a.cfg.Env["OPENBAO_RAFT_TUNED"] != "1" || a.cfg.Nemesis.Actions[0].Scope != "all" {
					t.Fatalf("env %+v action %+v", a.cfg.Env, a.cfg.Nemesis.Actions[0])
				}
			default:
				t.Fatalf("name %s", a.cfg.Name)
			}
		})
	}
}

func yamlFieldTypes(t reflect.Type) map[string]reflect.Type {
	out := map[string]reflect.Type{}
	for i := 0; i < t.NumField(); i++ {
		f := t.Field(i)
		if f.PkgPath != "" && !f.Anonymous {
			continue
		}
		tag := f.Tag.Get("yaml")
		if tag == "" || tag == "-" {
			continue
		}
		name, opt, _ := strings.Cut(tag, ",")
		if name == "" && strings.Contains(opt, "inline") {
			for k, v := range yamlFieldTypes(derefType(f.Type)) {
				out[k] = v
			}
			continue
		}
		if name == "" || name == "-" {
			continue
		}
		out[name] = f.Type
	}
	return out
}

func derefType(t reflect.Type) reflect.Type {
	for t.Kind() == reflect.Pointer {
		t = t.Elem()
	}
	return t
}

func yamlUnmarshaler(t reflect.Type) bool {
	u := reflect.TypeOf((*yaml.Unmarshaler)(nil)).Elem()
	return t.Implements(u) || reflect.PointerTo(t).Implements(u)
}

func TestVaultS3YAMLLoads(t *testing.T) {
	for _, tc := range []struct {
		path, name, dataDir, metaDir string
	}{
		{"examples/vaults3/vaults3-powercut.yaml", "vaults3-powercut", "${data_dir}/data", "${data_dir}/metadata"},
		{"examples/vaults3/vaults3-ab-meta.yaml", "vaults3-ab-meta", "${dir}/plain/data", "${data_dir}/metadata"},
		{"examples/vaults3/vaults3-ab-data.yaml", "vaults3-ab-data", "${data_dir}/data", "${dir}/plain/metadata"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			a, err := LoadYAMLTarget(tc.path)
			if err != nil {
				t.Fatal(err)
			}
			if a.cfg.Name != tc.name || len(a.cfg.KnownBugs) != 0 {
				t.Fatalf("name %q known_bugs %d", a.cfg.Name, len(a.cfg.KnownBugs))
			}
			if a.cfg.Env["VAULTS3_DATA_DIR"] != tc.dataDir || a.cfg.Env["VAULTS3_METADATA_DIR"] != tc.metaDir {
				t.Fatalf("dirs data=%q meta=%q", a.cfg.Env["VAULTS3_DATA_DIR"], a.cfg.Env["VAULTS3_METADATA_DIR"])
			}
			topo := a.cfg.Topology
			if topo.Nodes != 1 || !topo.CrashFS || topo.CrashFSIOMode != "write_through" || !topo.ClientViaProxy {
				t.Fatalf("topology %+v", topo)
			}
			start := strings.Join(topo.Start, " ")
			if !strings.Contains(start, "examples/vaults3/start.sh") || !strings.Contains(start, "${binary}") {
				t.Fatalf("start %v", topo.Start)
			}
			put := strings.Join(a.cfg.Workload.Exec.Put, " ")
			get := strings.Join(a.cfg.Workload.Exec.Get, " ")
			if !strings.Contains(put, "examples/vaults3/bin/s3op") || !strings.Contains(get, "examples/vaults3/bin/s3op") {
				t.Fatalf("put %v get %v", a.cfg.Workload.Exec.Put, a.cfg.Workload.Exec.Get)
			}
			if a.cfg.Workload.Driver != "exec_op" {
				t.Fatalf("driver %s", a.cfg.Workload.Driver)
			}
		})
	}
}

func TestVersityGWYAMLLoads(t *testing.T) {
	for _, tc := range []struct {
		path, name, putOp, getOp, readySubstr string
	}{
		{"examples/versitygw/versitygw-probe-a.yaml", "versitygw-probe-a", "put-new", "get-new", "curl"},
		{"examples/versitygw/versitygw-probe-b.yaml", "versitygw-probe-b", "put-preexisting", "get-preexisting", "examples/versitygw/scripts/ready-preexisting.sh"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			a, err := LoadYAMLTarget(tc.path)
			if err != nil {
				t.Fatal(err)
			}
			if a.cfg.Name != tc.name || len(a.cfg.KnownBugs) != 0 {
				t.Fatalf("name %q known_bugs %d", a.cfg.Name, len(a.cfg.KnownBugs))
			}
			if a.cfg.Env["VGW_FSYNC"] != "true" {
				t.Fatalf("VGW_FSYNC = %q, want true", a.cfg.Env["VGW_FSYNC"])
			}
			topo := a.cfg.Topology
			if topo.Nodes != 1 || !topo.CrashFS || topo.CrashFSIOMode != "write_through" || !topo.ClientViaProxy {
				t.Fatalf("topology %+v", topo)
			}
			start := strings.Join(topo.Start, " ")
			if !strings.Contains(start, "examples/versitygw/scripts/start-versitygw.sh") || !strings.Contains(start, "${binary}") {
				t.Fatalf("start %v", topo.Start)
			}
			ready := strings.Join(topo.Ready.Command, " ")
			if !strings.Contains(ready, tc.readySubstr) || topo.Ready.Contains != "OK" {
				t.Fatalf("ready %+v", topo.Ready)
			}
			put := strings.Join(a.cfg.Workload.Exec.Put, " ")
			get := strings.Join(a.cfg.Workload.Exec.Get, " ")
			if !strings.Contains(put, "examples/versitygw/bin/s3op "+tc.putOp) || !strings.Contains(get, "examples/versitygw/bin/s3op "+tc.getOp) {
				t.Fatalf("put %v get %v", a.cfg.Workload.Exec.Put, a.cfg.Workload.Exec.Get)
			}
			if a.cfg.Workload.Driver != "exec_op" {
				t.Fatalf("driver %s", a.cfg.Workload.Driver)
			}
		})
	}
}

func TestImmuDBYAMLLoads(t *testing.T) {
	for _, tc := range []struct {
		path, name, putOp, getOp string
	}{
		{"examples/immudb/immudb-probe-a.yaml", "immudb-probe-a", "put-newdb", "get-newdb"},
		{"examples/immudb/immudb-probe-b.yaml", "immudb-probe-b", "put-default", "get-default"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			a, err := LoadYAMLTarget(tc.path)
			if err != nil {
				t.Fatal(err)
			}
			if a.cfg.Name != tc.name || len(a.cfg.KnownBugs) != 0 {
				t.Fatalf("name %q known_bugs %d", a.cfg.Name, len(a.cfg.KnownBugs))
			}
			topo := a.cfg.Topology
			if topo.Nodes != 1 || !topo.CrashFS || topo.CrashFSIOMode != "write_through" || !topo.ClientViaProxy {
				t.Fatalf("topology %+v", topo)
			}
			start := strings.Join(topo.Start, " ")
			if !strings.Contains(start, "examples/immudb/scripts/start-immudb.sh") || !strings.Contains(start, "${binary}") {
				t.Fatalf("start %v", topo.Start)
			}
			ready := strings.Join(topo.Ready.Command, " ")
			if !strings.Contains(ready, "examples/immudb/scripts/ready-immudb.sh") || !strings.Contains(ready, "examples/immudb/bin/immuop") || topo.Ready.Contains != "OK" {
				t.Fatalf("ready %+v", topo.Ready)
			}
			put := strings.Join(a.cfg.Workload.Exec.Put, " ")
			get := strings.Join(a.cfg.Workload.Exec.Get, " ")
			if !strings.Contains(put, "examples/immudb/bin/immuop "+tc.putOp) || !strings.Contains(get, "examples/immudb/bin/immuop "+tc.getOp) {
				t.Fatalf("put %v get %v", a.cfg.Workload.Exec.Put, a.cfg.Workload.Exec.Get)
			}
			if a.cfg.Workload.Driver != "exec_op" {
				t.Fatalf("driver %s", a.cfg.Workload.Driver)
			}
		})
	}
}

func TestWoodpeckerYAMLLoads(t *testing.T) {
	for _, tc := range []struct {
		path, name, action string
	}{
		{"examples/woodpecker/woodpecker-server-kill-orphan.yaml", "woodpecker-server-kill-orphan", "kill_node"},
		{"examples/woodpecker/woodpecker-grpc-partition.yaml", "woodpecker-grpc-partition", "cut_link"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			a, err := LoadYAMLTarget(tc.path)
			if err != nil {
				t.Fatal(err)
			}
			if a.cfg.Name != tc.name || len(a.cfg.KnownBugs) != 0 {
				t.Fatalf("name %q known_bugs %d", a.cfg.Name, len(a.cfg.KnownBugs))
			}
			topo := a.cfg.Topology
			if !topo.isRoleBased() || len(topo.Roles) != 3 || topo.CrashFS || !topo.peerProxiesEnabled() || topo.ProxyMode != "per_pair" {
				t.Fatalf("topology %+v", topo)
			}
			forge, server, agent := topo.Roles[0], topo.Roles[1], topo.Roles[2]
			if forge.Name != "forge" || !forge.Sidecar || forge.Binary != "${MOCKFORGE_BIN}" {
				t.Fatalf("forge role %+v", forge)
			}
			if server.Name != "server" || server.Sidecar || server.Binary != "${WOODPECKER_SERVER_BIN}" || server.ClientViaProxy || !server.Ports.hasClientBase() {
				t.Fatalf("server role %+v", server)
			}
			if server.Env["WOODPECKER_GITEA_URL"] != "http://${addr_forge}" {
				t.Fatalf("server WOODPECKER_GITEA_URL = %q", server.Env["WOODPECKER_GITEA_URL"])
			}
			if !strings.Contains(strings.Join(server.Ready.Command, " "), "examples/woodpecker/scripts/ready-server.sh") {
				t.Fatalf("server ready %+v", server.Ready)
			}
			if agent.Name != "agent" || agent.Sidecar || agent.Binary != "${WOODPECKER_AGENT_BIN}" || agent.Env["WOODPECKER_SERVER"] != "${peer_proxy_to_server}" {
				t.Fatalf("agent role %+v", agent)
			}
			w := a.cfg.Workload
			if w.Driver != "exec_op" || w.Targets != "${client_addr_server}" || !strings.Contains(strings.Join(w.Exec.Put, " "), "examples/woodpecker/scripts/trigger-op.sh") {
				t.Fatalf("workload %+v", w)
			}
			if a.cfg.Check.Kind != "invariants" || !strings.Contains(strings.Join(a.cfg.Check.Command.Command, " "), "examples/woodpecker/scripts/check-invariants.sh") {
				t.Fatalf("check %+v", a.cfg.Check)
			}
			foundAction := false
			for _, act := range a.cfg.Nemesis.Actions {
				if act.Type != tc.action {
					continue
				}
				foundAction = true
				if tc.action == "kill_node" && act.Target != "server" {
					t.Fatalf("kill_node target = %q, want server", act.Target)
				}
				if tc.action == "cut_link" && (act.From != "agent" || act.To != "server") {
					t.Fatalf("cut_link endpoints = %q -> %q, want agent -> server", act.From, act.To)
				}
			}
			if !foundAction {
				t.Fatalf("nemesis actions %+v missing %q", a.cfg.Nemesis.Actions, tc.action)
			}
		})
	}
}

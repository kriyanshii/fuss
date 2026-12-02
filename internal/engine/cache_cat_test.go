package engine

import (
	"slices"
	"testing"
	"time"
)

func TestCacheCatScenario(t *testing.T) {
	y, err := LoadYAMLTarget("examples/cache-cat/cache-cat.yaml")
	if err != nil {
		t.Fatal(err)
	}
	cfg := y.cfg
	topo := cfg.Topology
	if cfg.Name != "cache-cat" || cfg.Binary.Default != "cache-cat" ||
		topo.Nodes != 3 || !topo.ClientViaProxy || topo.Peers.ViaProxy ||
		!slices.Equal(topo.Ports.Names, []string{"raft"}) {
		t.Fatalf("unexpected cache-cat topology: %+v", topo)
	}
	vars := map[string]string{"i": "1", "dir": "/trial", "data_dir": "/trial/node1", "binary": "/bin/cache-cat"}
	setNodePortVars(vars, 9001, map[string][]int{"raft": {9100, 9101, 9102}}, 1)
	proxies := []string{"127.0.0.1:9300", "127.0.0.1:9301", "127.0.0.1:9302"}
	y.addClientVars(vars, []int{9200, 9201, 9202}, proxies, 1)
	wantStart := []string{"/bin/sh", "examples/cache-cat/start-node.sh", "1", "/trial", "/trial/node1", "/bin/cache-cat", "9101", "9201", "9100"}
	if got := y.expandSlice(topo.Start, vars); !slices.Equal(got, wantStart) {
		t.Fatalf("start = %v, want %v", got, wantStart)
	}
	wantReady := append([]string{"/bin/sh", "examples/cache-cat/kv-op.sh", "ready", proxies[1], "/trial", "1"}, proxies...)
	if got := y.expandSlice(topo.Ready.Command, vars); !slices.Equal(got, wantReady) || topo.Ready.Contains != "READY" {
		t.Fatalf("ready = %v, want %v", got, wantReady)
	}
	n := cfg.Nemesis
	if n.warmup != 4*time.Second || n.duration != 30*time.Second || n.interval != 3*time.Second ||
		n.quiet != 6*time.Second || len(n.Actions) != 3 {
		t.Fatalf("unexpected nemesis: %+v", n)
	}
	pause, kill, heal := n.Actions[0], n.Actions[1], n.Actions[2]
	if pause.Type != "pause_node" || pause.Weight != 4 || pause.pauseFor != 3*time.Second ||
		kill.Type != "kill_node" || kill.restartDelay != 2*time.Second || heal.Type != "heal_all" {
		t.Fatalf("unexpected actions: %+v", n.Actions)
	}
	w := cfg.Workload
	if w.Driver != "exec_op" || w.Targets != "${client_addrs}" || w.timeout != 2*time.Second ||
		!slices.Equal(w.Exec.Put, []string{"/bin/sh", "examples/cache-cat/kv-op.sh", "set", "${target}", "${key}", "${value}"}) ||
		!slices.Equal(w.Exec.Get, []string{"/bin/sh", "examples/cache-cat/kv-op.sh", "get", "${target}", "${key}"}) {
		t.Fatalf("unexpected workload: %+v", w)
	}
	p := cfg.Properties
	if len(p.Always) != 2 || p.Always[0].Porcupine == nil || p.Always[0].Porcupine.Timeout != "20s" ||
		p.Always[1].Set == nil || len(p.Eventually) != 1 || p.Eventually[0].Eventually == nil ||
		*p.Eventually[0].Eventually != (yamlEventuallyCheck{MinOK: 5}) || len(p.Sometimes) != 4 {
		t.Fatalf("unexpected properties: %+v", p)
	}
}

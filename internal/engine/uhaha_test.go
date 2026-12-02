package engine

import (
	"slices"
	"testing"
	"time"
)

func TestUhahaScenario(t *testing.T) {
	y, err := LoadYAMLTarget("examples/uhaha/uhaha.yaml")
	if err != nil {
		t.Fatal(err)
	}
	cfg := y.cfg
	topo := cfg.Topology
	if cfg.Name != "uhaha" || cfg.Binary.Default != "uhaha-kvdb" ||
		topo.Nodes != 3 || topo.ProxyMode != "per_node_owned" || !topo.Peers.ViaProxy ||
		topo.ClientViaProxy || topo.Peers.PortName != "" {
		t.Fatalf("unexpected shared-port topology: %+v", topo)
	}
	proxies := []string{"127.0.0.1:9010", "127.0.0.1:9011", "127.0.0.1:9012"}
	vars := map[string]string{"i": "1", "dir": "/trial", "data_dir": "/trial/node1", "port": "9021", "binary": "/bin/kvdb"}
	y.addPeerVars(vars, make([][]string, 3), proxies, 1)
	start := y.expandSlice(topo.Start, vars)
	wantStart := []string{"/bin/sh", "examples/uhaha/start-node.sh", "1", "/trial", "/trial/node1", "/bin/kvdb", "9021", proxies[1], proxies[0]}
	if !slices.Equal(start, wantStart) {
		t.Fatalf("start = %v, want %v", start, wantStart)
	}
	ready := y.expandSlice(topo.Ready.Command, vars)
	wantReady := append([]string{"/bin/sh", "examples/uhaha/kv-op.sh", "ready", proxies[1], "/trial", "1"}, proxies...)
	if !slices.Equal(ready, wantReady) || topo.Ready.Contains != "READY" {
		t.Fatalf("ready = %v, want %v", ready, wantReady)
	}
	w := cfg.Workload
	trialVars := clientTrialVars(&topologyRuntime{NodeProxies: proxies})
	targets := splitTargets(expandWorkload(w.Targets, trialVars))
	if w.Driver != "exec_op" || w.Workers != 3 || w.Rate != 15 || w.Keyspace != 3 ||
		w.timeout != 2*time.Second || !slices.Equal(targets, proxies) ||
		!slices.Equal(w.Exec.Put, []string{"/bin/sh", "examples/uhaha/kv-op.sh", "set", "${target}", "${key}", "${value}"}) ||
		!slices.Equal(w.Exec.Get, []string{"/bin/sh", "examples/uhaha/kv-op.sh", "get", "${target}", "${key}"}) {
		t.Fatalf("unexpected workload %+v with targets %v", w, targets)
	}
	p := cfg.Properties
	if len(p.Always) != 2 || p.Always[0].Porcupine == nil || p.Always[0].Porcupine.Timeout != "20s" ||
		p.Always[1].Set == nil || len(p.Eventually) != 1 || p.Eventually[0].Eventually == nil ||
		*p.Eventually[0].Eventually != (yamlEventuallyCheck{MinOK: 5}) || len(p.Sometimes) != 5 {
		t.Fatalf("unexpected properties: %+v", p)
	}
}

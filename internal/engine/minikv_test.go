package engine

import (
	"slices"
	"strings"
	"testing"
	"time"
)

func TestMinikvYAMLLoads(t *testing.T) {
	y, err := LoadYAMLTarget("examples/minikv/minikv.yaml")
	if err != nil {
		t.Fatal(err)
	}
	cfg := y.cfg
	topo := cfg.Topology
	if cfg.Name != "minikv" || cfg.Binary.Default != "minikv-coord" ||
		topo.Nodes != 3 || !topo.ClientViaProxy || !topo.Peers.ViaProxy ||
		topo.ProxyMode != "per_node_owned" || topo.Peers.PortName != "raft" ||
		!slices.Equal(topo.Ports.Names, []string{"raft", "volume"}) {
		t.Fatalf("unexpected topology: %+v", topo)
	}
	vars := map[string]string{"i": "1", "dir": "/trial", "data_dir": "/trial/node1", "binary": "/bin/minikv-coord"}
	setNodePortVars(vars, 9101, map[string][]int{"raft": {9200, 9201, 9202}, "volume": {9300, 9301, 9302}}, 1)
	peers := "127.0.0.1:9500,127.0.0.1:9502"
	y.addPeerVars(vars, [][]string{nil, {"127.0.0.1:9500", "", "127.0.0.1:9502"}, nil}, nil, 1)
	clients := []string{"127.0.0.1:9600", "127.0.0.1:9601", "127.0.0.1:9602"}
	y.addClientVars(vars, []int{9400, 9401, 9402}, clients, 1)
	wantStart := append([]string{"/bin/sh", "examples/minikv/start-node.sh", "1", "/trial", "/trial/node1",
		"/bin/minikv-coord", "9201", "9401", peers, "9101", "9301"}, clients...)
	if got := y.expandSlice(topo.Start, vars); !slices.Equal(got, wantStart) {
		t.Fatalf("start = %v, want %v", got, wantStart)
	}
	ready := y.expandSlice(topo.Ready.Command, vars)
	if len(ready) != 5 || ready[4] != clients[1] || topo.Ready.Contains != "READY" ||
		!strings.Contains(ready[2], "/health/ready") || !strings.Contains(ready[2], "/s3/fuss/readiness") {
		t.Fatalf("unexpected readiness command: %v", ready)
	}
	w := cfg.Workload
	const endpoint = "http://${target}/s3/fuss/${key}"
	if w.Driver != "http_kv" || w.Workers != 3 || w.Rate != 15 || w.Keyspace != 3 ||
		w.timeout != 2*time.Second || w.Targets != "${client_addrs}" ||
		w.Put.Method != "PUT" || w.Put.URL != endpoint || w.Put.Body != "${value}" ||
		w.Get.Method != "GET" || w.Get.URL != endpoint || w.Get.ValueFrom != "" {
		t.Fatalf("unexpected workload: %+v", w)
	}
	n := cfg.Nemesis
	if n.warmup != 4*time.Second || n.duration != 25*time.Second || n.interval != 3*time.Second ||
		n.quiet != 6*time.Second || len(n.Actions) != 6 ||
		n.Actions[3].restartDelay != 2*time.Second || n.Actions[4].pauseFor != 3*time.Second {
		t.Fatalf("unexpected nemesis: %+v", n)
	}
	p := cfg.Properties
	if len(p.Always) != 2 || p.Always[0].Porcupine == nil || p.Always[0].Porcupine.Timeout != "20s" ||
		p.Always[1].Set == nil || len(p.Eventually) != 1 || p.Eventually[0].Eventually == nil ||
		*p.Eventually[0].Eventually != (yamlEventuallyCheck{N: 3}) || len(p.Sometimes) != 5 {
		t.Fatalf("unexpected properties: %+v", p)
	}
}

package engine

import (
	"slices"
	"strconv"
	"testing"
	"time"
)

func TestNomadVarsYAMLLoads(t *testing.T) {
	y, err := LoadYAMLTarget("examples/nomad-vars/nomad-vars.yaml")
	if err != nil {
		t.Fatal(err)
	}
	topo := y.cfg.Topology
	if y.Name() != "nomad-vars" || y.cfg.Binary.Default != "nomad" ||
		topo.Nodes != 3 || !topo.ClientViaProxy || !topo.Peers.ViaProxy ||
		topo.Peers.PortName != "rpc" || topo.ProxyMode != "per_node_owned" ||
		!slices.Equal(topo.Ports.Names, []string{"rpc", "serf"}) {
		t.Fatalf("unexpected Nomad topology %+v", topo)
	}

	namedPorts := map[string][]int{"rpc": {21000, 21001, 21002}, "serf": {21100, 21101, 21102}}
	rpcProxies := []string{"127.0.0.1:31000", "127.0.0.1:31001", "127.0.0.1:31002"}
	httpPorts := []int{21200, 21201, 21202}
	httpProxies := []string{"127.0.0.1:31200", "127.0.0.1:31201", "127.0.0.1:31202"}
	trial := NewBaseTrial(1, t.TempDir(), "/example/nomad", "nomad")
	for i := range topo.Nodes {
		vars := y.vars(trial, "")
		node := strconv.Itoa(i)
		vars["i"] = node
		vars["data_dir"] = expandTemplates(topo.DataDir, vars)
		setNodePortVars(vars, 20000+i, namedPorts, i)
		y.addPeerVars(vars, make([][]string, topo.Nodes), rpcProxies, i)
		y.addClientVars(vars, httpPorts, httpProxies, i)

		wantStart := []string{
			"/bin/sh", "examples/nomad-vars/start-node.sh", node, vars["data_dir"], trial.BinaryPath(),
			strconv.Itoa(namedPorts["rpc"][i]), strconv.Itoa(namedPorts["serf"][i]), strconv.Itoa(httpPorts[i]),
			rpcProxies[i], httpProxies[i], "21100", "21101", "21102",
		}
		if got := y.expandSlice(topo.Start, vars); !slices.Equal(got, wantStart) {
			t.Errorf("node %d launcher args = %q, want %q", i, got, wantStart)
		}
		ready := y.expandSlice(topo.Ready.Command, vars)
		wantReady := append([]string{httpProxies[i]}, rpcProxies...)
		if len(ready) != 8 || !slices.Equal(ready[4:], wantReady) || topo.Ready.Contains != "READY" {
			t.Errorf("node %d readiness command = %q", i, ready)
		}
	}

	work := y.cfg.Workload
	const url = "http://${target}/v1/var/fuss/${key}"
	if work.Driver != "http_kv" || work.Workers != 4 || work.Rate != 20 || work.Keyspace != 3 ||
		work.timeout != 2*time.Second || work.Targets != "${client_addrs}" ||
		work.Put.Method != "PUT" || work.Put.URL != url || work.Put.Headers["Content-Type"] != "application/json" ||
		work.Put.Body != `{"Path":"fuss/${key}","Items":{"v":"${value}"}}` ||
		work.Get.Method != "GET" || work.Get.URL != url || work.Get.ValueFrom != "Items.v" {
		t.Fatalf("unexpected Nomad workload %+v", work)
	}

	nemesis := y.cfg.Nemesis
	if nemesis.warmup != 4*time.Second || nemesis.duration != 25*time.Second ||
		nemesis.interval != 3*time.Second || nemesis.quiet != 6*time.Second || len(nemesis.Actions) != 6 {
		t.Fatalf("unexpected Nomad nemesis %+v", nemesis)
	}
	actions := nemesis.Actions
	if actions[0].Type != "cut_link" || actions[0].Mode != "blackhole" || actions[0].Direction != "both" ||
		actions[1].Type != "cut_link" || actions[1].Mode != "blackhole" || actions[1].Direction != "outbound" ||
		actions[2].Type != "isolate_node" || actions[2].Mode != "blackhole" ||
		actions[3].Type != "kill_node" || actions[3].restartDelay != 2*time.Second ||
		actions[4].Type != "pause_node" || actions[4].pauseFor != 2*time.Second || actions[5].Type != "heal_all" {
		t.Fatalf("unexpected Nomad actions %+v", actions)
	}

	props := y.cfg.Properties
	if len(props.Always) != 2 || props.Always[0].Porcupine == nil || props.Always[1].Set == nil ||
		len(props.Eventually) != 1 || props.Eventually[0].Eventually == nil || props.Eventually[0].Eventually.N != 5 {
		t.Fatalf("unexpected Nomad checks %+v", props)
	}
	var sometimes []string
	for _, prop := range props.Sometimes {
		sometimes = append(sometimes, prop.Name)
	}
	if !slices.Equal(sometimes, []string{
		"fault_during_inflight", "info_ops_observed", "fault_action_fired_cut_link",
		"fault_action_fired_isolate_node", "fault_action_fired_kill_node",
	}) {
		t.Fatalf("unexpected Nomad observations %v", sometimes)
	}
}

func TestIndexedNamedPortsPreserveExplicitNames(t *testing.T) {
	vars := make(map[string]string)
	setNodePortVars(vars, 20000, map[string][]int{
		"serf": {21000, 21001}, "serf_0": {22000, 22001},
	}, 0)
	got := expandTemplates("${port_serf} ${port_serf_0} ${port_serf_1} ${port_serf_0_1}", vars)
	if got != "21000 22000 21001 22001" {
		t.Fatalf("expanded ports = %q", got)
	}
}

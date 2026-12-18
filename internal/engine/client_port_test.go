package engine

import (
	"context"
	"fmt"
	"net"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"testing"
)

func TestClientBaseWithoutProxyAllocatesDistinctPorts(t *testing.T) {
	dir := t.TempDir()
	cfgPath := filepath.Join(dir, "direct-client-port.yaml")
	cfg := `
name: direct-client-port
binary:
  default: /bin/sh
topology:
  nodes: 2
  client_via_proxy: false
  ports:
    base: 0
    client_base: 0
  start:
    - /bin/sh
    - -c
    - 'printf "%s|%s|%s|%s|%s|%s\n" "${port}" "${client_port}" "${client_addr_0}" "${client_addr_1}" "${client_addrs}" "${client_proxy}" > "${data_dir}/vars.txt"; exec sleep 30'
  ready:
    file: "${data_dir}/vars.txt"
    timeout: 5s
  stop_grace: 200ms
`
	if err := os.WriteFile(cfgPath, []byte(cfg), 0o644); err != nil {
		t.Fatal(err)
	}
	a, err := LoadYAMLTarget(cfgPath)
	if err != nil {
		t.Fatalf("LoadYAMLTarget: %v", err)
	}
	if !a.cfg.Topology.Ports.hasClientBase() || a.cfg.Topology.Ports.clientBase() != 0 {
		t.Fatalf("ports = %+v, want client_base explicitly set to 0", a.cfg.Topology.Ports)
	}
	if a.cfg.Topology.ClientViaProxy {
		t.Fatal("expected ClientViaProxy false")
	}

	tr, err := a.Init(1, t.TempDir(), "/bin/sh")
	if err != nil {
		t.Fatalf("Init: %v", err)
	}
	base := tr.(*BaseTrial)
	logFile, err := os.Create(filepath.Join(base.Dir(), "trial.log"))
	if err != nil {
		t.Fatal(err)
	}
	defer logFile.Close()

	hold, err := a.startTopology(base, logFile)
	if err != nil {
		t.Fatalf("startTopology: %v", err)
	}
	defer func() {
		if hold != nil && hold.Process != nil {
			_ = hold.Process.Kill()
			_, _ = hold.Process.Wait()
		}
		if rt, ok := base.Data()["topology"].(*topologyRuntime); ok && rt != nil {
			_ = a.stopTopology(rt)
		}
	}()

	rt := base.Data()["topology"].(*topologyRuntime)
	if !rt.AllReady {
		t.Fatal("expected all nodes ready")
	}
	if len(rt.ClientLinks) != 0 || len(rt.ClientProxies) != 0 {
		t.Fatalf("expected no client proxies when client_via_proxy=false; links=%d proxies=%v", len(rt.ClientLinks), rt.ClientProxies)
	}
	if len(rt.ClientPorts) != 2 {
		t.Fatalf("ClientPorts = %v, want 2 ports", rt.ClientPorts)
	}

	ev := rt.evidence()
	if len(ev) != 2 {
		t.Fatalf("evidence len = %d, want 2", len(ev))
	}
	seenPorts := map[int]string{}
	wantAddrs := make([]string, 2)
	for i, n := range ev {
		if n.Port <= 0 {
			t.Fatalf("node %d Port = %d, want > 0", i, n.Port)
		}
		if prev, dup := seenPorts[n.Port]; dup {
			t.Fatalf("node %d peer port %d collides with %s", i, n.Port, prev)
		}
		seenPorts[n.Port] = fmt.Sprintf("node_%d.port", i)

		cp := rt.ClientPorts[i]
		if cp <= 0 {
			t.Fatalf("node %d client_port = %d, want > 0", i, cp)
		}
		if prev, dup := seenPorts[cp]; dup {
			t.Fatalf("node %d client_port %d collides with %s", i, cp, prev)
		}
		seenPorts[cp] = fmt.Sprintf("node_%d.client_port", i)

		wantClientAddr := net.JoinHostPort("127.0.0.1", strconv.Itoa(cp))
		wantPeerAddr := net.JoinHostPort("127.0.0.1", strconv.Itoa(n.Port))
		wantAddrs[i] = wantClientAddr
		if n.ClientAddr != wantClientAddr {
			t.Fatalf("node %d ClientAddr = %q, want %q", i, n.ClientAddr, wantClientAddr)
		}
		if n.ClientAddr == n.PeerAddr || n.PeerAddr != wantPeerAddr {
			t.Fatalf("node %d ClientAddr=%q PeerAddr=%q, want distinct", i, n.ClientAddr, n.PeerAddr)
		}
		if n.ClientProxyAddr != "" {
			t.Fatalf("node %d ClientProxyAddr = %q, want empty", i, n.ClientProxyAddr)
		}
	}

	wantJoined := strings.Join(wantAddrs, ",")
	for i, n := range ev {
		raw, err := os.ReadFile(filepath.Join(n.DataDir, "vars.txt"))
		if err != nil {
			t.Fatalf("read node %d vars.txt: %v", i, err)
		}
		parts := strings.Split(strings.TrimSpace(string(raw)), "|")
		if len(parts) != 6 {
			t.Fatalf("node %d vars.txt = %q, want 6 fields", i, string(raw))
		}
		if parts[0] != strconv.Itoa(n.Port) {
			t.Fatalf("node %d ${port} = %q, want %d", i, parts[0], n.Port)
		}
		if parts[1] != strconv.Itoa(rt.ClientPorts[i]) {
			t.Fatalf("node %d ${client_port} = %q, want %d", i, parts[1], rt.ClientPorts[i])
		}
		if parts[2] != wantAddrs[0] || parts[3] != wantAddrs[1] || parts[4] != wantJoined {
			t.Fatalf("node %d client addr vars = %v, want [%s %s %s]", i, parts[2:5], wantAddrs[0], wantAddrs[1], wantJoined)
		}
		if parts[5] != "" {
			t.Fatalf("node %d ${client_proxy} = %q, want empty when client_via_proxy=false", i, parts[5])
		}
	}

	wvars := clientTrialVars(rt)
	if wvars["client_addr_0"] != wantAddrs[0] || wvars["client_addr_1"] != wantAddrs[1] || wvars["client_addrs"] != wantJoined {
		t.Fatalf("clientTrialVars = %v, want %v", wvars, wantAddrs)
	}
}

func TestClientBaseWithProxyAllocatesDistinctPortsAndProxies(t *testing.T) {
	dir := t.TempDir()
	cfgPath := filepath.Join(dir, "proxied-client-port.yaml")
	cfg := `
name: proxied-client-port
binary:
  default: /bin/sh
topology:
  nodes: 2
  client_via_proxy: true
  ports:
    base: 0
    client_base: 0
  start:
    - /bin/sh
    - -c
    - 'printf "%s|%s|%s\n" "${port}" "${client_port}" "${client_proxy}" > "${data_dir}/vars.txt"; exec sleep 30'
  ready:
    file: "${data_dir}/vars.txt"
    timeout: 5s
  stop_grace: 200ms
`
	if err := os.WriteFile(cfgPath, []byte(cfg), 0o644); err != nil {
		t.Fatal(err)
	}
	a, err := LoadYAMLTarget(cfgPath)
	if err != nil {
		t.Fatalf("LoadYAMLTarget: %v", err)
	}
	tr, err := a.Init(1, t.TempDir(), "/bin/sh")
	if err != nil {
		t.Fatalf("Init: %v", err)
	}
	base := tr.(*BaseTrial)
	logFile, err := os.Create(filepath.Join(base.Dir(), "trial.log"))
	if err != nil {
		t.Fatal(err)
	}
	defer logFile.Close()

	hold, err := a.startTopology(base, logFile)
	if err != nil {
		t.Fatalf("startTopology: %v", err)
	}
	defer func() {
		if hold != nil && hold.Process != nil {
			_ = hold.Process.Kill()
			_, _ = hold.Process.Wait()
		}
		if rt, ok := base.Data()["topology"].(*topologyRuntime); ok && rt != nil {
			_ = a.stopTopology(rt)
		}
	}()

	rt := base.Data()["topology"].(*topologyRuntime)
	if len(rt.ClientLinks) != 2 || len(rt.ClientProxies) != 2 || len(rt.ClientPorts) != 2 {
		t.Fatalf("expected 2 client links/proxies/ports, got %d/%d/%d", len(rt.ClientLinks), len(rt.ClientProxies), len(rt.ClientPorts))
	}

	ev := rt.evidence()
	seenAddrs := map[string]string{}
	for i, n := range ev {
		for label, addr := range map[string]string{
			fmt.Sprintf("node_%d.peer", i):         n.PeerAddr,
			fmt.Sprintf("node_%d.client", i):       n.ClientAddr,
			fmt.Sprintf("node_%d.client_proxy", i): n.ClientProxyAddr,
		} {
			if addr == "" {
				t.Fatalf("%s is empty", label)
			}
			if prev, dup := seenAddrs[addr]; dup {
				t.Fatalf("%s (%q) collides with %s", label, addr, prev)
			}
			seenAddrs[addr] = label
		}
		raw, err := os.ReadFile(filepath.Join(n.DataDir, "vars.txt"))
		if err != nil {
			t.Fatalf("read node %d vars.txt: %v", i, err)
		}
		parts := strings.Split(strings.TrimSpace(string(raw)), "|")
		if len(parts) != 3 || parts[0] != strconv.Itoa(n.Port) || parts[1] != strconv.Itoa(rt.ClientPorts[i]) || parts[2] != n.ClientProxyAddr {
			t.Fatalf("node %d vars = %v, want [%d %d %s]", i, parts, n.Port, rt.ClientPorts[i], n.ClientProxyAddr)
		}
	}
}

func TestClientBaseOmittedPreservesLegacySinglePort(t *testing.T) {
	dir := t.TempDir()
	cfgPath := filepath.Join(dir, "legacy-single-port.yaml")
	cfg := `
name: legacy-single-port
binary:
  default: /bin/sh
topology:
  nodes: 2
  ports:
    base: 0
  start:
    - /bin/sh
    - -c
    - 'printf "%s|%s\n" "${port}" "${client_port}" > "${data_dir}/vars.txt"; exec sleep 30'
  ready:
    file: "${data_dir}/vars.txt"
    timeout: 5s
  stop_grace: 200ms
`
	if err := os.WriteFile(cfgPath, []byte(cfg), 0o644); err != nil {
		t.Fatal(err)
	}
	a, err := LoadYAMLTarget(cfgPath)
	if err != nil {
		t.Fatalf("LoadYAMLTarget: %v", err)
	}
	if a.cfg.Topology.Ports.hasClientBase() || a.cfg.Topology.hasClientPorts() {
		t.Fatalf("expected omitted client_base with client_via_proxy=false to leave hasClientPorts false")
	}

	tr, err := a.Init(1, t.TempDir(), "/bin/sh")
	if err != nil {
		t.Fatalf("Init: %v", err)
	}
	base := tr.(*BaseTrial)
	logFile, err := os.Create(filepath.Join(base.Dir(), "trial.log"))
	if err != nil {
		t.Fatal(err)
	}
	defer logFile.Close()

	hold, err := a.startTopology(base, logFile)
	if err != nil {
		t.Fatalf("startTopology: %v", err)
	}
	defer func() {
		if hold != nil && hold.Process != nil {
			_ = hold.Process.Kill()
			_, _ = hold.Process.Wait()
		}
		if rt, ok := base.Data()["topology"].(*topologyRuntime); ok && rt != nil {
			_ = a.stopTopology(rt)
		}
	}()

	rt := base.Data()["topology"].(*topologyRuntime)
	if len(rt.ClientPorts) != 0 || len(rt.ClientProxies) != 0 || len(rt.ClientLinks) != 0 {
		t.Fatalf("expected empty client ports/proxies/links, got %d/%d/%d", len(rt.ClientPorts), len(rt.ClientProxies), len(rt.ClientLinks))
	}
	ev := rt.evidence()
	for i, n := range ev {
		if n.ClientAddr != n.PeerAddr {
			t.Fatalf("node %d ClientAddr = %q, want legacy alias to PeerAddr %q", i, n.ClientAddr, n.PeerAddr)
		}
		if n.ClientProxyAddr != "" {
			t.Fatalf("node %d ClientProxyAddr = %q, want empty", i, n.ClientProxyAddr)
		}
		raw, err := os.ReadFile(filepath.Join(n.DataDir, "vars.txt"))
		if err != nil {
			t.Fatalf("read node %d vars.txt: %v", i, err)
		}
		parts := strings.Split(strings.TrimSpace(string(raw)), "|")
		if len(parts) != 2 || parts[0] != strconv.Itoa(n.Port) || parts[1] != "" {
			t.Fatalf("node %d vars = %v, want [%d \"\"]", i, parts, n.Port)
		}
	}
}

func TestClientBaseValidationAndPortLock(t *testing.T) {
	tests := []struct {
		name      string
		yaml      string
		wantErr   string
		wantLock  bool
		wantCBase bool
	}{
		{
			name: "negative_base",
			yaml: `
name: neg-base
binary: { default: /bin/sh }
topology:
  nodes: 2
  ports:
    base: -1
  start: ["/bin/sh", "-c", "sleep 1"]
`,
			wantErr: "topology.ports.base must be between 0 and 65535",
		},
		{
			name: "negative_client_base_no_proxy",
			yaml: `
name: neg-cbase
binary: { default: /bin/sh }
topology:
  nodes: 2
  ports:
    base: 0
    client_base: -5
  start: ["/bin/sh", "-c", "sleep 1"]
`,
			wantErr: "topology.ports.client_base must be between 0 and 65535",
		},
		{
			name: "base_over_65535",
			yaml: `
name: high-base
binary: { default: /bin/sh }
topology:
  nodes: 2
  ports:
    base: 70000
  start: ["/bin/sh", "-c", "sleep 1"]
`,
			wantErr: "topology.ports.base must be between 0 and 65535",
		},
		{
			name: "client_base_range_exceeds_65535",
			yaml: `
name: high-cbase-range
binary: { default: /bin/sh }
topology:
  nodes: 3
  ports:
    base: 0
    client_base: 65534
  start: ["/bin/sh", "-c", "sleep 1"]
`,
			wantErr: "topology.ports.client_base range exceeds 65535",
		},
		{
			name: "overlap_without_client_via_proxy",
			yaml: `
name: overlap-direct
binary: { default: /bin/sh }
topology:
  nodes: 2
  client_via_proxy: false
  ports:
    base: 20000
    client_base: 20001
  start: ["/bin/sh", "-c", "sleep 1"]
`,
			wantErr: "topology.ports.base and topology.ports.client_base ranges overlap",
		},
		{
			name: "overlap_with_named_ports_slot",
			yaml: `
name: overlap-named
binary: { default: /bin/sh }
topology:
  nodes: 2
  ports:
    base: 20000
    names: [http]
    client_base: 20003
  start: ["/bin/sh", "-c", "sleep 1"]
`,
			wantErr: "topology.ports.base and topology.ports.client_base ranges overlap",
		},
		{
			name: "isolate_client_still_requires_client_via_proxy",
			yaml: `
name: isolate-client-no-proxy
binary: { default: /bin/sh }
topology:
  nodes: 2
  client_via_proxy: false
  ports:
    base: 0
    client_base: 0
  start: ["/bin/sh", "-c", "sleep 1"]
nemesis:
  duration: 2s
  interval: 1s
  actions:
    - type: isolate_client
      target: "0"
      mode: reset
`,
			wantErr: "isolate_client requires topology.client_via_proxy",
		},
		{
			name: "static_client_base_no_proxy_locks_ports",
			yaml: `
name: static-direct
binary: { default: /bin/sh }
topology:
  nodes: 2
  client_via_proxy: false
  ports:
    base: 0
    client_base: 21000
  start: ["/bin/sh", "-c", "sleep 1"]
`,
			wantLock:  true,
			wantCBase: true,
		},
		{
			name: "ephemeral_client_base_no_proxy_no_lock",
			yaml: `
name: ephemeral-direct
binary: { default: /bin/sh }
topology:
  nodes: 2
  client_via_proxy: false
  ports:
    base: 0
    client_base: 0
  start: ["/bin/sh", "-c", "sleep 1"]
`,
			wantLock:  false,
			wantCBase: true,
		},
	}

	dir := t.TempDir()
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			path := filepath.Join(dir, tc.name+".yaml")
			if err := os.WriteFile(path, []byte(tc.yaml), 0o644); err != nil {
				t.Fatal(err)
			}
			a, err := LoadYAMLTarget(path)
			if tc.wantErr != "" {
				if err == nil || !strings.Contains(err.Error(), tc.wantErr) {
					t.Fatalf("LoadYAMLTarget err = %v, want substring %q", err, tc.wantErr)
				}
				return
			}
			if err != nil {
				t.Fatalf("LoadYAMLTarget unexpected err: %v", err)
			}
			if a.cfg.Topology.Ports.hasClientBase() != tc.wantCBase {
				t.Fatalf("hasClientBase() = %v, want %v", a.cfg.Topology.Ports.hasClientBase(), tc.wantCBase)
			}
			_, locked := trialPortLock(a, 1)
			if locked != tc.wantLock {
				t.Fatalf("trialPortLock = %v, want %v", locked, tc.wantLock)
			}
		})
	}
}

func TestClientBaseStartTopologyPreCancelledCtx(t *testing.T) {
	dir := t.TempDir()
	cfgPath := filepath.Join(dir, "precancel.yaml")
	cfg := `
name: precancel
binary: { default: /bin/sh }
topology:
  nodes: 2
  ports:
    base: 0
    client_base: 0
  start: ["/bin/sh", "-c", "sleep 30"]
`
	if err := os.WriteFile(cfgPath, []byte(cfg), 0o644); err != nil {
		t.Fatal(err)
	}
	a, err := LoadYAMLTarget(cfgPath)
	if err != nil {
		t.Fatalf("LoadYAMLTarget: %v", err)
	}
	tr, err := a.Init(1, t.TempDir(), "/bin/sh")
	if err != nil {
		t.Fatalf("Init: %v", err)
	}
	base := tr.(*BaseTrial)
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	base.ctx = ctx

	hold, err := a.startTopology(base, nil)
	if err == nil || hold != nil {
		t.Fatalf("expected error on pre-cancelled context; hold=%v err=%v", hold, err)
	}
}

package engine

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"os"
	"os/signal"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
	"sync/atomic"
	"syscall"
	"testing"
	"time"
)

// TestRolesHelperProcess runs as a lightweight subprocess for topology.roles
// tests when FUSS_ROLES_HELPER_MODE is set. It never runs during normal test
// execution.
func TestRolesHelperProcess(t *testing.T) {
	mode := os.Getenv("FUSS_ROLES_HELPER_MODE")
	if mode == "" {
		return
	}
	var args []string
	for i, a := range os.Args {
		if a == "--" {
			args = os.Args[i+1:]
			break
		}
	}
	os.Exit(runRolesHelper(mode, args))
}

func runRolesHelper(mode string, args []string) int {
	switch mode {
	case "sidecar":
		return runSidecarHelper(args)
	case "server":
		return runServerHelper(args)
	case "agent":
		return runAgentHelper(args)
	case "ready-http":
		if len(args) < 1 {
			return 2
		}
		client := &http.Client{Timeout: 300 * time.Millisecond}
		resp, err := client.Get("http://" + args[0] + "/health")
		if err != nil {
			return 1
		}
		_ = resp.Body.Close()
		if resp.StatusCode != http.StatusOK {
			return 1
		}
		return 0
	case "ready-tcp":
		if len(args) < 1 {
			return 2
		}
		conn, err := net.DialTimeout("tcp", args[0], 300*time.Millisecond)
		if err != nil {
			return 1
		}
		_ = conn.Close()
		return 0
	case "invariants-check":
		return runInvariantsHelper(args)
	case "sleep":
		return runSleepHelper(args)
	default:
		fmt.Fprintf(os.Stderr, "unknown helper mode %q\n", mode)
		return 2
	}
}

func runSidecarHelper(args []string) int {
	if len(args) < 3 {
		fmt.Fprintln(os.Stderr, "sidecar: need <addr> <markerDir> <readyFile>")
		return 2
	}
	addr, markerDir, readyFile := args[0], args[1], args[2]
	delayMS, _ := strconv.Atoi(os.Getenv("HELPER_READY_DELAY_MS"))
	if delayMS > 0 {
		time.Sleep(time.Duration(delayMS) * time.Millisecond)
	}
	if os.Getenv("HELPER_FAIL_READY") == "1" {
		// Stay alive without writing readyFile so ready check times out.
		sig := make(chan os.Signal, 1)
		signal.Notify(sig, syscall.SIGTERM, syscall.SIGINT)
		<-sig
		return 0
	}
	ln, err := net.Listen("tcp4", addr)
	if err != nil {
		fmt.Fprintf(os.Stderr, "sidecar listen %s: %v\n", addr, err)
		return 1
	}
	defer ln.Close()

	mux := http.NewServeMux()
	mux.HandleFunc("/health", func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusOK)
		_, _ = io.WriteString(w, "ok\n")
	})
	srv := &http.Server{Handler: mux}
	go func() { _ = srv.Serve(ln) }()

	_ = os.MkdirAll(markerDir, 0o755)
	_ = os.WriteFile(filepath.Join(markerDir, "sidecar.pid"), []byte(strconv.Itoa(os.Getpid())+"\n"), 0o644)
	_ = os.WriteFile(filepath.Join(markerDir, "sidecar.ready_ns"), []byte(strconv.FormatInt(time.Now().UnixNano(), 10)+"\n"), 0o644)
	appendLine(filepath.Join(markerDir, "events.log"), fmt.Sprintf("start sidecar pid=%d", os.Getpid()))
	_ = os.WriteFile(readyFile, []byte("ready\n"), 0o644)

	sig := make(chan os.Signal, 1)
	signal.Notify(sig, syscall.SIGTERM, syscall.SIGINT)
	<-sig
	appendLine(filepath.Join(markerDir, "events.log"), fmt.Sprintf("stop sidecar pid=%d", os.Getpid()))
	_ = srv.Close()
	return 0
}

func runServerHelper(args []string) int {
	if len(args) < 5 {
		fmt.Fprintln(os.Stderr, "server: need <peerAddr> <clientAddr> <forgeAddr> <markerDir> <readyFile>")
		return 2
	}
	peerAddr, clientAddr, forgeAddr, markerDir, readyFile := args[0], args[1], args[2], args[3], args[4]
	id := os.Getenv("HELPER_NODE_ID")
	if id == "" {
		id = "server"
	}

	// Verify sidecar is ALREADY reachable before server finishes startup.
	if forgeAddr != "" {
		client := &http.Client{Timeout: 500 * time.Millisecond}
		resp, err := client.Get("http://" + forgeAddr + "/health")
		if err != nil || resp.StatusCode != http.StatusOK {
			fmt.Fprintf(os.Stderr, "[ERROR] server %s could not reach forge %s on startup: %v\n", id, forgeAddr, err)
			return 1
		}
		_ = resp.Body.Close()
	}

	peerLn, err := net.Listen("tcp4", peerAddr)
	if err != nil {
		fmt.Fprintf(os.Stderr, "[ERROR] server peer listen %s: %v\n", peerAddr, err)
		return 1
	}
	defer peerLn.Close()

	clientLn, err := net.Listen("tcp4", clientAddr)
	if err != nil {
		fmt.Fprintf(os.Stderr, "[ERROR] server client listen %s: %v\n", clientAddr, err)
		return 1
	}
	defer clientLn.Close()

	_ = os.MkdirAll(markerDir, 0o755)
	appendLine(filepath.Join(markerDir, id+".pids"), strconv.Itoa(os.Getpid()))
	appendLine(filepath.Join(markerDir, "events.log"), fmt.Sprintf("start %s pid=%d", id, os.Getpid()))
	_ = os.WriteFile(filepath.Join(markerDir, id+".start_ns"), []byte(strconv.FormatInt(time.Now().UnixNano(), 10)+"\n"), 0o644)
	_ = os.WriteFile(filepath.Join(markerDir, id+".env"), []byte(fmt.Sprintf("id=%s role=%s custom=%s\n", os.Getenv("HELPER_ID"), os.Getenv("HELPER_ROLE"), os.Getenv("ROLE_CUSTOM"))), 0o644)

	if errMsg := os.Getenv("HELPER_LOG_ERROR"); errMsg != "" {
		fmt.Fprintln(os.Stderr, errMsg)
	}

	go func() {
		for {
			c, err := peerLn.Accept()
			if err != nil {
				return
			}
			go func(conn net.Conn) {
				defer conn.Close()
				_, _ = io.Copy(conn, conn)
			}(c)
		}
	}()

	mux := http.NewServeMux()
	mux.HandleFunc("/health", func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusOK)
		_, _ = io.WriteString(w, "ok\n")
	})
	srv := &http.Server{Handler: mux}
	go func() { _ = srv.Serve(clientLn) }()
	_ = os.WriteFile(readyFile, []byte("ready\n"), 0o644)

	sig := make(chan os.Signal, 1)
	signal.Notify(sig, syscall.SIGTERM, syscall.SIGINT)
	<-sig
	appendLine(filepath.Join(markerDir, "events.log"), fmt.Sprintf("stop %s pid=%d", id, os.Getpid()))
	_ = srv.Close()
	return 0
}

func runAgentHelper(args []string) int {
	if len(args) < 4 {
		fmt.Fprintln(os.Stderr, "agent: need <listenAddr> <serverProxyAddr> <markerDir> <readyFile>")
		return 2
	}
	listenAddr, serverProxyAddr, markerDir, readyFile := args[0], args[1], args[2], args[3]
	id := os.Getenv("HELPER_NODE_ID")
	if id == "" {
		id = "agent"
	}

	ln, err := net.Listen("tcp4", listenAddr)
	if err != nil {
		fmt.Fprintf(os.Stderr, "[ERROR] agent listen %s: %v\n", listenAddr, err)
		return 1
	}
	defer ln.Close()
	go func() {
		for {
			c, err := ln.Accept()
			if err != nil {
				return
			}
			_ = c.Close()
		}
	}()

	_ = os.MkdirAll(markerDir, 0o755)
	appendLine(filepath.Join(markerDir, id+".pids"), strconv.Itoa(os.Getpid()))
	appendLine(filepath.Join(markerDir, "events.log"), fmt.Sprintf("start %s pid=%d", id, os.Getpid()))
	_ = os.WriteFile(filepath.Join(markerDir, id+".start_ns"), []byte(strconv.FormatInt(time.Now().UnixNano(), 10)+"\n"), 0o644)
	_ = os.WriteFile(readyFile, []byte("ready\n"), 0o644)

	stopCh := make(chan struct{})
	var cutErrors atomic.Int64
	var okPings atomic.Int64

	go func() {
		for {
			select {
			case <-stopCh:
				return
			default:
			}
			conn, err := net.DialTimeout("tcp", serverProxyAddr, 150*time.Millisecond)
			if err != nil {
				cutErrors.Add(1)
				appendLine(filepath.Join(markerDir, id+".link_errors"), err.Error())
				time.Sleep(25 * time.Millisecond)
				continue
			}
			for {
				select {
				case <-stopCh:
					_ = conn.Close()
					return
				default:
				}
				_ = conn.SetDeadline(time.Now().Add(150 * time.Millisecond))
				if _, werr := conn.Write([]byte("ping\n")); werr != nil {
					cutErrors.Add(1)
					appendLine(filepath.Join(markerDir, id+".link_errors"), werr.Error())
					_ = conn.Close()
					break
				}
				buf := make([]byte, 5)
				if _, rerr := io.ReadFull(conn, buf); rerr != nil {
					cutErrors.Add(1)
					appendLine(filepath.Join(markerDir, id+".link_errors"), rerr.Error())
					_ = conn.Close()
					break
				}
				okPings.Add(1)
				time.Sleep(25 * time.Millisecond)
			}
		}
	}()

	sig := make(chan os.Signal, 1)
	signal.Notify(sig, syscall.SIGTERM, syscall.SIGINT)
	<-sig
	close(stopCh)
	_ = os.WriteFile(filepath.Join(markerDir, id+".stats"), []byte(fmt.Sprintf("ok=%d err=%d\n", okPings.Load(), cutErrors.Load())), 0o644)
	appendLine(filepath.Join(markerDir, "events.log"), fmt.Sprintf("stop %s pid=%d", id, os.Getpid()))
	return 0
}

func runSleepHelper(args []string) int {
	if len(args) < 3 {
		return 2
	}
	listenAddr, markerDir, readyFile := args[0], args[1], args[2]
	id := os.Getenv("HELPER_NODE_ID")
	if id == "" {
		id = "node"
	}
	ln, err := net.Listen("tcp4", listenAddr)
	if err != nil {
		fmt.Fprintf(os.Stderr, "[ERROR] sleep helper %s listen %s: %v\n", id, listenAddr, err)
		return 1
	}
	defer ln.Close()
	go func() {
		for {
			c, err := ln.Accept()
			if err != nil {
				return
			}
			_ = c.Close()
		}
	}()
	_ = os.MkdirAll(markerDir, 0o755)
	appendLine(filepath.Join(markerDir, id+".pids"), strconv.Itoa(os.Getpid()))
	_ = os.WriteFile(readyFile, []byte("ready\n"), 0o644)
	sig := make(chan os.Signal, 1)
	signal.Notify(sig, syscall.SIGTERM, syscall.SIGINT)
	<-sig
	return 0
}

func runInvariantsHelper(args []string) int {
	if len(args) >= 1 {
		outDir := args[0]
		_ = os.MkdirAll(outDir, 0o755)
		dump := fmt.Sprintf("FUSS_NODE_URLS=%s\nFUSS_ROLE_ADDRS=%s\nFUSS_DATA_DIR=%s\n",
			os.Getenv("FUSS_NODE_URLS"),
			os.Getenv("FUSS_ROLE_ADDRS"),
			os.Getenv("FUSS_DATA_DIR"))
		_ = os.WriteFile(filepath.Join(outDir, "invariants_env.txt"), []byte(dump), 0o644)
	}
	failName := os.Getenv("HELPER_FAIL_INVARIANT")
	if failName != "" {
		fmt.Printf(`{"name":%q,"kind":"always","passed":false,"detail":"synthetic role failure"}`+"\n", failName)
		return 0
	}
	fmt.Println(`{"name":"role_cluster_healthy","kind":"always","passed":true,"detail":"ok"}`)
	return 0
}

func appendLine(path, line string) {
	f, err := os.OpenFile(path, os.O_CREATE|os.O_WRONLY|os.O_APPEND, 0o644)
	if err != nil {
		return
	}
	_, _ = f.WriteString(line + "\n")
	_ = f.Close()
}

// writeRoleWrapper writes a tiny shell script that execs the current test
// binary in helper mode, giving each role its own distinct binary path & SHA-256.
func writeRoleWrapper(t *testing.T, dir, name, mode string) string {
	t.Helper()
	testBin, err := os.Executable()
	if err != nil {
		t.Fatalf("os.Executable: %v", err)
	}
	path := filepath.Join(dir, name)
	body := fmt.Sprintf("#!/bin/sh\n# role wrapper %s (%s)\nexport FUSS_ROLES_HELPER_MODE=%s\nexec %q -test.run=^TestRolesHelperProcess$ -- \"$@\"\n",
		name, mode, mode, testBin)
	if err := os.WriteFile(path, []byte(body), 0o755); err != nil {
		t.Fatalf("write wrapper %s: %v", path, err)
	}
	return path
}

func readNonEmptyLines(t *testing.T, path string) []string {
	t.Helper()
	b, err := os.ReadFile(path)
	if err != nil {
		t.Fatalf("read %s: %v", path, err)
	}
	var out []string
	for _, ln := range strings.Split(string(b), "\n") {
		ln = strings.TrimSpace(ln)
		if ln != "" {
			out = append(out, ln)
		}
	}
	return out
}

// writeFastReadyScript writes a tiny POSIX shell ready probe that exits 0 with
// empty stdout once $1 exists (verifying shorthand argv ready probes quickly).
func writeFastReadyScript(t *testing.T, dir string) string {
	t.Helper()
	path := filepath.Join(dir, "ready-file.sh")
	body := "#!/bin/sh\ntest -f \"$1\"\n"
	if err := os.WriteFile(path, []byte(body), 0o755); err != nil {
		t.Fatalf("write ready script: %v", err)
	}
	return path
}

// writeFastInvariantsScript writes a fast shell invariants checker that records
// FUSS_* env vars and emits JSONL without spawning a Go race-test binary.
func writeFastInvariantsScript(t *testing.T, dir string) string {
	t.Helper()
	path := filepath.Join(dir, "check-invariants.sh")
	body := `#!/bin/sh
set -eu
out_dir="${1:-}"
if [ -n "$out_dir" ]; then
  mkdir -p "$out_dir"
  {
    printf 'FUSS_NODE_URLS=%s\n' "${FUSS_NODE_URLS:-}"
    printf 'FUSS_ROLE_ADDRS=%s\n' "${FUSS_ROLE_ADDRS:-}"
    printf 'FUSS_DATA_DIR=%s\n' "${FUSS_DATA_DIR:-}"
  } > "$out_dir/invariants_env.txt"
fi
if [ -n "${HELPER_FAIL_INVARIANT:-}" ]; then
  printf '{"name":"%s","kind":"always","passed":false,"detail":"synthetic role failure"}\n' "$HELPER_FAIL_INVARIANT"
  exit 0
fi
printf '{"name":"role_cluster_healthy","kind":"always","passed":true,"detail":"ok"}\n'
`
	if err := os.WriteFile(path, []byte(body), 0o755); err != nil {
		t.Fatalf("write invariants script: %v", err)
	}
	return path
}

func TestTopologyRoles_ThreeRoleClusterLifecycleAndFaults(t *testing.T) {
	work := t.TempDir()
	markers := filepath.Join(work, "markers")
	forgeBin := writeRoleWrapper(t, work, "forge-bin", "sidecar")
	serverBin := writeRoleWrapper(t, work, "server-bin", "server")
	agentBin := writeRoleWrapper(t, work, "agent-bin", "agent")
	readyFile := writeFastReadyScript(t, work)
	checkBin := writeFastInvariantsScript(t, work)

	cfgPath := filepath.Join(work, "roles.yaml")
	yamlBody := fmt.Sprintf(`name: mini-ci
topology:
  roles:
    - name: forge
      sidecar: true
      binary: %q
      ports: { base: 0 }
      env:
        HELPER_READY_DELAY_MS: "80"
      start: ["${binary}", "127.0.0.1:${port}", %q, "${data_dir}/ready"]
      ready: [%q, "${data_dir}/ready"]
    - name: server
      count: 1
      binary: %q
      ports: { base: 0, client_base: 0 }
      env:
        HELPER_NODE_ID: "server"
        HELPER_ID: "${id}"
        HELPER_ROLE: "${role}"
        ROLE_CUSTOM: "server-val"
      start: ["${binary}", "127.0.0.1:${port}", "127.0.0.1:${client_port}", "${addr_forge}", %q, "${data_dir}/ready"]
      ready: [%q, "${data_dir}/ready"]
    - name: agent
      count: 1
      binary: %q
      ports: { base: 0 }
      env:
        HELPER_NODE_ID: "agent"
      start: ["${binary}", "127.0.0.1:${port}", "${peer_proxy_to_server}", %q, "${data_dir}/ready"]
      ready: [%q, "${data_dir}/ready"]
nemesis:
  warmup: 120ms
  duration: 450ms
  interval: 200ms
  quiet_period: 180ms
  actions:
    - type: cut_link
      from: agent
      to: server
      mode: reset
      weight: 1
    - type: kill_node
      target: server
      restart_delay: 40ms
      weight: 1
check:
  kind: invariants
  command: [%q, %q]
`, forgeBin, markers, readyFile, serverBin, markers, readyFile, agentBin, markers, readyFile, checkBin, markers)

	if err := os.WriteFile(cfgPath, []byte(yamlBody), 0o644); err != nil {
		t.Fatal(err)
	}
	adapter, err := LoadYAMLTarget(cfgPath)
	if err != nil {
		t.Fatalf("LoadYAMLTarget: %v", err)
	}
	bin, source, err := adapter.ResolveBinary("")
	if err != nil {
		t.Fatalf("ResolveBinary: %v", err)
	}
	if bin != serverBin || source != "role:server" {
		t.Fatalf("ResolveBinary = (%q, %q), want (%q, %q)", bin, source, serverBin, "role:server")
	}

	res, err := runAdapterTrialContext(context.Background(), adapter, 1, bin, true)
	if err != nil {
		t.Fatalf("runAdapterTrialContext: %v", err)
	}
	defer os.RemoveAll(res.dir)

	if res.verdict != "PASS" {
		t.Fatalf("verdict=%s reason=%s problems=%v summary=%s", res.verdict, res.reason, res.problems, res.summary)
	}

	// 1. Sidecar became ready strictly before server/agent started.
	forgeReadyNS, err := strconv.ParseInt(strings.TrimSpace(string(mustReadFile(t, filepath.Join(markers, "sidecar.ready_ns")))), 10, 64)
	if err != nil {
		t.Fatalf("parse sidecar.ready_ns: %v", err)
	}
	serverStartNS, err := strconv.ParseInt(strings.TrimSpace(string(mustReadFile(t, filepath.Join(markers, "server.start_ns")))), 10, 64)
	if err != nil {
		t.Fatalf("parse server.start_ns: %v", err)
	}
	if serverStartNS < forgeReadyNS {
		t.Fatalf("server started (%d) before sidecar ready (%d)", serverStartNS, forgeReadyNS)
	}

	// 2. Role template vars (${id}, ${role}, role env) expanded properly.
	serverEnv := strings.TrimSpace(string(mustReadFile(t, filepath.Join(markers, "server.env"))))
	if serverEnv != "id=server role=server custom=server-val" {
		t.Fatalf("server env = %q, want %q", serverEnv, "id=server role=server custom=server-val")
	}

	// 3. Topology evidence has id, role, sidecar and zero proxies for forge.
	if len(res.topology) != 3 {
		t.Fatalf("topology nodes = %d, want 3", len(res.topology))
	}
	if res.topology[0].ID != "forge" || res.topology[0].Role != "forge" || !res.topology[0].Sidecar {
		t.Fatalf("unexpected forge node: %+v", res.topology[0])
	}
	if res.topology[0].ClientProxyAddr != "" || res.topology[0].PeerProxyAddr != "" {
		t.Fatalf("sidecar forge unexpectedly had proxy addrs: %+v", res.topology[0])
	}
	if res.topology[1].ID != "server" || res.topology[1].Role != "server" || res.topology[1].Sidecar {
		t.Fatalf("unexpected server node: %+v", res.topology[1])
	}
	if res.topology[2].ID != "agent" || res.topology[2].Role != "agent" || res.topology[2].Sidecar {
		t.Fatalf("unexpected agent node: %+v", res.topology[2])
	}

	// 4. Invariants received FUSS_ROLE_ADDRS (with forge, server, agent in order)
	// and FUSS_NODE_URLS (excluding sidecar forge).
	invEnv := string(mustReadFile(t, filepath.Join(markers, "invariants_env.txt")))
	var nodeURLs, roleAddrs string
	for _, line := range strings.Split(invEnv, "\n") {
		if v, ok := strings.CutPrefix(line, "FUSS_NODE_URLS="); ok {
			nodeURLs = v
		}
		if v, ok := strings.CutPrefix(line, "FUSS_ROLE_ADDRS="); ok {
			roleAddrs = v
		}
	}
	if strings.Contains(nodeURLs, res.topology[0].ClientAddr) {
		t.Fatalf("FUSS_NODE_URLS %q must exclude sidecar forge addr %q", nodeURLs, res.topology[0].ClientAddr)
	}
	if !strings.Contains(nodeURLs, res.topology[1].ClientAddr) || !strings.Contains(nodeURLs, res.topology[2].ClientAddr) {
		t.Fatalf("FUSS_NODE_URLS %q missing server (%s) or agent (%s)", nodeURLs, res.topology[1].ClientAddr, res.topology[2].ClientAddr)
	}
	wantRoleAddrs := fmt.Sprintf("forge=%s,server=%s,agent=%s",
		res.topology[0].ClientAddr, res.topology[1].ClientAddr, res.topology[2].ClientAddr)
	if roleAddrs != wantRoleAddrs {
		t.Fatalf("FUSS_ROLE_ADDRS = %q, want %q", roleAddrs, wantRoleAddrs)
	}

	// 5. Reverse-order teardown: cluster roles stopped before sidecar, zero orphans.
	evLines := readNonEmptyLines(t, filepath.Join(markers, "events.log"))
	stopSidecarIdx := -1
	lastClusterStopIdx := -1
	for idx, ln := range evLines {
		if strings.HasPrefix(ln, "stop sidecar") {
			stopSidecarIdx = idx
		} else if strings.HasPrefix(ln, "stop server") || strings.HasPrefix(ln, "stop agent") {
			lastClusterStopIdx = idx
		}
	}
	if stopSidecarIdx < 0 || lastClusterStopIdx < 0 {
		t.Fatalf("missing stop markers in events.log: %v", evLines)
	}
	if stopSidecarIdx < lastClusterStopIdx {
		t.Fatalf("sidecar stopped before cluster roles: %v", evLines)
	}
	for _, n := range res.topology {
		if pidLive(n.PID) {
			t.Fatalf("leaked live pid %d for role %s", n.PID, n.ID)
		}
	}

	// 6. Role-named log files exist in trial dir.
	for _, id := range []string{"forge", "server", "agent"} {
		if _, err := os.Stat(filepath.Join(res.dir, id+".log")); err != nil {
			t.Fatalf("expected %s.log in trial dir: %v", id, err)
		}
	}

	// 7. Sidecar PID stayed single (never killed by nemesis).
	forgePIDs := readNonEmptyLines(t, filepath.Join(markers, "sidecar.pid"))
	if len(forgePIDs) != 1 {
		t.Fatalf("sidecar restarted unexpectedly: %v", forgePIDs)
	}
}

func TestTopologyRoles_KillServerAndCutLinkAgentToServer(t *testing.T) {
	work := t.TempDir()
	markers := filepath.Join(work, "markers")
	forgeBin := writeRoleWrapper(t, work, "forge-bin", "sidecar")
	serverBin := writeRoleWrapper(t, work, "server-bin", "server")
	agentBin := writeRoleWrapper(t, work, "agent-bin", "agent")
	readyFile := writeFastReadyScript(t, work)
	checkBin := writeFastInvariantsScript(t, work)

	// Subtest A: cut_link agent -> server interrupts proxy traffic and heals.
	t.Run("cut_link_agent_to_server", func(t *testing.T) {
		mDir := filepath.Join(markers, "cut")
		cfgPath := filepath.Join(work, "cut.yaml")
		yamlBody := fmt.Sprintf(`name: cut-roles
topology:
  roles:
    - name: forge
      sidecar: true
      binary: %q
      ports: { base: 0 }
      start: ["${binary}", "127.0.0.1:${port}", %q, "${data_dir}/ready"]
      ready: [%q, "${data_dir}/ready"]
    - name: server
      binary: %q
      ports: { base: 0, client_base: 0 }
      env:
        HELPER_NODE_ID: "server"
      start: ["${binary}", "127.0.0.1:${port}", "127.0.0.1:${client_port}", "${addr_forge}", %q, "${data_dir}/ready"]
      ready: [%q, "${data_dir}/ready"]
    - name: agent
      binary: %q
      ports: { base: 0 }
      env:
        HELPER_NODE_ID: "agent"
      start: ["${binary}", "127.0.0.1:${port}", "${peer_proxy_to_server}", %q, "${data_dir}/ready"]
      ready: [%q, "${data_dir}/ready"]
nemesis:
  warmup: 120ms
  duration: 350ms
  interval: 150ms
  quiet_period: 200ms
  actions:
    - type: cut_link
      from: agent
      to: server
      mode: reset
check:
  kind: invariants
  command: [%q, %q]
`, forgeBin, mDir, readyFile, serverBin, mDir, readyFile, agentBin, mDir, readyFile, checkBin, mDir)
		if err := os.WriteFile(cfgPath, []byte(yamlBody), 0o644); err != nil {
			t.Fatal(err)
		}
		adapter, err := LoadYAMLTarget(cfgPath)
		if err != nil {
			t.Fatalf("LoadYAMLTarget: %v", err)
		}
		bin, _, err := adapter.ResolveBinary("")
		if err != nil {
			t.Fatalf("ResolveBinary: %v", err)
		}
		res, err := runAdapterTrialContext(context.Background(), adapter, 1, bin, true)
		if err != nil {
			t.Fatalf("run: %v", err)
		}
		defer os.RemoveAll(res.dir)
		if res.verdict != "PASS" {
			t.Fatalf("verdict=%s problems=%v", res.verdict, res.problems)
		}
		sawCut := false
		for _, ev := range res.nemesis {
			if ev.Action == "cut_link" {
				if len(ev.Targets) != 2 || ev.Targets[0] != "agent" || ev.Targets[1] != "server" {
					t.Fatalf("cut_link targets = %v, want [agent server]", ev.Targets)
				}
				if !strings.Contains(ev.Details, "agent->server") {
					t.Fatalf("cut_link details = %q, want agent->server", ev.Details)
				}
				sawCut = true
			}
		}
		if !sawCut {
			t.Fatalf("no cut_link event recorded: %+v", res.nemesis)
		}
		errLines := readNonEmptyLines(t, filepath.Join(mDir, "agent.link_errors"))
		if len(errLines) == 0 {
			t.Fatalf("expected agent to observe proxy reset errors during cut_link")
		}
		stats := strings.TrimSpace(string(mustReadFile(t, filepath.Join(mDir, "agent.stats"))))
		if !strings.Contains(stats, "ok=") || strings.HasPrefix(stats, "ok=0 ") {
			t.Fatalf("expected agent pings before/after cut_link, got %q", stats)
		}
	})

	// Subtest B: kill_node server restarts server and leaves sidecar untouched.
	t.Run("kill_node_server_leaves_sidecar_untouched", func(t *testing.T) {
		mDir := filepath.Join(markers, "kill")
		cfgPath := filepath.Join(work, "kill.yaml")
		yamlBody := fmt.Sprintf(`name: kill-roles
topology:
  roles:
    - name: forge
      sidecar: true
      binary: %q
      ports: { base: 0 }
      start: ["${binary}", "127.0.0.1:${port}", %q, "${data_dir}/ready"]
      ready: [%q, "${data_dir}/ready"]
    - name: server
      binary: %q
      ports: { base: 0, client_base: 0 }
      env:
        HELPER_NODE_ID: "server"
      start: ["${binary}", "127.0.0.1:${port}", "127.0.0.1:${client_port}", "${addr_forge}", %q, "${data_dir}/ready"]
      ready: [%q, "${data_dir}/ready"]
nemesis:
  warmup: 80ms
  duration: 240ms
  interval: 150ms
  quiet_period: 180ms
  actions:
    - type: kill_node
      target: server
      restart_delay: 40ms
check:
  kind: invariants
  command: [%q, %q]
`, forgeBin, mDir, readyFile, serverBin, mDir, readyFile, checkBin, mDir)
		if err := os.WriteFile(cfgPath, []byte(yamlBody), 0o644); err != nil {
			t.Fatal(err)
		}
		adapter, err := LoadYAMLTarget(cfgPath)
		if err != nil {
			t.Fatalf("LoadYAMLTarget: %v", err)
		}
		bin, _, err := adapter.ResolveBinary("")
		if err != nil {
			t.Fatalf("ResolveBinary: %v", err)
		}
		res, err := runAdapterTrialContext(context.Background(), adapter, 1, bin, true)
		if err != nil {
			t.Fatalf("run: %v", err)
		}
		defer os.RemoveAll(res.dir)
		if res.verdict != "PASS" {
			t.Fatalf("verdict=%s problems=%v", res.verdict, res.problems)
		}
		serverPIDs := readNonEmptyLines(t, filepath.Join(mDir, "server.pids"))
		if len(serverPIDs) < 2 {
			t.Fatalf("expected server to restart at least once, got pids=%v", serverPIDs)
		}
		forgePIDs := readNonEmptyLines(t, filepath.Join(mDir, "sidecar.pid"))
		if len(forgePIDs) != 1 {
			t.Fatalf("expected sidecar untouched (1 pid), got %v", forgePIDs)
		}
		sawKill := false
		for _, ev := range res.nemesis {
			if ev.Action == "kill_node" {
				if len(ev.Targets) != 1 || ev.Targets[0] != "server" {
					t.Fatalf("kill_node targets = %v, want [server]", ev.Targets)
				}
				sawKill = true
			}
		}
		if !sawKill {
			t.Fatalf("expected kill_node event targeting server: %+v", res.nemesis)
		}
	})
}

func TestTopologyRoles_RandomAndScopesExcludeSidecars(t *testing.T) {
	work := t.TempDir()
	markers := filepath.Join(work, "markers")
	forgeBin := writeRoleWrapper(t, work, "forge-bin", "sidecar")
	sleepBin := writeRoleWrapper(t, work, "sleep-bin", "sleep")
	readyFile := writeFastReadyScript(t, work)
	checkBin := writeFastInvariantsScript(t, work)

	cfgPath := filepath.Join(work, "sidecar-exclude.yaml")
	yamlBody := fmt.Sprintf(`name: sidecar-exclude
topology:
  roles:
    - name: forge
      sidecar: true
      binary: %q
      ports: { base: 0 }
      start: ["${binary}", "127.0.0.1:${port}", %q, "${data_dir}/ready"]
      ready: [%q, "${data_dir}/ready"]
    - name: worker
      count: 2
      binary: %q
      ports: { base: 0 }
      env:
        HELPER_NODE_ID: "${id}"
      start: ["${binary}", "127.0.0.1:${port}", %q, "${data_dir}/ready"]
      ready: [%q, "${data_dir}/ready"]
nemesis:
  warmup: 40ms
  duration: 350ms
  interval: 40ms
  quiet_period: 100ms
  actions:
    - type: isolate_node
      target: random
      mode: reset
    - type: partition_halves
      mode: reset
    - type: pause_node
      scope: all
      pause_duration: 20ms
    - type: pause_node
      scope: majority
      pause_duration: 20ms
check:
  kind: invariants
  command: [%q, %q]
`, forgeBin, markers, readyFile, sleepBin, markers, readyFile, checkBin, markers)
	if err := os.WriteFile(cfgPath, []byte(yamlBody), 0o644); err != nil {
		t.Fatal(err)
	}
	adapter, err := LoadYAMLTarget(cfgPath)
	if err != nil {
		t.Fatalf("LoadYAMLTarget: %v", err)
	}
	bin, _, err := adapter.ResolveBinary("")
	if err != nil {
		t.Fatalf("ResolveBinary: %v", err)
	}
	for _, seed := range []int64{1, 2, 3} {
		res, err := runAdapterTrialContext(context.Background(), adapter, seed, bin, true)
		if err != nil {
			t.Fatalf("seed %d: %v", seed, err)
		}
		os.RemoveAll(res.dir)
		if len(res.nemesis) < 5 {
			t.Fatalf("seed %d: expected multiple nemesis events, got %d", seed, len(res.nemesis))
		}
		for _, ev := range res.nemesis {
			for _, tgt := range ev.Targets {
				if tgt == "forge" {
					t.Fatalf("seed %d: sidecar forge was targeted by %+v", seed, ev)
				}
			}
			if strings.Contains(ev.Details, "forge") {
				t.Fatalf("seed %d: sidecar forge leaked into nemesis details %+v", seed, ev)
			}
		}
	}
}

func TestTopologyRoles_MultiInstanceDeterministicAndReplayParity(t *testing.T) {
	work := t.TempDir()
	sleepBin := writeRoleWrapper(t, work, "worker-bin", "sleep")
	readyFile := writeFastReadyScript(t, work)
	checkBin := writeFastInvariantsScript(t, work)

	cfgPath := filepath.Join(work, "workers.yaml")
	yamlBody := fmt.Sprintf(`name: multi-worker
topology:
  roles:
    - name: worker
      count: 2
      binary: %q
      ports: { base: 0 }
      env:
        HELPER_NODE_ID: "${id}"
      start: ["${binary}", "127.0.0.1:${port}", "${dir}/m", "${data_dir}/ready"]
      ready: [%q, "${data_dir}/ready"]
nemesis:
  warmup: 30ms
  duration: 240ms
  interval: 40ms
  quiet_period: 100ms
  actions:
    - type: isolate_node
      target: worker
      mode: reset
    - type: cut_link
      from: worker
      to: worker
      mode: reset
check:
  kind: invariants
  command: [%q, "${dir}/m"]
`, sleepBin, readyFile, checkBin)
	if err := os.WriteFile(cfgPath, []byte(yamlBody), 0o644); err != nil {
		t.Fatal(err)
	}
	adapter1, err := LoadYAMLTarget(cfgPath)
	if err != nil {
		t.Fatalf("LoadYAMLTarget: %v", err)
	}
	bin, _, err := adapter1.ResolveBinary("")
	if err != nil {
		t.Fatalf("ResolveBinary: %v", err)
	}
	r1, err := runAdapterTrialContext(context.Background(), adapter1, 42, bin, true)
	if err != nil {
		t.Fatalf("run 1: %v", err)
	}
	defer os.RemoveAll(r1.dir)

	adapter2, err := LoadYAMLTarget(cfgPath)
	if err != nil {
		t.Fatalf("LoadYAMLTarget 2: %v", err)
	}
	r2, err := runAdapterTrialContext(context.Background(), adapter2, 42, bin, true)
	if err != nil {
		t.Fatalf("run 2: %v", err)
	}
	defer os.RemoveAll(r2.dir)

	extractTargets := func(events []NemesisEvent) []string {
		var out []string
		for _, ev := range events {
			if ev.Action == "heal_all" {
				continue
			}
			out = append(out, ev.Action+":"+strings.Join(ev.Targets, ","))
		}
		return out
	}
	t1 := extractTargets(r1.nemesis)
	t2 := extractTargets(r2.nemesis)
	if len(t1) < 3 {
		t.Fatalf("expected >= 3 fault events, got %v", t1)
	}
	if strings.Join(t1, "|") != strings.Join(t2, "|") {
		t.Fatalf("non-deterministic role targeting for seed 42:\nrun1=%v\nrun2=%v", t1, t2)
	}
	for _, ev := range r1.nemesis {
		if ev.Action == "cut_link" {
			if len(ev.Targets) != 2 || ev.Targets[0] == ev.Targets[1] {
				t.Fatalf("cut_link worker->worker must pick two distinct workers, got %v", ev.Targets)
			}
		}
		for _, tgt := range ev.Targets {
			if tgt != "worker_0" && tgt != "worker_1" {
				t.Fatalf("unexpected target ID %q in %+v", tgt, ev)
			}
		}
	}

	// Verify fixed replaySchedule hits the exact same recorded targets.
	adapterReplay, err := LoadYAMLTarget(cfgPath)
	if err != nil {
		t.Fatal(err)
	}
	sched := append([]NemesisEvent(nil), r1.nemesis...)
	adapterReplay.replaySchedule = &sched
	r3, err := runAdapterTrialContext(context.Background(), adapterReplay, 42, bin, true)
	if err != nil {
		t.Fatalf("replay run: %v", err)
	}
	defer os.RemoveAll(r3.dir)
	t3 := extractTargets(r3.nemesis)
	if strings.Join(t1, "|") != strings.Join(t3, "|") {
		t.Fatalf("replay diverged from live targets:\nlive=%v\nreplay=%v", t1, t3)
	}
}

func TestTopologyRoles_BundleChecksumsExplainKnownBugsAndLegacyCompat(t *testing.T) {
	work := t.TempDir()
	markers := filepath.Join(work, "markers")
	forgeBin := writeRoleWrapper(t, work, "forge-bin", "sidecar")
	serverBin := writeRoleWrapper(t, work, "server-bin", "server")
	agentBin := writeRoleWrapper(t, work, "agent-bin", "agent")
	readyFile := writeFastReadyScript(t, work)
	checkBin := writeFastInvariantsScript(t, work)

	cfgPath := filepath.Join(work, "failing-roles.yaml")
	yamlBody := fmt.Sprintf(`name: failing-roles
topology:
  roles:
    - name: forge
      sidecar: true
      binary: %q
      ports: { base: 0 }
      start: ["${binary}", "127.0.0.1:${port}", %q, "${data_dir}/ready"]
      ready: [%q, "${data_dir}/ready"]
    - name: server
      binary: %q
      ports: { base: 0, client_base: 0 }
      env:
        HELPER_NODE_ID: "server"
        HELPER_LOG_ERROR: "[ERROR] server orphan pipeline state detected"
      start: ["${binary}", "127.0.0.1:${port}", "127.0.0.1:${client_port}", "${addr_forge}", %q, "${data_dir}/ready"]
      ready: [%q, "${data_dir}/ready"]
    - name: agent
      binary: %q
      ports: { base: 0 }
      env:
        HELPER_NODE_ID: "agent"
      start: ["${binary}", "127.0.0.1:${port}", "${peer_proxy_to_server}", %q, "${data_dir}/ready"]
      ready: [%q, "${data_dir}/ready"]
nemesis:
  warmup: 80ms
  duration: 280ms
  interval: 100ms
  quiet_period: 120ms
  actions:
    - type: kill_node
      target: server
      restart_delay: 40ms
    - type: cut_link
      from: agent
      to: server
      mode: reset
check:
  kind: invariants
  command: [%q, %q]
  env:
    HELPER_FAIL_INVARIANT: "no_orphaned_pipelines"
known_bugs:
  - name: server-orphan-bug
    issue: "#9999"
    verdict: FAIL
    property: no_orphaned_pipelines
    log_regex: "server orphan pipeline state detected"
`, forgeBin, markers, readyFile, serverBin, markers, readyFile, agentBin, markers, readyFile, checkBin, markers)
	if err := os.WriteFile(cfgPath, []byte(yamlBody), 0o644); err != nil {
		t.Fatal(err)
	}
	adapter, err := LoadYAMLTarget(cfgPath)
	if err != nil {
		t.Fatalf("LoadYAMLTarget: %v", err)
	}
	bin, _, err := adapter.ResolveBinary("")
	if err != nil {
		t.Fatalf("ResolveBinary: %v", err)
	}
	res, err := runAdapterTrialContext(context.Background(), adapter, 7, bin, true)
	if err != nil {
		t.Fatalf("run: %v", err)
	}
	defer os.RemoveAll(res.dir)
	if res.verdict != "FAIL" || res.reason != "no_orphaned_pipelines" {
		t.Fatalf("got verdict=%s reason=%s, want FAIL/no_orphaned_pipelines", res.verdict, res.reason)
	}

	// Verify known_bugs log_regex matched server.log!
	class, matched := classifyKnown(res, adapter.knownBugs)
	if class != ClassKnownFail || matched.Name != "server-orphan-bug" {
		t.Fatalf("classifyKnown = (%v, %+v), want ClassKnownFail / server-orphan-bug", class, matched)
	}

	// Save bundle and inspect bundle.json, triage.json, copied logs, and ExplainBundle.
	bundleDir := filepath.Join(work, "bundle")
	facts := collectReplayFacts(res, bin)
	if err := writeReplayBundle(bundleDir, cfgPath, bin, adapter.Name(), 7, facts); err != nil {
		t.Fatalf("writeReplayBundle: %v", err)
	}
	if err := copyTrialLogs(bundleDir, res.dir, facts.Topology); err != nil {
		t.Fatalf("copyTrialLogs: %v", err)
	}

	// Check role_binaries SHA-256 in bundle.json.
	b, err := openReplayBundle(bundleDir)
	if err != nil {
		t.Fatalf("openReplayBundle: %v", err)
	}
	wantForgeSum, _ := fileSHA256(forgeBin)
	wantServerSum, _ := fileSHA256(serverBin)
	wantAgentSum, _ := fileSHA256(agentBin)
	if b.RoleBinaries["forge"] != wantForgeSum || b.RoleBinaries["server"] != wantServerSum || b.RoleBinaries["agent"] != wantAgentSum {
		t.Fatalf("role_binaries = %+v, want forge=%s server=%s agent=%s", b.RoleBinaries, wantForgeSum, wantServerSum, wantAgentSum)
	}
	if wantForgeSum == wantServerSum || wantServerSum == wantAgentSum {
		t.Fatalf("expected distinct wrapper checksums")
	}

	// Check triage.json uses role-named log sources.
	triageBytes := mustReadFile(t, filepath.Join(bundleDir, "triage.json"))
	var td triageDoc
	if err := json.Unmarshal(triageBytes, &td); err != nil {
		t.Fatalf("unmarshal triage.json: %v", err)
	}
	var sources []string
	for _, lt := range td.LogTails {
		sources = append(sources, lt.Source)
	}
	sort.Strings(sources)
	if strings.Join(sources, ",") != "agent.log,forge.log,server.log" {
		t.Fatalf("triage log_tails sources = %v, want [agent.log forge.log server.log]", sources)
	}

	// Check fuss explain renders kill_node server, cut_link agent -> server, and server.log clues.
	exp, err := ExplainBundle(bundleDir, ExplainOptions{})
	if err != nil {
		t.Fatalf("ExplainBundle: %v", err)
	}
	var tl []string
	for _, ev := range exp.Timeline {
		tl = append(tl, ev.Summary)
	}
	tlText := strings.Join(tl, "\n")
	if !strings.Contains(tlText, "kill_node server") && !strings.Contains(tlText, "cut_link agent -> server") {
		t.Fatalf("explain timeline missing role-named faults:\n%s", tlText)
	}
	foundServerClue := false
	for _, clue := range exp.LogClues {
		if clue.File == "server.log" && clue.Node == "server" && strings.Contains(clue.Line, "server orphan pipeline state detected") {
			foundServerClue = true
		}
	}
	if !foundServerClue {
		t.Fatalf("explain log clues missing server.log clue: %+v", exp.LogClues)
	}

	// Verify a synthetic cut_link agent -> server event formats cleanly in explain.
	if got := faultSummary(NemesisEvent{Action: "cut_link", Targets: []string{"agent", "server"}, Mode: "reset"}); got != "cut_link agent -> server mode=reset" {
		t.Fatalf("faultSummary(cut_link) = %q, want %q", got, "cut_link agent -> server mode=reset")
	}

	// Backward compatibility: strip role_binaries from bundle.json (v1.2.0 format)
	// and verify openReplayBundle + ExplainBundle still succeed cleanly.
	rawBundlePath := filepath.Join(bundleDir, "bundle.json")
	var rawMap map[string]any
	if err := json.Unmarshal(mustReadFile(t, rawBundlePath), &rawMap); err != nil {
		t.Fatal(err)
	}
	delete(rawMap, "role_binaries")
	patched, err := json.MarshalIndent(rawMap, "", "  ")
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(rawBundlePath, append(patched, '\n'), 0o644); err != nil {
		t.Fatal(err)
	}
	legacyB, err := openReplayBundle(bundleDir)
	if err != nil {
		t.Fatalf("openReplayBundle without role_binaries: %v", err)
	}
	if legacyB.RoleBinaries != nil {
		t.Fatalf("expected nil RoleBinaries for v1.2.0 bundle, got %+v", legacyB.RoleBinaries)
	}
	if _, err := ExplainBundle(bundleDir, ExplainOptions{}); err != nil {
		t.Fatalf("ExplainBundle without role_binaries: %v", err)
	}
}

func TestTopologyRoles_SidecarReadyFailureAbortsBeforeClusterStart(t *testing.T) {
	work := t.TempDir()
	markers := filepath.Join(work, "markers")
	forgeBin := writeRoleWrapper(t, work, "forge-bin", "sidecar")
	serverBin := writeRoleWrapper(t, work, "server-bin", "server")
	readyFile := writeFastReadyScript(t, work)

	cfgPath := filepath.Join(work, "sidecar-fail.yaml")
	yamlBody := fmt.Sprintf(`name: sidecar-fail
topology:
  roles:
    - name: forge
      sidecar: true
      binary: %q
      ports: { base: 0 }
      env:
        HELPER_FAIL_READY: "1"
      start: ["${binary}", "127.0.0.1:${port}", %q, "${data_dir}/ready"]
      ready:
        command: [%q, "${data_dir}/ready"]
        timeout: 150ms
    - name: server
      binary: %q
      ports: { base: 0, client_base: 0 }
      start: ["${binary}", "127.0.0.1:${port}", "127.0.0.1:${client_port}", "${addr_forge}", %q, "${data_dir}/ready"]
      ready: [%q, "${data_dir}/ready"]
`, forgeBin, markers, readyFile, serverBin, markers, readyFile)
	if err := os.WriteFile(cfgPath, []byte(yamlBody), 0o644); err != nil {
		t.Fatal(err)
	}
	adapter, err := LoadYAMLTarget(cfgPath)
	if err != nil {
		t.Fatalf("LoadYAMLTarget: %v", err)
	}
	bin, _, err := adapter.ResolveBinary("")
	if err != nil {
		t.Fatalf("ResolveBinary: %v", err)
	}
	_, err = runAdapterTrialContext(context.Background(), adapter, 1, bin, true)
	if err == nil || !strings.Contains(err.Error(), "sidecar failed ready") {
		t.Fatalf("expected sidecar ready failure error, got %v", err)
	}
	if _, statErr := os.Stat(filepath.Join(markers, "server.pids")); !os.IsNotExist(statErr) {
		t.Fatalf("server should never have started after sidecar failed ready")
	}
}

func TestTopologyRoles_PreCancelledContext(t *testing.T) {
	work := t.TempDir()
	forgeBin := writeRoleWrapper(t, work, "forge-bin", "sidecar")
	sleepBin := writeRoleWrapper(t, work, "sleep-bin", "sleep")
	cfgPath := filepath.Join(work, "cancel.yaml")
	yamlBody := fmt.Sprintf(`name: roles-cancel
topology:
  roles:
    - name: forge
      sidecar: true
      binary: %q
      ports: { base: 0 }
      start: ["${binary}", "127.0.0.1:${port}", "${dir}/m"]
    - name: server
      binary: %q
      ports: { base: 0 }
      start: ["${binary}", "127.0.0.1:${port}", "${dir}/m"]
`, forgeBin, sleepBin)
	if err := os.WriteFile(cfgPath, []byte(yamlBody), 0o644); err != nil {
		t.Fatal(err)
	}
	adapter, err := LoadYAMLTarget(cfgPath)
	if err != nil {
		t.Fatal(err)
	}
	bin, _, err := adapter.ResolveBinary("")
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	_, err = runAdapterTrialContext(ctx, adapter, 1, bin, true)
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("pre-cancelled ctx got err=%v, want context.Canceled", err)
	}
}

func TestTopologyRoles_LegacyNodesRegressionUnchanged(t *testing.T) {
	work := t.TempDir()
	sleepBin := writeRoleWrapper(t, work, "sleep-bin", "sleep")
	readyFile := writeFastReadyScript(t, work)
	checkBin := writeFastInvariantsScript(t, work)

	cfgPath := filepath.Join(work, "legacy.yaml")
	yamlBody := fmt.Sprintf(`name: legacy-nodes
binary:
  default: %q
topology:
  nodes: 2
  ports: { base: 0 }
  start: ["${binary}", "127.0.0.1:${port}", "${dir}/m", "${data_dir}/ready"]
  ready: [%q, "${data_dir}/ready"]
nemesis:
  warmup: 30ms
  duration: 150ms
  interval: 75ms
  quiet_period: 100ms
  actions:
    - type: kill_node
      target: node_0
      restart_delay: 20ms
check:
  kind: invariants
  command: [%q, "${dir}/m"]
`, sleepBin, readyFile, checkBin)
	if err := os.WriteFile(cfgPath, []byte(yamlBody), 0o644); err != nil {
		t.Fatalf("LoadYAMLTarget: %v", err)
	}
	adapter, err := LoadYAMLTarget(cfgPath)
	if err != nil {
		t.Fatalf("LoadYAMLTarget: %v", err)
	}
	bin, _, err := adapter.ResolveBinary("")
	if err != nil {
		t.Fatalf("ResolveBinary: %v", err)
	}
	res, err := runAdapterTrialContext(context.Background(), adapter, 1, bin, true)
	if err != nil {
		t.Fatalf("run: %v", err)
	}
	defer os.RemoveAll(res.dir)
	if res.verdict != "PASS" {
		t.Fatalf("verdict=%s problems=%v", res.verdict, res.problems)
	}
	if len(res.roleBinaries) != 0 {
		t.Fatalf("legacy nodes should not populate roleBinaries, got %+v", res.roleBinaries)
	}
	if len(res.topology) != 2 || res.topology[0].ID != "node_0" || res.topology[1].ID != "node_1" {
		t.Fatalf("unexpected legacy topology: %+v", res.topology)
	}
	if res.topology[0].Role != "" || res.topology[0].Sidecar {
		t.Fatalf("legacy node should have empty role and sidecar=false: %+v", res.topology[0])
	}
	bundleDir := filepath.Join(work, "legacy-bundle")
	facts := collectReplayFacts(res, bin)
	if err := writeReplayBundle(bundleDir, cfgPath, bin, adapter.Name(), 1, facts); err != nil {
		t.Fatal(err)
	}
	raw := string(mustReadFile(t, filepath.Join(bundleDir, "bundle.json")))
	if strings.Contains(raw, "role_binaries") || strings.Contains(raw, `"role":`) || strings.Contains(raw, `"sidecar":`) {
		t.Fatalf("legacy bundle.json should omit role fields:\n%s", raw)
	}
}

func TestTopologyRoles_ValidationErrors(t *testing.T) {
	cases := []struct {
		name    string
		yaml    string
		wantSub string
	}{
		{
			name: "mix nodes and roles",
			yaml: `name: bad
topology:
  nodes: 2
  roles:
    - name: server
      start: ["/bin/true"]
`,
			wantSub: "mutually exclusive",
		},
		{
			name: "negative nodes",
			yaml: `name: bad
topology:
  nodes: -1
`,
			wantSub: "topology.nodes must be >= 0",
		},
		{
			name: "top-level start with roles",
			yaml: `name: bad
topology:
  start: ["/bin/true"]
  roles:
    - name: server
      start: ["/bin/true"]
`,
			wantSub: "topology.start cannot be set",
		},
		{
			name: "top-level ports with roles",
			yaml: `name: bad
topology:
  ports: { base: 20000 }
  roles:
    - name: server
      start: ["/bin/true"]
`,
			wantSub: "topology.ports cannot be set",
		},
		{
			name: "duplicate role names",
			yaml: `name: bad
topology:
  roles:
    - name: server
      start: ["/bin/true"]
    - name: server
      start: ["/bin/true"]
`,
			wantSub: "duplicate role name",
		},
		{
			name: "uppercase role name",
			yaml: `name: bad
topology:
  roles:
    - name: Server
      start: ["/bin/true"]
`,
			wantSub: "must match",
		},
		{
			name: "whitespace padded role name",
			yaml: `name: bad
topology:
  roles:
    - name: " server "
      start: ["/bin/true"]
`,
			wantSub: "without whitespace",
		},
		{
			name: "reserved role name random",
			yaml: `name: bad
topology:
  roles:
    - name: random
      start: ["/bin/true"]
`,
			wantSub: "reserved keyword",
		},
		{
			name: "reserved role name leader",
			yaml: `name: bad
topology:
  roles:
    - name: leader
      start: ["/bin/true"]
`,
			wantSub: "reserved keyword",
		},
		{
			name: "count zero",
			yaml: `name: bad
topology:
  roles:
    - name: server
      count: 0
      start: ["/bin/true"]
`,
			wantSub: "count must be >= 1",
		},
		{
			name: "count negative",
			yaml: `name: bad
topology:
  roles:
    - name: server
      count: -2
      start: ["/bin/true"]
`,
			wantSub: "count must be >= 1",
		},
		{
			name: "only sidecars",
			yaml: `name: bad
topology:
  roles:
    - name: forge
      sidecar: true
      start: ["/bin/true"]
`,
			wantSub: "at least one non-sidecar role",
		},
		{
			name: "sidecar with client_via_proxy",
			yaml: `name: bad
topology:
  roles:
    - name: forge
      sidecar: true
      client_via_proxy: true
      start: ["/bin/true"]
    - name: server
      start: ["/bin/true"]
`,
			wantSub: "sidecar role cannot enable client_via_proxy",
		},
		{
			name: "generated node ID collision with single role",
			yaml: `name: bad
topology:
  roles:
    - name: worker
      count: 2
      start: ["/bin/true"]
    - name: worker_0
      start: ["/bin/true"]
`,
			wantSub: "collides",
		},
		{
			name: "generated node ID collision with multi role name",
			yaml: `name: bad
topology:
  roles:
    - name: worker
      count: 2
      start: ["/bin/true"]
    - name: worker_0
      count: 2
      start: ["/bin/true"]
`,
			wantSub: "collides with role",
		},
		{
			name: "overlapping static ports across roles",
			yaml: `name: bad
topology:
  roles:
    - name: server
      count: 2
      ports: { base: 24000 }
      start: ["/bin/true"]
    - name: agent
      ports: { base: 24001 }
      start: ["/bin/true"]
`,
			wantSub: "overlap",
		},
		{
			name: "overlapping base and client_base across roles",
			yaml: `name: bad
topology:
  roles:
    - name: server
      ports: { base: 24100, client_base: 24105 }
      start: ["/bin/true"]
    - name: agent
      ports: { base: 24105 }
      start: ["/bin/true"]
`,
			wantSub: "overlap",
		},
		{
			name: "target unknown role",
			yaml: `name: bad
topology:
  roles:
    - name: server
      start: ["/bin/true"]
nemesis:
  duration: 1s
  interval: 500ms
  actions:
    - type: kill_node
      target: ghost
`,
			wantSub: "unknown node or role",
		},
		{
			name: "target sidecar with cut_link",
			yaml: `name: bad
topology:
  roles:
    - name: forge
      sidecar: true
      start: ["/bin/true"]
    - name: server
      start: ["/bin/true"]
nemesis:
  duration: 1s
  interval: 500ms
  actions:
    - type: cut_link
      from: forge
      to: server
      mode: reset
`,
			wantSub: "sidecar role has no peer proxy links",
		},
		{
			name: "target sidecar with isolate_node",
			yaml: `name: bad
topology:
  roles:
    - name: forge
      sidecar: true
      start: ["/bin/true"]
    - name: server
      start: ["/bin/true"]
nemesis:
  duration: 1s
  interval: 500ms
  actions:
    - type: isolate_node
      target: forge
      mode: reset
`,
			wantSub: "cannot target sidecar",
		},
		{
			name: "target sidecar with power_cut",
			yaml: `name: bad
topology:
  crash_fs: true
  roles:
    - name: forge
      sidecar: true
      start: ["/bin/true"]
    - name: server
      start: ["/bin/true"]
nemesis:
  duration: 1s
  interval: 500ms
  actions:
    - type: power_cut
      target: forge
`,
			wantSub: "cannot target sidecar",
		},
		{
			name: "cut_link same single-instance role",
			yaml: `name: bad
topology:
  roles:
    - name: server
      start: ["/bin/true"]
    - name: agent
      start: ["/bin/true"]
nemesis:
  duration: 1s
  interval: 500ms
  actions:
    - type: cut_link
      from: server
      to: server
      mode: reset
`,
			wantSub: "same node",
		},
		{
			name: "unknown field in role rejected by KnownFields",
			yaml: `name: bad
topology:
  roles:
    - name: server
      bogus_key: 123
      start: ["/bin/true"]
`,
			wantSub: "not found",
		},
		{
			name: "unknown field in ready mapping rejected",
			yaml: `name: bad
topology:
  roles:
    - name: server
      start: ["/bin/true"]
      ready:
        command: ["/bin/true"]
        bogus: true
`,
			wantSub: "not found",
		},
	}

	dir := t.TempDir()
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			p := filepath.Join(dir, strings.ReplaceAll(tc.name, " ", "_")+".yaml")
			if err := os.WriteFile(p, []byte(tc.yaml), 0o644); err != nil {
				t.Fatal(err)
			}
			_, err := LoadYAMLTarget(p)
			if err == nil {
				t.Fatalf("expected load error containing %q, got nil", tc.wantSub)
			}
			if !strings.Contains(err.Error(), tc.wantSub) {
				t.Fatalf("error = %q, want substring %q", err.Error(), tc.wantSub)
			}
		})
	}
}

func TestTopologyRoles_UnsetRoleBinaryEnvFailsCleanly(t *testing.T) {
	dir := t.TempDir()
	p := filepath.Join(dir, "unset-bin.yaml")
	yamlBody := `name: unset-bin
topology:
  roles:
    - name: server
      binary: "${FUSS_TEST_UNSET_ROLE_BIN_VAR_98765}"
      start: ["${binary}"]
`
	if err := os.WriteFile(p, []byte(yamlBody), 0o644); err != nil {
		t.Fatal(err)
	}
	adapter, err := LoadYAMLTarget(p)
	if err != nil {
		t.Fatalf("LoadYAMLTarget: %v", err)
	}
	if _, _, err := adapter.ResolveBinary(""); err == nil || !strings.Contains(err.Error(), "expanded to empty path") {
		t.Fatalf("expected empty env binary error, got %v", err)
	}
}

func mustReadFile(t *testing.T, path string) []byte {
	t.Helper()
	b, err := os.ReadFile(path)
	if err != nil {
		t.Fatalf("read %s: %v", path, err)
	}
	return b
}

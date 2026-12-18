package engine

import (
	"fmt"
	"net"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"
)

func TestDynamicPortRange(t *testing.T) {
	const count = 256
	seen := make(map[int]struct{}, count)
	leases := make([]portLease, 0, count)
	lns := make([]net.Listener, 0, count)
	defer func() {
		closeListeners(lns)
		releasePortLeases(leases)
	}()

	for i := range count {
		lease, ln, err := freePort()
		if err != nil {
			t.Fatalf("alloc %d: %v", i, err)
		}
		lns = append(lns, ln)
		leases = append(leases, lease)
		p := lease.port
		if p < firstDynamicPort || p > lastDynamicPort {
			t.Fatalf("port %d outside [%d, %d]", p, firstDynamicPort, lastDynamicPort)
		}
		if _, dup := seen[p]; dup {
			t.Fatalf("duplicate port %d", p)
		}
		seen[p] = struct{}{}
	}
	closeListeners(lns)
	lns = nil
	releasePortLeases(leases)
	leases = nil

	if got := defaultPortAllocator.reservedCount(); got != 0 {
		t.Fatalf("reservedCount after release = %d, want 0", got)
	}
}

func findFreeContiguousWindow(t *testing.T, size int) int {
	t.Helper()
	for base := firstDynamicPort; base+size-1 <= lastDynamicPort; base += size {
		var lns []net.Listener
		ok := true
		for i := range size {
			port := base + i
			if defaultPortAllocator.isReserved(port) {
				ok = false
				break
			}
			portStr := strconv.Itoa(port)
			ln4, err := net.Listen("tcp4", net.JoinHostPort("127.0.0.1", portStr))
			if err != nil {
				ok = false
				break
			}
			lns = append(lns, ln4)
			ln6, err6 := net.Listen("tcp6", net.JoinHostPort("::1", portStr))
			if err6 == nil {
				lns = append(lns, ln6)
			} else if !isIPv6Unavailable(err6) {
				ok = false
				break
			}
		}
		closeListeners(lns)
		if ok {
			return base
		}
	}
	t.Fatalf("could not find %d contiguous free ports in %d-%d", size, firstDynamicPort, lastDynamicPort)
	return 0
}

func TestDynamicPortSkipsOSOccupiedAndExhaustion(t *testing.T) {
	base := findFreeContiguousWindow(t, 4)
	alloc := newPortAllocator(base, base+3)
	alloc.cursor = base

	// Occupy the first port directly on the OS without reserving in alloc.
	occupied, err := net.Listen("tcp4", net.JoinHostPort("127.0.0.1", strconv.Itoa(base)))
	if err != nil {
		t.Fatalf("occupy %d: %v", base, err)
	}
	defer occupied.Close()

	var lns []net.Listener
	var leases []portLease
	defer func() {
		closeListeners(lns)
		alloc.releaseLeases(leases)
	}()

	for i := range 3 {
		lease, ln, err := alloc.allocListener()
		if err != nil {
			t.Fatalf("alloc %d: %v", i, err)
		}
		lns = append(lns, ln)
		leases = append(leases, lease)
		if lease.port == base {
			t.Fatalf("allocator handed out OS-occupied port %d", base)
		}
		if lease.port < base || lease.port > base+3 {
			t.Fatalf("port %d outside test window [%d, %d]", lease.port, base, base+3)
		}
	}

	// Fourth allocation must fail clearly rather than falling back to :0.
	if lease, ln, err := alloc.allocListener(); err == nil {
		_ = ln.Close()
		lease.release()
		t.Fatalf("expected exhaustion error, got port %d", lease.port)
	} else if !strings.Contains(err.Error(), "no free dynamic port") {
		t.Fatalf("unexpected exhaustion error: %v", err)
	}
}

func TestDynamicPortSkipsBusyIPv6Loopback(t *testing.T) {
	probe6, err := net.Listen("tcp6", "[::1]:0")
	if err != nil {
		if isIPv6Unavailable(err) {
			t.Skipf("IPv6 loopback unavailable: %v", err)
		}
		t.Fatalf("probe tcp6 [::1]:0: %v", err)
	}
	_ = probe6.Close()

	base := findFreeContiguousWindow(t, 2)
	occupied6, err := net.Listen("tcp6", net.JoinHostPort("::1", strconv.Itoa(base)))
	if err != nil {
		t.Fatalf("bind tcp6 [::1]:%d: %v", base, err)
	}
	defer occupied6.Close()

	alloc := newPortAllocator(base, base+1)
	alloc.cursor = base

	lease, ln, err := alloc.allocListener()
	if err != nil {
		t.Fatalf("allocListener with busy [::1]:%d: %v", base, err)
	}
	defer func() {
		_ = ln.Close()
		lease.release()
	}()

	if lease.port != base+1 {
		t.Fatalf("allocated port = %d, want %d (must skip IPv6-occupied %d)", lease.port, base+1, base)
	}
	if alloc.isReserved(base) {
		t.Fatalf("IPv6-occupied port %d leaked into reserved map", base)
	}
	if !alloc.isReserved(base + 1) {
		t.Fatalf("allocated port %d missing from reserved map", base+1)
	}

	// No other free port remains in [base, base+1].
	if extra, lnExtra, err := alloc.allocListener(); err == nil {
		_ = lnExtra.Close()
		extra.release()
		t.Fatalf("expected exhaustion error, got port %d", extra.port)
	}
	if alloc.isReserved(base) {
		t.Fatalf("IPv6-occupied port %d leaked after exhaustion scan", base)
	}
}

func TestPortLeaseABASafety(t *testing.T) {
	base := findFreeContiguousWindow(t, 2)
	alloc := newPortAllocator(base, base+1)
	alloc.cursor = base

	// Caller 1 allocates lease L1 for port P, then releases L1.
	l1, ln1, err := alloc.allocListener()
	if err != nil {
		t.Fatalf("alloc L1: %v", err)
	}
	p := l1.port
	_ = ln1.Close()
	l1.release()
	if alloc.reservedCount() != 0 {
		t.Fatalf("reservedCount after L1 release = %d, want 0", alloc.reservedCount())
	}

	// Caller 2 acquires lease L2 for the exact same port P.
	l2s, err := alloc.reserveFixed([]int{p})
	if err != nil {
		t.Fatalf("reserveFixed(%d): %v", p, err)
	}
	if len(l2s) != 1 || l2s[0].token == l1.token {
		t.Fatalf("expected distinct token for L2, got L1=%d L2=%v", l1.token, l2s)
	}

	// Caller 1 releases stale L1 again (both direct and batch release).
	l1.release()
	alloc.releaseLeases([]portLease{l1})
	releasePortLeases([]portLease{l1})

	// Port P must remain reserved by Caller 2.
	if got := alloc.reservedCount(); got != 1 {
		t.Fatalf("reservedCount after stale L1 re-release = %d, want 1", got)
	}
	if !alloc.isReserved(p) {
		t.Fatalf("stale L1 re-release evicted Caller 2's reservation on port %d", p)
	}
	if _, err := alloc.reserveFixed([]int{p}); err == nil {
		t.Fatalf("third reserveFixed(%d) succeeded while Caller 2 still held L2", p)
	}

	// Only releasing L2 frees port P.
	alloc.releaseLeases(l2s)
	if got := alloc.reservedCount(); got != 0 {
		t.Fatalf("reservedCount after L2 release = %d, want 0", got)
	}
	if alloc.isReserved(p) {
		t.Fatalf("port %d still reserved after L2 release", p)
	}
}

func TestDynamicPortConcurrentUniqueness(t *testing.T) {
	const (
		goroutines   = 16
		portsPerTask = 8
	)
	var (
		wg      sync.WaitGroup
		mu      sync.Mutex
		active  = make(map[int]struct{}, goroutines*portsPerTask)
		errCh   = make(chan error, goroutines)
		barrier = make(chan struct{})
	)

	// Start barrier so all goroutines allocate concurrently, then hold briefly
	// while verifying global uniqueness before releasing.
	var readyWG sync.WaitGroup
	readyWG.Add(goroutines)

	for g := range goroutines {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			var localLeases []portLease
			var localLns []net.Listener
			defer func() {
				closeListeners(localLns)
				releasePortLeases(localLeases)
			}()
			for range portsPerTask {
				lease, ln, err := freePort()
				if err != nil {
					readyWG.Done()
					errCh <- fmt.Errorf("goroutine %d: %w", id, err)
					return
				}
				p := lease.port
				if p < firstDynamicPort || p > lastDynamicPort {
					_ = ln.Close()
					lease.release()
					readyWG.Done()
					errCh <- fmt.Errorf("goroutine %d: port %d out of range", id, p)
					return
				}
				localLeases = append(localLeases, lease)
				localLns = append(localLns, ln)
				mu.Lock()
				if _, dup := active[p]; dup {
					mu.Unlock()
					readyWG.Done()
					errCh <- fmt.Errorf("goroutine %d: concurrent duplicate port %d", id, p)
					return
				}
				active[p] = struct{}{}
				mu.Unlock()
			}
			readyWG.Done()
			<-barrier
		}(g)
	}

	readyWG.Wait()
	time.Sleep(15 * time.Millisecond)
	close(barrier)
	wg.Wait()
	close(errCh)

	for err := range errCh {
		t.Fatal(err)
	}
	if len(active) != goroutines*portsPerTask {
		t.Fatalf("allocated %d unique ports, want %d", len(active), goroutines*portsPerTask)
	}
	if got := defaultPortAllocator.reservedCount(); got != 0 {
		t.Fatalf("reservedCount after concurrent release = %d, want 0", got)
	}
}

func TestDynamicPortReleaseWrapAroundAndFixedReservation(t *testing.T) {
	base := findFreeContiguousWindow(t, 4)
	alloc := newPortAllocator(base, base+3)
	alloc.cursor = base

	// 0-element and invalid boundary checks.
	alloc.releaseLeases(nil)
	alloc.releaseLeases([]portLease{})
	alloc.releaseLease(portLease{})
	releasePortLeases(nil)
	if leases, err := alloc.reserveFixed(nil); err != nil || len(leases) != 0 {
		t.Fatalf("reserveFixed(nil) = (%v, %v), want empty nil", leases, err)
	}
	invalid := newPortAllocator(0, -1)
	if _, _, err := invalid.allocListener(); err == nil {
		t.Fatal("invalid range should fail")
	}

	// Fill all 4 slots in order.
	lns := make([]net.Listener, 4)
	leases := make([]portLease, 4)
	for i := range 4 {
		lease, ln, err := alloc.allocListener()
		if err != nil {
			t.Fatalf("alloc %d: %v", i, err)
		}
		leases[i] = lease
		lns[i] = ln
	}
	defer func() {
		closeListeners(lns)
		alloc.releaseLeases(leases)
	}()

	// All 4 reserved -> 5th fails.
	if _, _, err := alloc.allocListener(); err == nil {
		t.Fatal("expected exhaustion when all 4 ports reserved")
	}

	// Release slot 1 only; next allocation must wrap around and return slot 1's
	// port without double-issuing any still-reserved port.
	_ = lns[1].Close()
	lns[1] = nil
	leases[1].release()

	reused, lnReused, err := alloc.allocListener()
	if err != nil {
		t.Fatalf("re-alloc after release: %v", err)
	}
	defer func() {
		_ = lnReused.Close()
		reused.release()
	}()
	if reused.port != leases[1].port {
		t.Fatalf("reallocated port = %d, want %d", reused.port, leases[1].port)
	}
	// Stale release of leases[1] must not evict reused.
	leases[1].release()
	if !alloc.isReserved(reused.port) {
		t.Fatalf("stale release evicted reused lease on port %d", reused.port)
	}

	// reserveFixed rejects duplicate or already-reserved ports atomically.
	if _, err := alloc.reserveFixed([]int{base + 10, base + 10}); err == nil {
		t.Fatal("reserveFixed should reject duplicate ports")
	}
	if alloc.isReserved(base + 10) {
		t.Fatal("duplicate reserveFixed leaked reservation")
	}
	if _, err := alloc.reserveFixed([]int{base + 10, leases[0].port}); err == nil {
		t.Fatal("reserveFixed should reject already-reserved port")
	}
	if alloc.isReserved(base + 10) {
		t.Fatal("failed reserveFixed leaked partial reservation")
	}
}

func TestDynamicPortPartialStartupCleanup(t *testing.T) {
	before := defaultPortAllocator.reservedCount()
	// Sidecar starts and passes readiness, then cluster role fails cmd.Start()
	// after all node, named, client, and peer/client proxy ports are allocated.
	cfgPath := writeYAML(t, `
name: partial-startup-port-cleanup
topology:
  roles:
    - name: sidecar
      sidecar: true
      count: 1
      ports: { base: 0, client_base: 0, names: ["extra"] }
      start:
        - /bin/sh
        - -c
        - 'echo ready > "${dir}/sidecar.ready"; sleep 30'
      ready: { file: "${dir}/sidecar.ready", timeout: 2s }
    - name: worker
      count: 2
      ports: { base: 0, client_base: 0, names: ["metrics"] }
      client_via_proxy: true
      start: ["/nonexistent-fuss-test-binary"]
      ready: { file: "${dir}/never-created", timeout: 2s }
  stop_grace: 200ms
nemesis:
  duration: 50ms
  interval: 25ms
  actions: [{ type: heal_all }]
`)
	y, err := LoadYAMLTarget(cfgPath)
	if err != nil {
		t.Fatalf("LoadYAMLTarget: %v", err)
	}
	tr := NewBaseTrial(1, t.TempDir(), "/bin/sh", "partial")
	logFile, err := os.Create(filepath.Join(tr.Dir(), "target.log"))
	if err != nil {
		t.Fatal(err)
	}
	defer logFile.Close()

	if cmd, err := y.startTopology(tr, logFile); err == nil {
		if rt, ok := tr.Data()["topology"].(*topologyRuntime); ok {
			_ = y.stopTopology(rt)
		}
		if cmd != nil && cmd.Process != nil {
			_ = cmd.Process.Kill()
		}
		t.Fatal("expected startTopology to fail when worker start binary is missing")
	}
	if after := defaultPortAllocator.reservedCount(); after != before {
		t.Fatalf("reservedCount after partial-startup failure = %d, want %d", after, before)
	}

	// Also verify a sidecar exiting before ready releases every reserved port.
	cfgSidecarFail := writeYAML(t, `
name: sidecar-exit-port-cleanup
topology:
  roles:
    - name: sidecar
      sidecar: true
      count: 1
      ports: { base: 0, client_base: 0 }
      start: ["/bin/sh", "-c", "exit 1"]
      ready: { file: "${dir}/sidecar.ready", timeout: 2s }
    - name: worker
      count: 2
      ports: { base: 0, client_base: 0 }
      client_via_proxy: true
      start: ["/bin/sh", "-c", "sleep 30"]
      ready: { file: "${dir}/worker.ready", timeout: 2s }
  stop_grace: 200ms
nemesis:
  duration: 50ms
  interval: 25ms
  actions: [{ type: heal_all }]
`)
	y2, err := LoadYAMLTarget(cfgSidecarFail)
	if err != nil {
		t.Fatalf("LoadYAMLTarget(sidecar-fail): %v", err)
	}
	tr2 := NewBaseTrial(2, t.TempDir(), "/bin/sh", "partial-sidecar")
	logFile2, err := os.Create(filepath.Join(tr2.Dir(), "target.log"))
	if err != nil {
		t.Fatal(err)
	}
	defer logFile2.Close()
	if cmd, err := y2.startTopology(tr2, logFile2); err == nil {
		if rt, ok := tr2.Data()["topology"].(*topologyRuntime); ok {
			_ = y2.stopTopology(rt)
		}
		if cmd != nil && cmd.Process != nil {
			_ = cmd.Process.Kill()
		}
		t.Fatal("expected startTopology to fail when sidecar exits before ready")
	}
	if after := defaultPortAllocator.reservedCount(); after != before {
		t.Fatalf("reservedCount after sidecar-exit failure = %d, want %d", after, before)
	}
}

func TestMultiRoleDynamicPortsParallelJobs(t *testing.T) {
	recordDir := t.TempDir()
	t.Setenv("FUSS_PORT_RECORD_DIR", recordDir)
	t.Setenv("TMPDIR", t.TempDir())

	cfgPath := writeYAML(t, `
name: multi-role-dynamic-ports
topology:
  roles:
    - name: db
      sidecar: true
      count: 1
      ports: { base: 0, client_base: 0, names: ["extra"] }
      start:
        - /bin/sh
        - -c
        - |
          printf '%s %s %s\n' "${port}" "${client_port}" "${port_extra}" >> "$FUSS_PORT_RECORD_DIR/ports-${FUSS_SEED}.txt"
          echo ready > "${data_dir}/ready"
          trap 'exit 0' TERM
          sleep 30 &
          wait
      ready: { file: "${data_dir}/ready", timeout: 3s }
    - name: node
      count: 2
      ports: { base: 0, client_base: 0, names: ["extra"] }
      client_via_proxy: true
      start:
        - /bin/sh
        - -c
        - |
          printf '%s %s %s %s %s\n' "${port}" "${client_port}" "${port_extra}" "${client_proxy}" "${peers}" >> "$FUSS_PORT_RECORD_DIR/ports-${FUSS_SEED}.txt"
          echo ready > "${data_dir}/ready"
          trap 'exit 0' TERM
          sleep 30 &
          wait
      ready: { file: "${data_dir}/ready", timeout: 3s }
  stop_grace: 200ms
nemesis:
  duration: 60ms
  interval: 30ms
  actions: [{ type: heal_all }]
check:
  file_count: { glob: "${dir}/missing-marker", as: missing }
  rules:
    - if: { missing_gt: 0 }
      verdict: FAIL
    - else: PASS
`)
	y, err := LoadYAMLTarget(cfgPath)
	if err != nil {
		t.Fatalf("LoadYAMLTarget: %v", err)
	}
	if y.cfg.Topology.hasFixedPorts() {
		t.Fatal("all-zero ports should not report hasFixedPorts() == true")
	}

	const trials = 4
	code, stdout, stderr := callCLI(t, "-target-config", cfgPath, "-target", "/bin/sh", "-json", "-seed", "1", "-n", "4", "-jobs", "4")
	if code != exitPass {
		t.Fatalf("exit = %d, want %d\nstdout:\n%s\nstderr:\n%s", code, exitPass, stdout, stderr)
	}
	summary := summaryObject(t, stdout)
	if summary["pass"] != float64(trials) || summary["fail"] != float64(0) || summary["inconclusive"] != float64(0) {
		t.Fatalf("summary = %v, want %d pass, 0 fail, 0 inconclusive", summary, trials)
	}
	if got := defaultPortAllocator.reservedCount(); got != 0 {
		t.Fatalf("reservedCount after parallel trials = %d, want 0", got)
	}

	// Verify every recorded node port, named port, client port, client proxy,
	// and peer proxy across all 4 trials landed inside [20000, 32767].
	entries, err := os.ReadDir(recordDir)
	if err != nil {
		t.Fatal(err)
	}
	if len(entries) == 0 {
		t.Fatal("no port record files written")
	}
	checkedPorts := 0
	for _, entry := range entries {
		data, err := os.ReadFile(filepath.Join(recordDir, entry.Name()))
		if err != nil {
			t.Fatal(err)
		}
		for _, tok := range strings.Fields(string(data)) {
			for _, part := range strings.Split(tok, ",") {
				part = strings.TrimSpace(part)
				if part == "" {
					continue
				}
				portStr := part
				if strings.Contains(part, ":") {
					_, p, err := net.SplitHostPort(part)
					if err != nil {
						t.Fatalf("parse host:port %q: %v", part, err)
					}
					portStr = p
				}
				p, err := strconv.Atoi(portStr)
				if err != nil {
					t.Fatalf("parse port %q: %v", part, err)
				}
				if p < firstDynamicPort || p > lastDynamicPort {
					t.Fatalf("%s recorded port %d outside [%d, %d] (raw=%q)", entry.Name(), p, firstDynamicPort, lastDynamicPort, part)
				}
				checkedPorts++
			}
		}
	}
	// Each of 4 trials records:
	//   db: 3 ports (port, client_port, port_extra)
	//   node_0 + node_1: 2 * 5 ports (port, client_port, port_extra, client_proxy, peer_proxy)
	// Total >= 4 * 13 = 52 port values.
	if checkedPorts < trials*13 {
		t.Fatalf("checked only %d ports, want at least %d", checkedPorts, trials*13)
	}
}

func TestStaticPortsUnaffected(t *testing.T) {
	cfgPath := writeYAML(t, `
name: static-ports-check
topology:
  roles:
    - name: server
      count: 2
      ports: { base: 26400, client_base: 26410 }
      start: ["/bin/sh", "-c", "sleep 1"]
      ready: { file: "${data_dir}/ready" }
nemesis:
  duration: 20ms
  interval: 10ms
  actions: [{ type: heal_all }]
`)
	y, err := LoadYAMLTarget(cfgPath)
	if err != nil {
		t.Fatalf("LoadYAMLTarget: %v", err)
	}
	if !y.cfg.Topology.hasFixedPorts() {
		t.Fatal("explicit base=26400 should report hasFixedPorts() == true")
	}
	if _, fixed := trialPortLock(y, 1); !fixed {
		t.Fatal("trialPortLock should report fixed == true for static ports")
	}
	ports, _, held, leases, err := y.allocateNodePorts(2)
	if err != nil {
		t.Fatalf("allocateNodePorts: %v", err)
	}
	defer func() {
		closeListeners(held)
		releasePortLeases(leases)
	}()
	if len(held) != 0 || len(leases) != 0 {
		t.Fatalf("static ports should not create dynamic probes/leases, got held=%d leases=%d", len(held), len(leases))
	}
	if len(ports) != 2 || ports[0] != 26400 || ports[1] != 26401 {
		t.Fatalf("ports = %v, want [26400 26401]", ports)
	}
}

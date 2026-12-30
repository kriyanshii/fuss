package engine

import (
	"encoding/json"
	"errors"
	"fmt"
	"math/rand"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"syscall"
	"testing"
	"time"
)

func TestGracefulStopValidation(t *testing.T) {
	base := `
name: graceful-val
topology:
  nodes: 1
  start: ["/bin/sleep", "60"]
nemesis:
  duration: 50ms
  interval: 30ms
  actions:
    - %s
`
	valid := []struct {
		name      string
		action    string
		wantGrace time.Duration
		wantDelay time.Duration
	}{
		{"default grace", `{ type: graceful_stop, target: "0" }`, 2 * time.Second, 0},
		{"explicit grace and delay", `{ type: graceful_stop, target: random, grace_timeout: 150ms, restart_delay: 20ms }`, 150 * time.Millisecond, 20 * time.Millisecond},
		{"zero grace", `{ type: graceful_stop, target: "0", grace_timeout: 0s }`, 0, 0},
	}
	for _, tc := range valid {
		t.Run(tc.name, func(t *testing.T) {
			y, err := LoadYAMLTarget(writeYAML(t, fmt.Sprintf(base, tc.action)))
			if err != nil {
				t.Fatalf("unexpected error: %v", err)
			}
			got := y.cfg.Nemesis.Actions[0]
			if got.graceFor != tc.wantGrace || got.restartDelay != tc.wantDelay {
				t.Fatalf("got grace=%v delay=%v; want grace=%v delay=%v", got.graceFor, got.restartDelay, tc.wantGrace, tc.wantDelay)
			}
		})
	}

	invalid := []struct {
		name    string
		action  string
		wantErr string
	}{
		{"negative grace", `{ type: graceful_stop, target: "0", grace_timeout: -1s }`, "must be >= 0"},
		{"bad grace", `{ type: graceful_stop, target: "0", grace_timeout: nope }`, "grace_timeout"},
		{"negative restart", `{ type: graceful_stop, target: "0", restart_delay: -5ms }`, "must be >= 0"},
		{"missing target", `{ type: graceful_stop }`, "requires target"},
		{"grace on kill_node", `{ type: kill_node, target: "0", grace_timeout: 1s }`, "grace_timeout is only valid on graceful_stop"},
		{"scope rejected", `{ type: graceful_stop, target: "0", scope: all }`, "does not support scope"},
	}
	for _, tc := range invalid {
		t.Run(tc.name, func(t *testing.T) {
			_, err := LoadYAMLTarget(writeYAML(t, fmt.Sprintf(base, tc.action)))
			if err == nil || !strings.Contains(err.Error(), tc.wantErr) {
				t.Fatalf("err = %v; want substring %q", err, tc.wantErr)
			}
		})
	}
}

func TestGracefulStopCleanTrapAndRestart(t *testing.T) {
	const scenario = `
name: graceful-clean
binary:
  default: sh
topology:
  nodes: 1
  data_dir: "${dir}/node${i}"
  ports: { base: 0 }
  start:
    - /bin/sh
    - -c
    - |
      trap 'printf stopped > "${data_dir}/shutdown"; exit 0' TERM
      printf 'boot\n' >> "${data_dir}/boots"
      printf up > "${data_dir}/ready"
      while :; do sleep 0.05; done
  ready:
    file: "${data_dir}/ready"
    contains: up
    timeout: 2s
  stop_grace: 200ms
nemesis:
  warmup: 20ms
  duration: 80ms
  interval: 80ms
  quiet_period: 80ms
  actions:
    - { type: graceful_stop, target: "0", grace_timeout: 500ms, restart_delay: 0s }
properties:
  sometimes:
    - fault_action_fired: {action: graceful_stop}
      min_hits: 1
check:
  command:
    command: ["/bin/sh", "-c", "test -f \"${dir}/node0/shutdown\" && grep -c '^boot$' \"${dir}/node0/boots\""]
    as: boots
  rules:
    - if: { boots_contains: "2" }
      verdict: PASS
    - else: FAIL
`
	t.Setenv("TMPDIR", t.TempDir())
	bundle := filepath.Join(t.TempDir(), "bundle")
	cfg := writeYAML(t, scenario)
	code, stdout, stderr := callCLI(t, "-target-config", cfg, "-target", "/bin/sh", "-json", "-seed", "1", "-n", "1", "-save-bundle", bundle)
	if code != exitPass {
		t.Fatalf("exit %d\nstdout:\n%s\nstderr:\n%s", code, stdout, stderr)
	}
	if !trialSometimesHit(t, stdout, "fault_action_fired_graceful_stop") {
		t.Fatalf("missing graceful_stop hit in -json:\n%s", stdout)
	}
	var events []NemesisEvent
	if err := json.Unmarshal(readTestFile(t, filepath.Join(bundle, "nemesis_events.json")), &events); err != nil {
		t.Fatal(err)
	}
	ev := findNemesisAction(t, events, "graceful_stop")
	if !strings.Contains(ev.Details, "escalated_to_sigkill=false") {
		t.Fatalf("clean stop details = %q", ev.Details)
	}
	if !strings.Contains(ev.Details, "exit_status=0") {
		t.Fatalf("clean stop missing exit_status=0: %q", ev.Details)
	}
	if !nemesisActionFired(ev) {
		t.Fatalf("clean graceful_stop did not fire: %+v", ev)
	}

	code, stdout, stderr = callCLI(t, "-replay-bundle", bundle, "-target", "/bin/sh")
	if code != exitPass {
		t.Fatalf("replay exit %d\nstdout:\n%s\nstderr:\n%s", code, stdout, stderr)
	}
}

func TestGracefulStopEscalatesToSIGKILL(t *testing.T) {
	y := &YAMLAdapter{cfg: yamlTarget{Topology: yamlTopology{StopGrace: "50ms"}}}
	rt, pid := spawnGracefulNode(t, y, true)
	t.Cleanup(func() { _ = y.stopTopology(rt) })

	detail := y.gracefulStopLater(rt, 0, 150*time.Millisecond, 0)
	if strings.Contains(detail, "error=") {
		t.Fatalf("gracefulStopLater: %q", detail)
	}
	if !strings.Contains(detail, "escalated_to_sigkill=true") {
		t.Fatalf("expected SIGKILL escalation, got %q", detail)
	}
	if !strings.Contains(detail, "restarted") {
		t.Fatalf("expected restart, got %q", detail)
	}
	rt.mu.Lock()
	dead, newPID := rt.Nodes[0].dead, rt.Nodes[0].PID
	rt.mu.Unlock()
	if dead || newPID == 0 || newPID == pid {
		t.Fatalf("node did not restart: dead=%t old=%d new=%d", dead, pid, newPID)
	}
	if err := syscall.Kill(-pid, 0); !errors.Is(err, syscall.ESRCH) {
		if gone, inspected := processGroupOnlyZombies(pid); !inspected || !gone {
			t.Fatalf("old process group %d still alive: %v", pid, err)
		}
	}
}

func TestGracefulStopPreservesCrashFS(t *testing.T) {
	y := &YAMLAdapter{cfg: yamlTarget{Topology: yamlTopology{CrashFS: true, StopGrace: "20ms"}}}
	rt, _ := spawnGracefulNode(t, y, false)
	fake := &fakeCrashFS{}
	rt.crashMounts = []nodeCrashFS{fake}
	t.Cleanup(func() { _ = y.stopTopology(rt) })

	detail := y.gracefulStopLater(rt, 0, 200*time.Millisecond, 0)
	if strings.Contains(detail, "error=") {
		t.Fatalf("gracefulStopLater: %q", detail)
	}
	for _, call := range fake.calls {
		if call == "freeze" || call == "drop" || call == "unfreeze" {
			t.Fatalf("graceful_stop touched crashfs: %v", fake.calls)
		}
	}
}

func TestGracefulStopReplayShrinkAndExplain(t *testing.T) {
	const scenario = `
name: graceful-shrink
binary:
  default: sh
topology:
  nodes: 1
  data_dir: "${dir}/node${i}"
  ports: { base: 0 }
  start:
    - /bin/sh
    - -c
    - |
      trap 'exit 0' TERM
      printf 'boot\n' >> "${data_dir}/boots"
      printf up > "${data_dir}/ready"
      while :; do sleep 0.05; done
  ready:
    file: "${data_dir}/ready"
    contains: up
    timeout: 2s
  stop_grace: 50ms
nemesis:
  warmup: 1ms
  duration: 120ms
  interval: 5ms
  quiet_period: 20ms
  actions:
    - { type: graceful_stop, target: "0", grace_timeout: 200ms, restart_delay: 0s }
    - { type: pause_node, target: "0", pause_duration: 15ms }
check:
  command:
    command: ["/bin/sh", "-c", "if [ \"$(grep -c '^boot$' \"${dir}/node0/boots\")\" -gt 1 ]; then echo restarted; else echo once; fi"]
    as: boots
  rules:
    - if: { boots_contains: "restarted" }
      verdict: NONLINEARIZABLE
    - else: PASS
`
	root := t.TempDir()
	t.Setenv("TMPDIR", root)
	dir := filepath.Join(root, "bundle")
	cfg := writeYAML(t, scenario)
	code, stdout, stderr := callCLI(t, "-target-config", cfg, "-target", "/bin/sh", "-json", "-seed", "1", "-n", "1", "-save-failed-bundle", dir)
	if code != exitFail {
		t.Fatalf("live exit %d\nstdout:\n%s\nstderr:\n%s", code, stdout, stderr)
	}
	bundle := filepath.Join(dir, "seed-1")
	code, stdout, stderr = callCLI(t, "-replay-bundle", bundle, "-target", "/bin/sh")
	if code != exitPass {
		t.Fatalf("replay exit %d\nstdout:\n%s\nstderr:\n%s", code, stdout, stderr)
	}

	out := filepath.Join(root, "shrunk")
	code, stdout, stderr = callCLI(t, "shrink", bundle, "-out", out, "-attempts=1")
	if code != exitPass {
		t.Fatalf("shrink exit %d\nstdout:\n%s\nstderr:\n%s", code, stdout, stderr)
	}
	var saved []NemesisEvent
	if err := json.Unmarshal(readTestFile(t, filepath.Join(out, "nemesis_events.json")), &saved); err != nil {
		t.Fatal(err)
	}
	faults := shrinkableFaults(saved)
	if len(faults) != 1 || faults[0].Action != "graceful_stop" {
		t.Fatalf("shrunk schedule %+v", saved)
	}
	var meta replayBundle
	if err := json.Unmarshal(readTestFile(t, filepath.Join(out, "bundle.json")), &meta); err != nil {
		t.Fatal(err)
	}
	if meta.Verdict != "NONLINEARIZABLE" {
		t.Fatalf("shrunk verdict %+v", meta)
	}

	exp, err := ExplainBundle(out, ExplainOptions{NoLogs: true})
	if err != nil {
		t.Fatal(err)
	}
	text := formatAll(t, exp)
	if !strings.Contains(text.text, "graceful_stop") || !strings.Contains(text.text, "SIGTERM") {
		t.Fatalf("explain missing graceful_stop SIGTERM:\n%s", text.text)
	}
	if !strings.Contains(text.text, "escalated_to_sigkill=") {
		t.Fatalf("explain missing escalation field:\n%s", text.text)
	}
}

func TestGracefulStopTeardownMidFault(t *testing.T) {
	y := &YAMLAdapter{cfg: yamlTarget{Topology: yamlTopology{StopGrace: "50ms"}}}
	rt, pid := spawnGracefulNode(t, y, true)

	done := make(chan string, 1)
	go func() {
		done <- y.gracefulStopLater(rt, 0, 2*time.Second, 5*time.Second)
	}()
	time.Sleep(30 * time.Millisecond)
	if err := y.stopTopology(rt); err != nil {
		t.Fatalf("stopTopology: %v", err)
	}
	select {
	case detail := <-done:
		if !strings.Contains(detail, "error=") && !strings.Contains(detail, "topology stopped") {
			// The stop may finish the wait and then refuse restart.
			if !strings.Contains(detail, "escalated_to_sigkill=") {
				t.Fatalf("mid-fault detail = %q", detail)
			}
		}
	case <-time.After(3 * time.Second):
		t.Fatal("graceful_stop did not return after teardown")
	}
	if err := syscall.Kill(-pid, 0); !errors.Is(err, syscall.ESRCH) {
		if gone, inspected := processGroupOnlyZombies(pid); !inspected || !gone {
			t.Fatalf("process group %d still alive after teardown: %v", pid, err)
		}
	}
	if err := procAudit(); err != nil {
		t.Fatalf("proc audit after teardown: %v", err)
	}
}

func TestGracefulStopFaultsAndMatrix(t *testing.T) {
	report := loadFaultFixture(t, `
name: graceful-ready
topology:
  nodes: 1
nemesis:
  duration: 1s
  interval: 1s
  actions:
    - type: graceful_stop
      target: "0"
`)
	assertFault(t, report, "graceful_stop", "", FaultReady, true)
	assertFault(t, report, "kill_node", "", FaultReady, false)

	root := t.TempDir()
	writeRepoScenario(t, root, "alpha", "scenario.yaml", `
name: alpha
topology:
  nodes: 1
nemesis:
  duration: 1s
  interval: 1s
  actions:
    - type: graceful_stop
      target: "0"
`)
	matrix, err := BuildFaultMatrix(root)
	if err != nil {
		t.Fatal(err)
	}
	if got := matrix.Repos[0].Cells["graceful_stop"]; got != matrixCellCovered {
		t.Fatalf("graceful_stop cell = %q, want covered", got)
	}
	found := false
	for _, col := range matrix.Faults {
		if col == "graceful_stop" {
			found = true
			break
		}
	}
	if !found {
		t.Fatalf("matrix columns missing graceful_stop: %v", matrix.Faults)
	}

	code, stdout, stderr := captureFaultCLI(t, FaultsCLI, "--config", writeYAML(t, `
name: graceful-cli
topology:
  nodes: 1
`))
	if code != exitPass {
		t.Fatalf("fuss faults exit %d stderr %s", code, stderr)
	}
	if !strings.Contains(stdout, "graceful_stop") {
		t.Fatalf("fuss faults missing graceful_stop:\n%s", stdout)
	}
}

func TestActionForReplayGracefulStop(t *testing.T) {
	y := &YAMLAdapter{cfg: yamlTarget{Nemesis: yamlNemesis{Actions: []yamlNemesisAction{
		{Type: "graceful_stop", Target: "random", GraceTimeout: "2s", graceFor: 2 * time.Second, RestartDelay: "3s", restartDelay: 3 * time.Second},
	}}}}
	got := y.actionForReplay(NemesisEvent{
		Action:  "graceful_stop",
		Targets: []string{"node_0"},
		Details: "restart_delay=0s grace_timeout=150ms signal=SIGTERM exit_ms=4 exit_status=0 escalated_to_sigkill=false restarted",
	})
	if got.Target != "node_0" || got.GraceTimeout != "150ms" || got.graceFor != 150*time.Millisecond || got.restartDelay != 0 {
		t.Fatalf("replay action = %+v", got)
	}
}

func TestGracefulStopRecordsEntryTimestamp(t *testing.T) {
	y := &YAMLAdapter{cfg: yamlTarget{Topology: yamlTopology{StopGrace: "50ms"}}}
	rt, _ := spawnDelayedGracefulNode(t, y, 250*time.Millisecond)
	t.Cleanup(func() { _ = y.stopTopology(rt) })

	origin := time.Now()
	action := yamlNemesisAction{
		Type:         "graceful_stop",
		Target:       "0",
		GraceTimeout: "1s",
		graceFor:     time.Second,
		RestartDelay: "5s",
		restartDelay: 5 * time.Second,
	}
	before := time.Now()
	y.fireNemesis(nil, rt, action, rand.New(rand.NewSource(1)), origin)
	after := time.Now()
	if after.Sub(before) < 200*time.Millisecond {
		t.Fatalf("graceful_stop returned too quickly: %v", after.Sub(before))
	}

	rt.mu.Lock()
	events := append([]NemesisEvent(nil), rt.Nemesis.Events...)
	rt.mu.Unlock()
	ev := findNemesisAction(t, events, "graceful_stop")
	startOff := before.Sub(origin)
	endOff := after.Sub(origin)
	ts := time.Duration(ev.TimestampNS)
	if ts > startOff+80*time.Millisecond {
		t.Fatalf("timestamp %v recorded after action entry %v; details %q", ts, startOff, ev.Details)
	}
	if endOff-ts < 150*time.Millisecond {
		t.Fatalf("timestamp %v looks like post-wait stamp; action ended at %v; details %q", ts, endOff, ev.Details)
	}
	if !strings.Contains(ev.Details, "exit_ms=") {
		t.Fatalf("missing exit_ms: %q", ev.Details)
	}
}

func TestGracefulStopWrapperChildFlushesWithinGrace(t *testing.T) {
	y := &YAMLAdapter{cfg: yamlTarget{Topology: yamlTopology{StopGrace: "50ms"}}}
	rt, leader, child, flushed := spawnWrapperGracefulNode(t, y, true)
	t.Cleanup(func() { _ = y.stopTopology(rt) })

	_, detail, err := y.gracefulStopNode(rt, 0, 500*time.Millisecond)
	if err != nil {
		t.Fatalf("gracefulStopNode: %v (%s)", err, detail)
	}
	if !strings.Contains(detail, "escalated_to_sigkill=false") {
		t.Fatalf("child flush escalated: %q", detail)
	}
	if _, err := os.Stat(flushed); err != nil {
		t.Fatalf("child was killed before flush completed: %v", err)
	}
	assertProcessGone(t, leader)
	assertProcessGone(t, child)
}

func TestGracefulStopWrapperChildEscalatesAtGrace(t *testing.T) {
	y := &YAMLAdapter{cfg: yamlTarget{Topology: yamlTopology{StopGrace: "50ms"}}}
	rt, leader, child, _ := spawnWrapperGracefulNode(t, y, false)
	t.Cleanup(func() { _ = y.stopTopology(rt) })

	started := time.Now()
	_, detail, err := y.gracefulStopNode(rt, 0, 500*time.Millisecond)
	elapsed := time.Since(started)
	if err != nil {
		t.Fatalf("gracefulStopNode: %v (%s)", err, detail)
	}
	if !strings.Contains(detail, "escalated_to_sigkill=true") {
		t.Fatalf("expected SIGKILL escalation, got %q", detail)
	}
	if elapsed < 400*time.Millisecond {
		t.Fatalf("escalated too early after %v: %q", elapsed, detail)
	}
	assertProcessGone(t, leader)
	assertProcessGone(t, child)
	if err := procAudit(); err != nil {
		t.Fatalf("proc audit after escalation: %v", err)
	}
}

func TestGracefulStopFailedActionDoesNotFire(t *testing.T) {
	ev := NemesisEvent{Action: "graceful_stop", Targets: []string{"node_0"}, Details: "grace_timeout=2s error=node 0 has no stoppable process"}
	if nemesisActionExecuted(ev) || nemesisActionFired(ev) || faultActionFired([]NemesisEvent{ev}, "graceful_stop") {
		t.Fatalf("failed graceful_stop counted as fired: %+v", ev)
	}
}

func spawnDelayedGracefulNode(t *testing.T, y *YAMLAdapter, delay time.Duration) (*topologyRuntime, int) {
	t.Helper()
	dir := t.TempDir()
	ready := filepath.Join(dir, "ready")
	wrapped := fmt.Sprintf(`trap 'sleep %.3f; exit 0' TERM; printf ready > %q; while :; do sleep 0.05; done`, delay.Seconds(), ready)
	return spawnWatchedShell(t, y, dir, wrapped, ready)
}

func spawnWrapperGracefulNode(t *testing.T, y *YAMLAdapter, childFlushes bool) (*topologyRuntime, int, int, string) {
	t.Helper()
	dir := t.TempDir()
	ready := filepath.Join(dir, "ready")
	childReady := filepath.Join(dir, "childready")
	childPIDPath := filepath.Join(dir, "child.pid")
	flushed := filepath.Join(dir, "flushed")
	childTrap := `trap "" TERM`
	if childFlushes {
		childTrap = fmt.Sprintf(`trap 'sleep 0.1; printf flushed > %q; exit 0' TERM`, flushed)
	}
	child := fmt.Sprintf(`trap "" HUP; %s; printf ready > %q; while :; do sleep 0.05; done`, childTrap, childReady)
	wrapped := fmt.Sprintf(`trap 'exit 0' TERM
/bin/sh -c %q &
echo $! > %q
while [ ! -f %q ]; do sleep 0.01; done
printf ready > %q
wait
`, child, childPIDPath, childReady, ready)
	rt, leader := spawnWatchedShell(t, y, dir, wrapped, ready)
	raw, err := os.ReadFile(childPIDPath)
	if err != nil {
		t.Fatal(err)
	}
	childPID, err := strconv.Atoi(strings.TrimSpace(string(raw)))
	if err != nil || childPID <= 0 {
		t.Fatalf("child pid %q: %v", raw, err)
	}
	return rt, leader, childPID, flushed
}

func spawnWatchedShell(t *testing.T, y *YAMLAdapter, dir, wrapped, ready string) (*topologyRuntime, int) {
	t.Helper()
	cmd := exec.Command("/bin/sh", "-c", wrapped)
	cmd.SysProcAttr = &syscall.SysProcAttr{Setpgid: true}
	if err := cmd.Start(); err != nil {
		t.Fatal(err)
	}
	deadline := time.Now().Add(2 * time.Second)
	for {
		if _, err := os.Stat(ready); err == nil {
			break
		}
		if time.Now().After(deadline) {
			_ = syscall.Kill(-cmd.Process.Pid, syscall.SIGKILL)
			t.Fatal("node did not become ready")
		}
		time.Sleep(5 * time.Millisecond)
	}
	done := make(chan struct{})
	n := &topologyNode{
		Index:    0,
		PID:      cmd.Process.Pid,
		DataDir:  dir,
		cmd:      cmd,
		waitDone: done,
		args:     []string{"/bin/sh", "-c", wrapped},
	}
	rt := &topologyRuntime{Nodes: []*topologyNode{n}, procs: newProcTracker()}
	rt.trackProc(cmd)
	go y.watchCmd(rt, n, cmd, done, n.PID)
	return rt, n.PID
}

func assertProcessGone(t *testing.T, pid int) {
	t.Helper()
	if pid <= 0 {
		t.Fatalf("invalid pid %d", pid)
	}
	deadline := time.Now().Add(2 * time.Second)
	for {
		err := syscall.Kill(pid, 0)
		if errors.Is(err, syscall.ESRCH) {
			return
		}
		if gone, inspected := processGroupOnlyZombies(pid); inspected && gone {
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("process %d still alive: %v", pid, err)
		}
		time.Sleep(5 * time.Millisecond)
	}
}

func spawnGracefulNode(t *testing.T, y *YAMLAdapter, ignoreTerm bool) (*topologyRuntime, int) {
	t.Helper()
	dir := t.TempDir()
	ready := filepath.Join(dir, "ready")
	trap := `trap 'exit 0' TERM`
	if ignoreTerm {
		trap = `trap "" TERM`
	}
	wrapped := fmt.Sprintf(`%s; printf ready > %q; while :; do sleep 0.05; done`, trap, ready)
	cmd := exec.Command("/bin/sh", "-c", wrapped)
	cmd.SysProcAttr = &syscall.SysProcAttr{Setpgid: true}
	if err := cmd.Start(); err != nil {
		t.Fatal(err)
	}
	deadline := time.Now().Add(2 * time.Second)
	for {
		if _, err := os.Stat(ready); err == nil {
			break
		}
		if time.Now().After(deadline) {
			_ = syscall.Kill(-cmd.Process.Pid, syscall.SIGKILL)
			t.Fatal("node did not become ready")
		}
		time.Sleep(5 * time.Millisecond)
	}
	done := make(chan struct{})
	n := &topologyNode{
		Index:    0,
		PID:      cmd.Process.Pid,
		DataDir:  dir,
		cmd:      cmd,
		waitDone: done,
		args:     []string{"/bin/sh", "-c", wrapped},
	}
	rt := &topologyRuntime{Nodes: []*topologyNode{n}, procs: newProcTracker()}
	rt.trackProc(cmd)
	go y.watchCmd(rt, n, cmd, done, n.PID)
	return rt, n.PID
}

func findNemesisAction(t *testing.T, events []NemesisEvent, action string) NemesisEvent {
	t.Helper()
	for _, ev := range events {
		if ev.Action == action {
			return ev
		}
	}
	t.Fatalf("missing %s in %+v", action, events)
	return NemesisEvent{}
}

func trialSometimesHit(t *testing.T, stdout, name string) bool {
	t.Helper()
	for _, line := range strings.Split(stdout, "\n") {
		line = strings.TrimSpace(line)
		if line == "" {
			continue
		}
		var obj map[string]any
		if err := json.Unmarshal([]byte(line), &obj); err != nil {
			continue
		}
		if obj["type"] != "summary" {
			continue
		}
		props, _ := obj["properties"].([]any)
		for _, raw := range props {
			prop, _ := raw.(map[string]any)
			if prop["name"] == name {
				hits, _ := prop["hits"].(float64)
				return hits > 0
			}
		}
	}
	return false
}

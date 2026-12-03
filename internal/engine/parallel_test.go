package engine

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"math/rand"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"syscall"
	"testing"
	"time"
)

func TestParallelInterruptCleansTopologyGroupsAndPorts(t *testing.T) {
	const scenario = `
name: parallel-interrupt
topology:
  nodes: 1
  ports: {names: [peer]}
  client_via_proxy: true
  start:
    - /bin/sh
    - -c
    - |
      trap '' TERM
      sleep 60 &
      echo "$$ $! ${port} ${port_peer} ${client_port} ${client_proxy}" > "${dir}/running.tmp"
      mv "${dir}/running.tmp" "${dir}/running"
      wait
  ready: {file: "${dir}/running"}
  stop_grace: 20ms
nemesis:
  warmup: 1m
  duration: 20ms
  interval: 20ms
  actions: [{type: heal_all}]
`
	bin, cfg := buildFuss(t), writeYAML(t, scenario)
	for _, sig := range []syscall.Signal{syscall.SIGINT, syscall.SIGTERM} {
		t.Run(sig.String(), func(t *testing.T) {
			temp := t.TempDir()
			t.Setenv("TMPDIR", temp)
			ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
			defer cancel()
			cmd := exec.CommandContext(ctx, bin, "-target-config", cfg, "-target", "/bin/sh", "-jobs", "2", "-n", "4")
			cmd.Stdout, cmd.Stderr = os.Stdout, os.Stderr
			if err := cmd.Start(); err != nil {
				t.Fatal(err)
			}
			defer func() { _ = cmd.Process.Kill(); _ = cmd.Wait() }()

			var markers []string
			for ctx.Err() == nil {
				var err error
				markers, err = filepath.Glob(filepath.Join(temp, "fuss-parallel-interrupt-*", "running"))
				if err != nil {
					t.Fatal(err)
				}
				if len(markers) >= 2 {
					break
				}
				waitTrial(ctx, 5*time.Millisecond)
			}
			if len(markers) != 2 {
				t.Fatalf("active trials = %v, want exactly two", markers)
			}

			ports := map[int]bool{}
			var leaders, children []int
			for _, marker := range markers {
				var leader, child, node, named, client, listener int
				_, err := fmt.Sscanf(string(readTestFile(t, marker)), "%d %d %d %d %d 127.0.0.1:%d",
					&leader, &child, &node, &named, &client, &listener)
				if err != nil {
					t.Fatal(err)
				}
				leaders, children = append(leaders, leader), append(children, child)
				t.Cleanup(func() { _ = syscall.Kill(-leader, syscall.SIGKILL) })
				if pgid, err := syscall.Getpgid(leader); err != nil || pgid != leader {
					t.Fatalf("node %d group = %d, %v", leader, pgid, err)
				}
				if pgid, err := syscall.Getpgid(child); err != nil || pgid != leader {
					t.Fatalf("child %d group = %d, %v, want %d", child, pgid, err, leader)
				}
				for _, port := range []int{node, named, client, listener} {
					if port == 0 || ports[port] {
						t.Fatalf("invalid or shared port %d across active trials", port)
					}
					ports[port] = true
				}
			}
			if err := cmd.Process.Signal(sig); err != nil {
				t.Fatal(err)
			}
			var exit *exec.ExitError
			if err := cmd.Wait(); !errors.As(err, &exit) || exit.ExitCode() != 128+int(sig) {
				t.Fatalf("wait = %v, want exit %d", err, 128+int(sig))
			}
			for _, pid := range leaders {
				if err := syscall.Kill(pid, 0); !errors.Is(err, syscall.ESRCH) {
					t.Fatalf("leader %d was not reaped: %v", pid, err)
				}
			}
			for _, pid := range children {
				for {
					alive, _ := inspectProc(pid)
					if !alive {
						break
					}
					if !waitTrial(ctx, 5*time.Millisecond) {
						t.Fatalf("child %d survived %s", pid, sig)
					}
				}
			}
			if entries, err := os.ReadDir(temp); err != nil || len(entries) != 0 {
				t.Fatalf("interrupted temp directory has entries %v: %v", entries, err)
			}
		})
	}
}

func TestParallelTrialOrderAndAutoShrink(t *testing.T) {
	const scenario = `
name: parallel-shrink
topology:
  nodes: 1
  start: ["/bin/sh", "-c", 'echo started >> "${dir}/runs.txt"; exec sleep 60']
  ready: {file: "${dir}/runs.txt"}
  stop_grace: 20ms
nemesis:
  duration: 60ms
  interval: 20ms
  actions: [{type: kill_node, target: "0"}]
check:
  record_count: {contains: started, as: starts}
  command:
    command: ["/bin/sh", "-c", 'if [ "${seed}" = 1 ] && [ "$FUSS_TEST_EXPECT_OVERLAP" = 1 ]; then i=0; while [ "$i" -lt 500 ] && [ ! -f "$FUSS_TEST_FINISHES.2" ]; do i=$((i+1)); sleep 0.02; done; fi; echo "${seed}" >> "$FUSS_TEST_FINISHES"; touch "$FUSS_TEST_FINISHES.${seed}"; printf "seed=%s" "${seed}"']
    as: seed_out
  rules:
    - if: {seed_out_contains: "seed=1"}
      verdict: UNAVAILABLE
    - if: {starts_gte: 2}
      verdict: LOST WRITE
    - else: PASS
`
	temp := t.TempDir()
	t.Setenv("TMPDIR", temp)
	marker := filepath.Join(t.TempDir(), "finished")
	t.Setenv("FUSS_TEST_FINISHES", marker)
	cfg := writeYAML(t, scenario)

	type result struct {
		Type    string
		Seed    int64
		Verdict string
		Dir     string
	}
	run := func(jobs string, extra ...string) ([]result, map[string]any) {
		t.Helper()
		args := []string{"-target-config", cfg, "-target", "/bin/sh", "-json", "-seed", "1", "-n", "3", "-jobs", jobs}
		code, stdout, stderr := callCLI(t, append(args, extra...)...)
		if code != exitFail {
			t.Fatalf("exit = %d\nstdout:\n%s\nstderr:\n%s", code, stdout, stderr)
		}
		var trials []result
		for _, line := range strings.Split(strings.TrimSpace(stdout), "\n") {
			var rec result
			if err := json.Unmarshal([]byte(line), &rec); err != nil {
				t.Fatal(err)
			}
			if rec.Type == "trial" {
				trials = append(trials, rec)
			}
		}
		return trials, summaryObject(t, stdout)
	}

	t.Setenv("FUSS_TEST_EXPECT_OVERLAP", "1")
	parallel, summary := run("3", "-auto-shrink", "-shrink-attempts=1")
	t.Setenv("FUSS_TEST_EXPECT_OVERLAP", "0")
	serial, serialSummary := run("1")
	if len(parallel) != 3 || len(serial) != 3 {
		t.Fatalf("parallel = %+v, serial = %+v", parallel, serial)
	}
	for i, expected := range []string{"UNAVAILABLE", "LOST WRITE", "LOST WRITE"} {
		got := parallel[i]
		if got.Seed != int64(i+1) || got.Seed != serial[i].Seed || got.Verdict != expected || got.Verdict != serial[i].Verdict {
			t.Fatalf("trial %d: parallel %+v, serial %+v", i, got, serial[i])
		}
	}
	if summary["fail"] != serialSummary["fail"] || serialSummary["auto_shrink"] != nil {
		t.Fatalf("summaries = %v and %v", summary, serialSummary)
	}
	if strings.HasPrefix(string(readTestFile(t, marker)), "1\n") {
		t.Fatal("fixture finished in seed order, expected a later seed to finish first")
	}

	shrink, ok := summary["auto_shrink"].(map[string]any)
	if !ok || shrink["seed"] != float64(2) || shrink["before"] != float64(3) || shrink["after"] != float64(1) {
		t.Fatalf("auto-shrink summary = %v", summary)
	}
	path, ok := shrink["bundle"].(string)
	if !ok || path != filepath.Join(parallel[1].Dir, "minimized") {
		t.Fatalf("minimized bundle = %v", shrink["bundle"])
	}
	paths, err := filepath.Glob(filepath.Join(temp, "fuss-parallel-shrink-*", "minimized", "bundle.json"))
	if err != nil || len(paths) != 1 {
		t.Fatalf("found %d minimized bundles, want one: %v", len(paths), err)
	}
	bundle, err := openReplayBundle(path)
	if err != nil || !bundle.Minimized || bundle.Seed != 2 || bundle.Verdict != "LOST WRITE" {
		t.Fatalf("saved bundle = %+v, %v", bundle, err)
	}
	events, err := loadNemesisEvents(path)
	if faults := shrinkableFaults(events); err != nil || len(faults) != 1 || faults[0].Action != "kill_node" {
		t.Fatalf("minimized faults = %v, %v", faults, err)
	}
	code, stdout, stderr := callCLI(t, "-replay-bundle", path+string(os.PathSeparator), "-target", "/bin/sh")
	if code != exitPass || !strings.Contains(stdout, "LOST WRITE") {
		t.Fatalf("replay exit = %d, stdout=%s, stderr=%s", code, stdout, stderr)
	}
}

func TestTrialRunnerBoundaries(t *testing.T) {
	dir := t.TempDir()
	t.Setenv("TMPDIR", dir)
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	report := func(_ int64, _ *adapterTrialResult) error {
		t.Fatal("reported a trial")
		return nil
	}
	adapter := NewFakeAdapter()
	if err := runTrials(ctx, adapter, "/bin/sh", 1, 4, 2, true, report); !errors.Is(err, context.Canceled) {
		t.Fatalf("pre-cancelled pool returned %v", err)
	}
	if err := runTrials(context.Background(), adapter, "/bin/sh", 1, 0, 2, true, report); err != nil {
		t.Fatal(err)
	}
	if paths, err := os.ReadDir(dir); err != nil || len(paths) != 0 {
		t.Fatalf("trial directories = %v, %v", paths, err)
	}
}

func TestParallelSeedsPreserveTrialRNG(t *testing.T) {
	const scenario = `
name: parallel-rng
args: ["-c", "exit 0"]
start: {wait_exit: true}
kill:
  at: delay
  delay: {min_ms: 1, max_ms: 20}
check:
  rules: [{else: PASS}]
`
	y, err := LoadYAMLTarget(writeYAML(t, scenario))
	if err != nil {
		t.Fatal(err)
	}
	t.Setenv("TMPDIR", t.TempDir())
	for _, jobs := range []int{1, 3} {
		var index int64
		err := runTrials(context.Background(), y, "/bin/sh", -2, 4, jobs, true, func(seed int64, result *adapterTrialResult) error {
			wantSeed := -2 + index
			if seed != wantSeed {
				return fmt.Errorf("seed %d, want %d", seed, wantSeed)
			}
			wantDelay := time.Duration(1+rand.New(rand.NewSource(wantSeed)).Intn(19)) * time.Millisecond
			if result.delay != wantDelay {
				return fmt.Errorf("seed %d delay %v, want %v", seed, result.delay, wantDelay)
			}
			index++
			return os.RemoveAll(result.dir)
		})
		if err != nil || index != 4 {
			t.Fatalf("jobs=%d ran %d trials: %v", jobs, index, err)
		}
	}
}

func TestAutoShrinkRequiresCorrectnessFailure(t *testing.T) {
	for _, tc := range []struct {
		verdict, reason string
		want            bool
	}{
		{"PASS", "", false},
		{"UNAVAILABLE", "eventually_available", false},
		{"UNKNOWN", "empty_history", false},
		{"FAIL", "no_acknowledged_writes", false},
		{"FAIL", "bank_no_transfers", false},
		{"NONLINEARIZABLE", "nonlinearizable", true},
		{"LOST WRITE", "lost_write", true},
		{"FAIL", "bank_conservation", true},
	} {
		if got := correctnessFailure(&adapterTrialResult{verdict: tc.verdict, reason: tc.reason}); got != tc.want {
			t.Errorf("correctnessFailure(%q, %q) = %v", tc.verdict, tc.reason, got)
		}
	}
}

func TestAutoShrinkReplayIgnoresUnmetSometimes(t *testing.T) {
	const scenario = `
name: shrink-sometimes
topology:
  nodes: 1
  start: ["/bin/sh", "-c", 'echo started >> "${dir}/runs.txt"; exec sleep 60']
  ready: {file: "${dir}/runs.txt"}
  stop_grace: 20ms
nemesis:
  duration: 40ms
  interval: 20ms
  actions: [{type: kill_node, target: "0"}]
properties:
  always:
    - name: durability
      rules:
        - else: LOST WRITE
  sometimes:
    - fault_action_fired: {action: kill_node}
      min_hits: 1
`
	t.Setenv("TMPDIR", t.TempDir())
	cfg := writeYAML(t, scenario)
	code, stdout, stderr := callCLI(t, "-target-config", cfg, "-target", "/bin/sh", "-json", "-seed", "1", "-n", "1", "-auto-shrink", "-shrink-attempts=1")
	if code != exitFail {
		t.Fatalf("live exit = %d, want %d\nstdout:\n%s\nstderr:\n%s", code, exitFail, stdout, stderr)
	}
	summary := summaryObject(t, stdout)
	shrink, ok := summary["auto_shrink"].(map[string]any)
	if !ok {
		t.Fatalf("missing auto_shrink in summary: %v", summary)
	}
	if shrink["after"] != float64(0) {
		t.Fatalf("expected shrink to 0 faults, got %v", shrink)
	}
	path, ok := shrink["bundle"].(string)
	if !ok || path == "" {
		t.Fatalf("missing minimized bundle path: %v", shrink)
	}

	// Replaying the 0-fault minimized bundle leaves fault_action_fired_kill_node
	// at 0 hits, but -replay-bundle must validate via replayMatches and exit 0.
	code, stdout, stderr = callCLI(t, "-replay-bundle", path, "-target", "/bin/sh")
	if code != exitPass {
		t.Fatalf("replay exit = %d, want %d\nstdout:\n%s\nstderr:\n%s", code, exitPass, stdout, stderr)
	}
	if !strings.Contains(stdout, "verdict: LOST WRITE") {
		t.Fatalf("replay stdout = %q, want verdict: LOST WRITE", stdout)
	}
	if strings.Contains(stderr, "UNMET_SOMETIMES") {
		t.Fatalf("replay stderr unexpectedly reported UNMET_SOMETIMES: %q", stderr)
	}
}

func TestAutoShrinkErrorPreservesOriginalVerdictAndExitCode(t *testing.T) {
	const scenario = `
name: shrink-err
topology:
  nodes: 1
  start: ["/bin/sh", "-c", 'echo started >> "${dir}/runs.txt"; exec sleep 60']
  ready: {file: "${dir}/runs.txt"}
  stop_grace: 20ms
nemesis:
  duration: 40ms
  interval: 20ms
  actions: [{type: kill_node, target: "0"}]
check:
  command:
    command: ["/bin/sh", "-c", 'if mkdir "$FUSS_TEST_ONCE_LOCK" 2>/dev/null; then printf "fail_once"; else printf "ok_later"; fi']
    as: outcome
  rules:
    - if: {outcome_contains: "fail_once"}
      verdict: LOST WRITE
    - else: PASS
`
	t.Setenv("TMPDIR", t.TempDir())
	t.Setenv("FUSS_TEST_ONCE_LOCK", filepath.Join(t.TempDir(), "once"))
	cfg := writeYAML(t, scenario)

	code, stdout, stderr := callCLI(t, "-target-config", cfg, "-target", "/bin/sh", "-json", "-seed", "1", "-n", "1", "-auto-shrink", "-shrink-attempts=1")
	if code != exitFail {
		t.Fatalf("exit = %d, want %d\nstdout:\n%s\nstderr:\n%s", code, exitFail, stdout, stderr)
	}
	if !strings.Contains(stdout, `"verdict":"LOST WRITE"`) {
		t.Fatalf("stdout missing original LOST WRITE verdict:\n%s", stdout)
	}
	if !strings.Contains(stderr, "auto-shrink seed=1") {
		t.Fatalf("stderr missing auto-shrink error message:\n%s", stderr)
	}
	summary := summaryObject(t, stdout)
	if summary["fail"] != float64(1) {
		t.Fatalf("summary fail = %v, want 1", summary["fail"])
	}
	shrink, ok := summary["auto_shrink"].(map[string]any)
	if !ok {
		t.Fatalf("summary missing auto_shrink: %v", summary)
	}
	if shrink["seed"] != float64(1) || shrink["error"] == nil || shrink["bundle"] != nil {
		t.Fatalf("auto_shrink = %v, want seed=1 and error without bundle", shrink)
	}
}

func TestParallelFixedPortSerialization(t *testing.T) {
	basePort, probe, err := freePort()
	if err != nil {
		t.Fatal(err)
	}
	_ = probe.Close()
	releaseReservedPorts([]int{basePort})

	lockDir := filepath.Join(t.TempDir(), "active-lock")
	t.Setenv("FUSS_FIXED_LOCK", lockDir)
	t.Setenv("TMPDIR", t.TempDir())

	scenario := fmt.Sprintf(`
name: fixed-port-serial
topology:
  nodes: 1
  ports: {base: %d}
  start:
    - /bin/sh
    - -c
    - |
      if ! mkdir "$FUSS_FIXED_LOCK" 2>/dev/null; then
        echo overlap > "${dir}/overlap"
      fi
      trap 'rmdir "$FUSS_FIXED_LOCK" 2>/dev/null || true; exit 0' TERM
      echo ready > "${dir}/ready"
      sleep 60 &
      wait
  ready: {file: "${dir}/ready"}
  stop_grace: 200ms
nemesis:
  duration: 40ms
  interval: 20ms
  actions: [{type: heal_all}]
check:
  file_count: {glob: "${dir}/overlap", as: overlaps}
  rules:
    - if: {overlaps_gt: 0}
      verdict: FAIL
    - else: PASS
`, basePort)

	cfg := writeYAML(t, scenario)
	code, stdout, stderr := callCLI(t, "-target-config", cfg, "-target", "/bin/sh", "-json", "-seed", "1", "-n", "3", "-jobs", "3")
	if code != exitPass {
		t.Fatalf("exit = %d, want %d\nstdout:\n%s\nstderr:\n%s", code, exitPass, stdout, stderr)
	}
	summary := summaryObject(t, stdout)
	if summary["pass"] != float64(3) || summary["fail"] != float64(0) {
		t.Fatalf("summary = %v, want 3 pass 0 fail", summary)
	}
}

func TestDefensiveGuardsAndPerTrialProcAudit(t *testing.T) {
	// Zero/nil PID must never invoke syscall.Kill(0, sig).
	if err := signalTopologyCmd(nil, syscall.SIGTERM); err != nil {
		t.Fatalf("signalTopologyCmd(nil) = %v", err)
	}
	if err := signalTopologyCmd(&exec.Cmd{Process: &os.Process{Pid: 0}, SysProcAttr: &syscall.SysProcAttr{Setpgid: true}}, syscall.SIGKILL); err != nil {
		t.Fatalf("signalTopologyCmd(pid=0) = %v", err)
	}

	// PortMod == 0 must not panic in trialPortLock.
	y := &YAMLAdapter{}
	if _, fixed := trialPortLock(y, 1); !fixed {
		t.Fatal("trialPortLock with zero PortMod expected fixed=true")
	}

	// Per-trial procTracker isolates leftovers across concurrent trials.
	cmd := exec.Command("/bin/sleep", "30")
	cmd.SysProcAttr = &syscall.SysProcAttr{Setpgid: true}
	if err := cmd.Start(); err != nil {
		t.Fatal(err)
	}
	defer func() {
		_ = kill(cmd)
		_ = cmd.Wait()
	}()
	rt1 := &topologyRuntime{procs: newProcTracker()}
	rt2 := &topologyRuntime{procs: newProcTracker()}
	rt2.trackProc(cmd)
	if err := rt1.auditProcs(); err != nil {
		t.Fatalf("rt1.auditProcs() saw rt2's process: %v", err)
	}
	if err := rt2.auditProcs(); err == nil {
		t.Fatal("rt2.auditProcs() missed un-waited process")
	}
	rt2.reapProcs()
	_ = cmd.Wait()
	rt2.noteProcWaited(cmd.Process.Pid)
	if err := rt2.auditProcs(); err != nil {
		t.Fatalf("rt2.auditProcs() after wait: %v", err)
	}

	// nemesisRecover honors context cancellation while waiting on powerCutDone.
	ctx, cancel := context.WithCancel(context.Background())
	bt := NewBaseTrial(1, t.TempDir(), "/bin/sh", "cancel")
	bt.ctx = ctx
	rtCancel := &topologyRuntime{
		Nodes: []*topologyNode{{Index: 0, powerCutDone: make(chan struct{})}},
	}
	done := make(chan struct{})
	go func() {
		defer close(done)
		y.nemesisRecover(bt, rtCancel, time.Now())
	}()
	cancel()
	select {
	case <-done:
	case <-time.After(time.Second):
		t.Fatal("nemesisRecover hung after context cancellation")
	}
}

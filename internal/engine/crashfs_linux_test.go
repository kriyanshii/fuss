//go:build linux

package engine

import (
	"context"
	"errors"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"testing"
	"time"
)

func requireFuseDevice(t *testing.T) {
	t.Helper()
	f, err := os.OpenFile("/dev/fuse", os.O_RDWR, 0)
	if err != nil {
		t.Skipf("/dev/fuse unavailable: %v", err)
	}
	f.Close()
}

func TestPowerCutShrinkBundle(t *testing.T) {
	requireFuseDevice(t)
	const scenario = `
name: power-cut-proof
topology:
  nodes: 2
  crash_fs: true
  data_dir: "${dir}/node${i}/"
  start:
    - /bin/sh
    - -ec
    - |
      if [ ! -e "${dir}/started${i}" ]; then
        : > "${dir}/started${i}"
        printf volatile > "${data_dir}/value"
        sleep 60 &
        printf '%s' "$!" > "${dir}/original-child${i}"
      fi
      printf '%s' "$$" > "${dir}/pid${i}"
      sleep 60 &
      wait
  ready:
    file: "${dir}/pid${i}"
    timeout: 2s
  stop_grace: 30ms
nemesis:
  duration: 20ms
  interval: 20ms
  actions:
    - { type: power_cut, target: "1", restart_delay: 40ms }
check:
  file_count:
    glob: "${dir}/node*/value"
    contains: volatile
    as: visible
  rules:
    - if: { visible_eq: 2 }
      verdict: PASS
    - else: FAIL
`
	tmp := t.TempDir()
	t.Setenv("TMPDIR", tmp)
	bin := buildFuss(t)
	input, out := filepath.Join(tmp, "input"), filepath.Join(tmp, "shrunk")
	cmd := exec.Command(bin, "-target-config", writeYAML(t, scenario), "-target", "/bin/sh", "-save-bundle", input, "-json")
	log, err := cmd.CombinedOutput()
	var exit *exec.ExitError
	if !errors.As(err, &exit) || exit.ExitCode() != exitFail || !strings.Contains(string(log), `"verdict":"FAIL"`) {
		t.Fatalf("live power cut returned %v\n%s", err, log)
	}
	events, err := loadNemesisEvents(input)
	if err != nil {
		t.Fatal(err)
	}
	events = shrinkableFaults(events)
	if len(events) != 1 || events[0].Action != "power_cut" || len(events[0].Targets) != 1 ||
		events[0].Targets[0] != "node_1" || !strings.Contains(events[0].Details, "dropped_files=1 dropped_bytes=8") {
		t.Fatalf("live events: %+v", events)
	}

	// Replay must use the saved target and duration even when the YAML action
	// resolves to a different target and restart delay.
	revised := strings.Replace(scenario, `target: "1", restart_delay: 40ms`, `target: "0", restart_delay: 1s`, 1)
	events = append(events, NemesisEvent{Action: "heal_all", TimestampNS: int64(10 * time.Millisecond)})
	if err := writeReplayBundle(input, writeYAML(t, revised), "/bin/sh", "power-cut-proof", 1,
		replayFacts{Verdict: "FAIL", HasNemesis: true, Nemesis: events}); err != nil {
		t.Fatal(err)
	}
	cmd = exec.Command(bin, "-shrink-bundle", input+"/", "-shrink-out", out, "-shrink-attempts", "1", "-target", "/bin/sh", "-json")
	log, err = cmd.CombinedOutput()
	if err != nil {
		t.Fatalf("shrink returned %v\n%s", err, log)
	}
	kept, err := loadNemesisEvents(out)
	if err != nil {
		t.Fatal(err)
	}
	kept = shrinkableFaults(kept)
	if len(kept) != 1 || kept[0].Action != "power_cut" || len(kept[0].Targets) != 1 || kept[0].Targets[0] != "node_1" ||
		nemesisDetail(kept[0].Details, "dropped_bytes") != "8" || nemesisDetail(kept[0].Details, "restart_delay") != "40ms" {
		t.Fatalf("shrunk schedule: %+v\n%s", kept, log)
	}
	trials, err := filepath.Glob(filepath.Join(tmp, "fuss-power-cut-proof-*"))
	if err != nil || len(trials) != 1 {
		t.Fatalf("expected only the retained live trial: %v, %v", trials, err)
	}
	pid, err := strconv.Atoi(strings.TrimSpace(string(readTestFile(t, filepath.Join(trials[0], "original-child1")))))
	if err != nil {
		t.Fatal(err)
	}
	if alive, zombie := inspectProc(pid); alive && !zombie {
		t.Fatalf("power-cut descendant %d survived", pid)
	}
	assertNoCrashMounts(t, tmp)
}

func TestCrashFSTeardownOnTopologyStartError(t *testing.T) {
	requireFuseDevice(t)
	dir := t.TempDir()
	start := filepath.Join(dir, "start-0")
	if err := os.WriteFile(start, []byte("#!/bin/sh\nsleep 60 &\nwait\n"), 0o700); err != nil {
		t.Fatal(err)
	}
	y := &YAMLAdapter{cfg: yamlTarget{Name: "start-error", PortMod: 500, Topology: yamlTopology{
		Nodes: 2, CrashFS: true, Start: []string{"${dir}/start-${i}"}, StopGrace: "20ms",
	}}}
	trial, err := y.Init(1, dir, "/bin/sh")
	if err != nil {
		t.Fatal(err)
	}
	log, err := os.Create(filepath.Join(dir, "target.log"))
	if err != nil {
		t.Fatal(err)
	}
	defer log.Close()
	if _, err := y.Start(trial, log); err == nil {
		t.Fatal("expected start error for node 1")
	}
	rt := trial.Data()["topology"].(*topologyRuntime)
	if node := rt.Nodes[0]; node == nil || !procWasWaited(node.PID) {
		t.Fatalf("started node was not reaped: %+v", node)
	}
	assertNoCrashMounts(t, dir)
	for _, pattern := range []string{"node*", ".crashfs-*"} {
		paths, err := filepath.Glob(filepath.Join(dir, pattern))
		if err != nil || len(paths) != 0 {
			t.Fatalf("leaked startup paths: %v, %v", paths, err)
		}
	}
}

func TestCrashFSTeardownOnReadyTimeout(t *testing.T) {
	requireFuseDevice(t)
	dir := t.TempDir()
	y := &YAMLAdapter{cfg: yamlTarget{Name: "ready-timeout", PortMod: 500, Topology: yamlTopology{
		Nodes: 1, CrashFS: true, Start: []string{"/bin/sleep", "60"}, StopGrace: "20ms",
		Ready: yamlTopoReady{Timeout: "30ms", Command: []string{"/bin/sh", "-c", "sleep 60 & wait"}},
	}}}
	trial, err := y.Init(1, dir, "/bin/sh")
	if err != nil {
		t.Fatal(err)
	}
	log, err := os.Create(filepath.Join(dir, "target.log"))
	if err != nil {
		t.Fatal(err)
	}
	defer log.Close()
	hold, err := y.Start(trial, log)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = hold.Process.Kill(); _ = hold.Wait() }()
	rt := trial.Data()["topology"].(*topologyRuntime)
	t.Cleanup(func() { _ = y.stopTopology(rt) })
	if cr := y.CheckNamed(trial, true, "timeout"); cr.Reason != "nodes_not_ready" {
		t.Fatalf("ready timeout verdict: %+v", cr)
	}
	if !procWasWaited(rt.Nodes[0].PID) {
		t.Fatal("timed-out node was not reaped")
	}
	assertNoCrashMounts(t, dir)
}

func TestCrashFSTeardownOnInterrupt(t *testing.T) {
	requireFuseDevice(t)
	const scenario = `
name: interrupt
topology:
  nodes: 1
  crash_fs: true
  start: ["/bin/sh", "-c", 'printf "%s" "$$" > "${dir}/pid.tmp" && mv "${dir}/pid.tmp" "${dir}/pid"; exec sleep 60']
  ready: {file: "${dir}/pid"}
  stop_grace: 20ms
nemesis:
  warmup: 1m
  duration: 1s
  interval: 1s
  actions: [{type: power_cut, target: "0"}]
`
	bin := buildFuss(t)
	cfgPath := writeYAML(t, scenario)
	cases := []struct {
		name     string
		sig      syscall.Signal
		wantCode int
	}{
		{"SIGTERM", syscall.SIGTERM, 143},
		{"SIGINT", syscall.SIGINT, 130},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			tmp := t.TempDir()
			t.Setenv("TMPDIR", tmp)
			ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()
			cmd := exec.CommandContext(ctx, bin, "-target-config", cfgPath, "-target", "/bin/sh", "-jobs=2", "-n=3")
			cmd.Stdout, cmd.Stderr = os.Stdout, os.Stderr
			if err := cmd.Start(); err != nil {
				t.Fatal(err)
			}
			defer func() { _ = cmd.Process.Kill(); _ = cmd.Wait() }()
			var nodes []int
			for ctx.Err() == nil {
				markers, err := filepath.Glob(filepath.Join(tmp, "fuss-interrupt-*", "pid"))
				if err != nil {
					t.Fatal(err)
				}
				if len(markers) == 2 {
					for _, marker := range markers {
						nodePID, err := strconv.Atoi(string(readTestFile(t, marker)))
						if err != nil || nodePID <= 0 {
							t.Fatalf("invalid PID in %s: %d, %v", marker, nodePID, err)
						}
						nodes = append(nodes, nodePID)
					}
					break
				}
				waitTrial(ctx, 5*time.Millisecond)
			}
			if len(nodes) != 2 {
				t.Fatal("two crashfs topologies never mounted and started together")
			}
			if err := cmd.Process.Signal(tc.sig); err != nil {
				t.Fatal(err)
			}
			var exit *exec.ExitError
			if err := cmd.Wait(); !errors.As(err, &exit) || exit.ExitCode() != tc.wantCode {
				t.Fatalf("Fuss %s returned %v; want exit %d", tc.name, err, tc.wantCode)
			}
			for _, pid := range nodes {
				if alive, zombie := inspectProc(pid); alive || zombie {
					t.Fatalf("node %d still present after %s", pid, tc.name)
				}
			}
			assertNoCrashMounts(t, tmp)
			paths, err := filepath.Glob(filepath.Join(tmp, "fuss-interrupt-*"))
			if err != nil || len(paths) != 0 {
				t.Fatalf("retained interrupted trial: %v, %v", paths, err)
			}
		})
	}
}

func TestCrashFSTeardownOnInterruptDuringReadyWait(t *testing.T) {
	requireFuseDevice(t)
	tmp := t.TempDir()
	t.Setenv("TMPDIR", tmp)
	const scenario = `
name: interrupt-ready
topology:
  nodes: 1
  crash_fs: true
  start: ["/bin/sh", "-c", 'printf "%s" "$$" > "${dir}/started_pid.tmp" && mv "${dir}/started_pid.tmp" "${dir}/started_pid"; exec sleep 60']
  ready:
    file: "${dir}/never_ready"
    timeout: 60s
  stop_grace: 20ms
nemesis:
  duration: 1s
  interval: 1s
  actions: [{type: power_cut, target: "0"}]
`
	bin := buildFuss(t)
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	cmd := exec.CommandContext(ctx, bin, "-target-config", writeYAML(t, scenario), "-target", "/bin/sh")
	cmd.Stdout, cmd.Stderr = os.Stdout, os.Stderr
	if err := cmd.Start(); err != nil {
		t.Fatal(err)
	}
	defer func() { _ = cmd.Process.Kill(); _ = cmd.Wait() }()
	var nodePID int
	for ctx.Err() == nil {
		markers, err := filepath.Glob(filepath.Join(tmp, "fuss-interrupt-ready-*", "started_pid"))
		if err != nil {
			t.Fatal(err)
		}
		if len(markers) == 1 {
			b, err := os.ReadFile(markers[0])
			if err == nil {
				nodePID, _ = strconv.Atoi(string(b))
			}
			if nodePID > 0 {
				break
			}
		}
		time.Sleep(5 * time.Millisecond)
	}
	if nodePID == 0 {
		t.Fatal("topology node never started")
	}
	sigAt := time.Now()
	if err := cmd.Process.Signal(syscall.SIGTERM); err != nil {
		t.Fatal(err)
	}
	var exit *exec.ExitError
	if err := cmd.Wait(); !errors.As(err, &exit) || exit.ExitCode() != 143 {
		t.Fatalf("Fuss SIGTERM during ready wait returned %v; want exit 143", err)
	}
	if elapsed := time.Since(sigAt); elapsed > 3*time.Second {
		t.Fatalf("SIGTERM during ready wait took %v; expected prompt abort", elapsed)
	}
	if alive, zombie := inspectProc(nodePID); alive || zombie {
		t.Fatalf("node %d still present after SIGTERM during ready wait", nodePID)
	}
	assertNoCrashMounts(t, tmp)
	paths, err := filepath.Glob(filepath.Join(tmp, "fuss-interrupt-ready-*"))
	if err != nil || len(paths) != 0 {
		t.Fatalf("retained interrupted trial: %v, %v", paths, err)
	}
}

func TestPowerCutFreezesConcurrentTruncate(t *testing.T) {
	requireFuseDevice(t)
	dir := t.TempDir()
	y := &YAMLAdapter{cfg: yamlTarget{Name: "powercut-freeze", PortMod: 500, Topology: yamlTopology{
		Nodes: 1, CrashFS: true, StopGrace: "20ms",
		Start: []string{"/bin/sh", "-ec", `
			printf ready > "${dir}/ready"
			sleep 60 &
			wait
		`},
		Ready: yamlTopoReady{File: "${dir}/ready", Timeout: "2s"},
	}}}
	trial, err := y.Init(1, dir, "/bin/sh")
	if err != nil {
		t.Fatal(err)
	}
	log, err := os.Create(filepath.Join(dir, "target.log"))
	if err != nil {
		t.Fatal(err)
	}
	defer log.Close()
	hold, err := y.Start(trial, log)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = hold.Process.Kill(); _ = hold.Wait() }()
	rt := trial.Data()["topology"].(*topologyRuntime)
	t.Cleanup(func() { _ = y.stopTopology(rt) })

	syncedPath := filepath.Join(rt.Nodes[0].DataDir, "synced")
	f, err := os.OpenFile(syncedPath, os.O_CREATE|os.O_RDWR|os.O_TRUNC, 0o600)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := f.WriteString("durable"); err != nil {
		_ = f.Close()
		t.Fatal(err)
	}
	if err := f.Sync(); err != nil {
		_ = f.Close()
		t.Fatal(err)
	}
	if err := f.Close(); err != nil {
		t.Fatal(err)
	}
	if got := string(readTestFile(t, syncedPath)); got != "durable" {
		t.Fatalf("initial synced content = %q; want durable", got)
	}
	parent, err := os.Open(filepath.Dir(syncedPath))
	if err != nil {
		t.Fatal(err)
	}
	err = parent.Sync()
	parent.Close()
	if err != nil {
		t.Fatal(err)
	}

	// Hammer Open(O_TRUNC) and Truncate(0) concurrently while powerCutNode runs.
	// Once Freeze() takes effect through Unfreeze(), none of these may mutate the
	// post-cut state. Stop the storm right before verifying post-cut contents.
	var stopStorm atomic.Bool
	var sawEIO atomic.Bool
	var wg sync.WaitGroup
	// Barrier so we run the storm across powerCutNode and stop it while still
	// testing that no truncate slipped past DropDirty before Unfreeze.
	for range 4 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for !stopStorm.Load() {
				f, err := os.OpenFile(syncedPath, os.O_WRONLY|os.O_TRUNC, 0)
				if err != nil {
					if errors.Is(err, syscall.EIO) {
						sawEIO.Store(true)
					}
					continue
				}
				_ = f.Close()
			}
		}()
		wg.Add(1)
		go func() {
			defer wg.Done()
			for !stopStorm.Load() {
				if err := os.Truncate(syncedPath, 0); errors.Is(err, syscall.EIO) {
					sawEIO.Store(true)
				}
			}
		}()
	}

	// Hold the storm until Freeze is active and power_cut finishes DropDirty.
	// Use a wrapper around the real mount so we can stop the external test storm
	// right before Unfreeze (simulating the killed node's process group being gone).
	realMount := rt.crashMounts[0]
	rt.crashMounts[0] = &freezeHookMount{
		nodeCrashFS: realMount,
		beforeUnfreeze: func() {
			stopStorm.Store(true)
			wg.Wait()
		},
	}

	detail := y.powerCutNode(rt, 0, time.Hour)
	if strings.Contains(detail, "error=") {
		t.Fatalf("powerCutNode failed: %s", detail)
	}
	if !sawEIO.Load() {
		t.Log("storm did not observe EIO during short freeze window; verifying durability directly")
	}
	if got := string(readTestFile(t, syncedPath)); got != "durable" {
		t.Fatalf("post-cut synced content = %q; want durable", got)
	}
	if got := string(readTestFile(t, filepath.Join(rt.backingDirs[0], "synced"))); got != "durable" {
		t.Fatalf("post-cut backing content = %q; want durable", got)
	}
}

type freezeHookMount struct {
	nodeCrashFS
	beforeUnfreeze func()
}

func (m *freezeHookMount) Unfreeze() {
	if m.beforeUnfreeze != nil {
		m.beforeUnfreeze()
	}
	m.nodeCrashFS.Unfreeze()
}

func TestPowerCutScopeMajorityAndAllWithShrink(t *testing.T) {
	requireFuseDevice(t)
	const scenarioTmpl = `
name: power-cut-scope-SCOPE
topology:
  nodes: 3
  crash_fs: true
  data_dir: "${dir}/node${i}"
  start:
    - /bin/sh
    - -ec
    - |
      if [ ! -e "${dir}/started${i}" ]; then
        : > "${dir}/started${i}"
        printf volatile > "${data_dir}/value"
      fi
      printf '%s' "$$" > "${dir}/pid${i}"
      sleep 60 &
      wait
  ready:
    file: "${dir}/pid${i}"
    timeout: 2s
  stop_grace: 30ms
nemesis:
  duration: 20ms
  interval: 20ms
  actions:
    - { type: power_cut, scope: SCOPE, restart_delay: 40ms }
check:
  file_count:
    glob: "${dir}/node*/value"
    contains: volatile
    as: visible
  rules:
    - if: { visible_eq: 3 }
      verdict: PASS
    - else: FAIL
`
	bin := buildFuss(t)
	cases := []struct {
		scope       string
		wantTargets int
		wantBytes   string
	}{
		{"all", 3, "24"},
		{"majority", 2, "16"},
	}
	for _, tc := range cases {
		t.Run(tc.scope, func(t *testing.T) {
			tmp := t.TempDir()
			t.Setenv("TMPDIR", tmp)
			scenario := strings.ReplaceAll(scenarioTmpl, "SCOPE", tc.scope)
			input, out := filepath.Join(tmp, "input"), filepath.Join(tmp, "shrunk")
			cmd := exec.Command(bin, "-target-config", writeYAML(t, scenario), "-target", "/bin/sh", "-seed", "1", "-save-bundle", input, "-json")
			log, err := cmd.CombinedOutput()
			var exit *exec.ExitError
			if !errors.As(err, &exit) || exit.ExitCode() != exitFail || !strings.Contains(string(log), `"verdict":"FAIL"`) {
				t.Fatalf("live scope=%s returned %v\n%s", tc.scope, err, log)
			}
			events, err := loadNemesisEvents(input)
			if err != nil {
				t.Fatal(err)
			}
			faults := shrinkableFaults(events)
			if len(faults) != 1 || faults[0].Action != "power_cut" || len(faults[0].Targets) != tc.wantTargets ||
				nemesisDetail(faults[0].Details, "scope") != tc.scope ||
				nemesisDetail(faults[0].Details, "dropped_files") != strconv.Itoa(tc.wantTargets) ||
				nemesisDetail(faults[0].Details, "dropped_bytes") != tc.wantBytes {
				t.Fatalf("live scope=%s faults = %+v", tc.scope, faults)
			}
			wantTargets := append([]string(nil), faults[0].Targets...)

			// Shrink must replay the exact saved targets, scope, and restart_delay
			// even if the scenario YAML uses a different action configuration.
			revised := strings.Replace(scenario,
				"{ type: power_cut, scope: "+tc.scope+", restart_delay: 40ms }",
				`{ type: power_cut, scope: single, target: "0", restart_delay: 1s }`, 1)
			withNoise := append(append([]NemesisEvent(nil), faults...),
				NemesisEvent{Action: "heal_all", TimestampNS: int64(10 * time.Millisecond)})
			if err := writeReplayBundle(input, writeYAML(t, revised), "/bin/sh", "power-cut-scope-"+tc.scope, 1,
				replayFacts{Verdict: "FAIL", HasNemesis: true, Nemesis: withNoise}); err != nil {
				t.Fatal(err)
			}
			cmd = exec.Command(bin, "-shrink-bundle", input, "-shrink-out", out, "-shrink-attempts", "1", "-target", "/bin/sh", "-json")
			log, err = cmd.CombinedOutput()
			if err != nil {
				t.Fatalf("shrink scope=%s returned %v\n%s", tc.scope, err, log)
			}
			kept, err := loadNemesisEvents(out)
			if err != nil {
				t.Fatal(err)
			}
			kept = shrinkableFaults(kept)
			if len(kept) != 1 || kept[0].Action != "power_cut" ||
				strings.Join(kept[0].Targets, ",") != strings.Join(wantTargets, ",") ||
				nemesisDetail(kept[0].Details, "scope") != tc.scope ||
				nemesisDetail(kept[0].Details, "dropped_files") != strconv.Itoa(tc.wantTargets) ||
				nemesisDetail(kept[0].Details, "dropped_bytes") != tc.wantBytes ||
				nemesisDetail(kept[0].Details, "restart_delay") != "40ms" {
				t.Fatalf("shrunk scope=%s kept = %+v (want targets %v)\n%s", tc.scope, kept, wantTargets, log)
			}
			assertNoCrashMounts(t, tmp)
		})
	}
}

func assertNoCrashMounts(t *testing.T, dir string) {
	t.Helper()
	for line := range strings.SplitSeq(string(readTestFile(t, "/proc/self/mountinfo")), "\n") {
		fields := strings.Fields(line)
		if len(fields) > 4 && strings.HasPrefix(fields[4], dir+"/") && strings.Contains(line, "fuse.crashfs") {
			t.Fatalf("leaked FUSE mount: %s", line)
		}
	}
}

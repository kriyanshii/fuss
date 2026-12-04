package engine

import (
	"context"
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

	"github.com/kriyanshii/fuss/history"
)

func TestPauseNodeValidation(t *testing.T) {
	base := `
name: pause-val
topology:
  nodes: 3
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
		wantScope string
		wantDur   time.Duration
	}{
		{"default duration and scope", `{ type: pause_node, target: "0" }`, "single", 2 * time.Second},
		{"explicit duration", `{ type: pause_node, target: random, pause_duration: 500ms }`, "single", 500 * time.Millisecond},
		{"majority scope", `{ type: pause_node, scope: majority, pause_duration: 1s }`, "majority", time.Second},
		{"all scope default duration", `{ type: pause_node, scope: all }`, "all", 2 * time.Second},
	}
	for _, tc := range valid {
		t.Run(tc.name, func(t *testing.T) {
			y, err := LoadYAMLTarget(writeYAML(t, fmt.Sprintf(base, tc.action)))
			if err != nil {
				t.Fatalf("unexpected error: %v", err)
			}
			got := y.cfg.Nemesis.Actions[0]
			if got.Scope != tc.wantScope || got.pauseFor != tc.wantDur {
				t.Fatalf("got scope=%q dur=%v; want scope=%q dur=%v", got.Scope, got.pauseFor, tc.wantScope, tc.wantDur)
			}
		})
	}

	invalid := []struct {
		name    string
		action  string
		wantErr string
	}{
		{"zero duration", `{ type: pause_node, target: "0", pause_duration: 0s }`, "pause_duration must be > 0"},
		{"negative duration", `{ type: pause_node, target: "0", pause_duration: -1s }`, "must be >= 0"},
		{"bad duration", `{ type: pause_node, target: "0", pause_duration: nope }`, "pause_duration"},
		{"unknown scope", `{ type: pause_node, scope: rack }`, `pause_node scope "rack" not supported`},
		{"majority with target", `{ type: pause_node, scope: majority, target: "0" }`, `does not accept target`},
		{"all with target", `{ type: pause_node, scope: all, target: random }`, `does not accept target`},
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

func spawnTickingNode(t *testing.T, y *YAMLAdapter, rt *topologyRuntime, idx int) (*topologyNode, string) {
	t.Helper()
	dir := t.TempDir()
	tickFile := filepath.Join(dir, "ticks")
	script := fmt.Sprintf(`(while true; do printf x >> %q; sleep 0.01; done) & wait`, tickFile)
	cmd := exec.Command("/bin/sh", "-c", script)
	cmd.SysProcAttr = &syscall.SysProcAttr{Setpgid: true}
	if err := cmd.Start(); err != nil {
		t.Fatal(err)
	}
	done := make(chan struct{})
	n := &topologyNode{
		Index:    idx,
		PID:      cmd.Process.Pid,
		DataDir:  dir,
		cmd:      cmd,
		waitDone: done,
		args:     []string{"/bin/sh", "-c", script},
	}
	go y.watchCmd(rt, n, cmd, done, n.PID)
	return n, tickFile
}

func fileSize(path string) int64 {
	st, err := os.Stat(path)
	if err != nil {
		return 0
	}
	return st.Size()
}

func waitFileSizeAbove(t *testing.T, path string, min int64, timeout time.Duration) int64 {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		if sz := fileSize(path); sz > min {
			return sz
		}
		time.Sleep(10 * time.Millisecond)
	}
	t.Fatalf("file %s size stayed <= %d after %v", path, min, timeout)
	return 0
}

func TestPauseNodeFreezesAndResumesProcessGroup(t *testing.T) {
	y := &YAMLAdapter{cfg: yamlTarget{Topology: yamlTopology{StopGrace: "200ms"}}}
	rt := &topologyRuntime{Nodes: make([]*topologyNode, 1), procs: newProcTracker()}
	node, tickFile := spawnTickingNode(t, y, rt, 0)
	rt.Nodes[0] = node
	t.Cleanup(func() { _ = y.stopTopology(rt) })

	waitFileSizeAbove(t, tickFile, 2, 2*time.Second)

	if detail := y.pauseNodeFor(rt, 0, 250*time.Millisecond); detail != "" {
		t.Fatalf("pauseNodeFor = %q; want empty", detail)
	}
	// Pausing an already paused node must fail gracefully without clobbering state.
	if detail := y.pauseNodeFor(rt, 0, 50*time.Millisecond); !strings.Contains(detail, "error=node already paused") {
		t.Fatalf("duplicate pauseNodeFor = %q; want error=node already paused", detail)
	}

	// Allow any in-flight write to finish, then verify the background child is frozen.
	time.Sleep(40 * time.Millisecond)
	before := fileSize(tickFile)
	time.Sleep(120 * time.Millisecond)
	during := fileSize(tickFile)
	if during != before {
		t.Fatalf("tick file grew during SIGSTOP pause: before=%d during=%d", before, during)
	}

	// After the 250ms pause elapses, SIGCONT must resume the background child.
	waitFileSizeAbove(t, tickFile, during, 2*time.Second)

	// Kill the node and verify pausing a dead node returns a clean error without stale paused state.
	if _, err := y.killNode(rt, 0, false); err != nil {
		t.Fatalf("killNode: %v", err)
	}
	if detail := y.pauseNodeFor(rt, 0, 50*time.Millisecond); !strings.Contains(detail, "error=node not running") {
		t.Fatalf("pauseNodeFor on dead node = %q; want error=node not running", detail)
	}
	rt.mu.Lock()
	paused := rt.Nodes[0].paused
	rt.mu.Unlock()
	if paused {
		t.Fatal("dead node left marked paused=true")
	}
}

func TestPauseNodeHealAllResumesEarly(t *testing.T) {
	y := &YAMLAdapter{cfg: yamlTarget{Topology: yamlTopology{StopGrace: "200ms"}}}
	rt := &topologyRuntime{Nodes: make([]*topologyNode, 1), procs: newProcTracker()}
	node, tickFile := spawnTickingNode(t, y, rt, 0)
	rt.Nodes[0] = node
	t.Cleanup(func() { _ = y.stopTopology(rt) })

	waitFileSizeAbove(t, tickFile, 2, 2*time.Second)

	origin := time.Now()
	rng := rand.New(rand.NewSource(1))
	y.fireNemesis(nil, rt, yamlNemesisAction{
		Type:          "pause_node",
		Target:        "0",
		Scope:         "single",
		PauseDuration: "30s",
		pauseFor:      30 * time.Second,
	}, rng, origin)

	time.Sleep(40 * time.Millisecond)
	frozen := fileSize(tickFile)
	time.Sleep(100 * time.Millisecond)
	if got := fileSize(tickFile); got != frozen {
		t.Fatalf("node was not paused before heal_all: before=%d after=%d", frozen, got)
	}

	start := time.Now()
	y.fireNemesis(nil, rt, yamlNemesisAction{Type: "heal_all"}, rng, origin)
	waitFileSizeAbove(t, tickFile, frozen, 2*time.Second)
	if elapsed := time.Since(start); elapsed >= 5*time.Second {
		t.Fatalf("heal_all took %v to resume paused node", elapsed)
	}

	rt.mu.Lock()
	paused := rt.Nodes[0].paused
	timer := rt.Nodes[0].pauseTimer
	rt.mu.Unlock()
	if paused || timer != nil {
		t.Fatalf("after heal_all: paused=%v timer=%v; want false, nil", paused, timer)
	}
}

func TestPauseNodeTeardownAndInterruptCleanup(t *testing.T) {
	t.Run("stopTopology mid-pause resumes and reaps majority scope promptly", func(t *testing.T) {
		y := &YAMLAdapter{cfg: yamlTarget{Topology: yamlTopology{StopGrace: "200ms"}}}
		rt := &topologyRuntime{Nodes: make([]*topologyNode, 3), procs: newProcTracker()}
		var pids []int
		for i := range 3 {
			n, tickFile := spawnTickingNode(t, y, rt, i)
			rt.Nodes[i] = n
			pids = append(pids, n.PID)
			waitFileSizeAbove(t, tickFile, 1, 2*time.Second)
		}

		rng := rand.New(rand.NewSource(7))
		y.fireNemesis(nil, rt, yamlNemesisAction{
			Type:          "pause_node",
			Scope:         "majority",
			PauseDuration: "30s",
			pauseFor:      30 * time.Second,
		}, rng, time.Now())

		events, ok := rt.nemesisEvents()
		if !ok || len(events) != 1 || len(events[0].Targets) != 2 {
			t.Fatalf("expected 2 targets for majority pause_node, got %+v", events)
		}

		start := time.Now()
		if err := y.stopTopology(rt); err != nil {
			t.Fatalf("stopTopology: %v", err)
		}
		if elapsed := time.Since(start); elapsed > 3*time.Second {
			t.Fatalf("stopTopology hung on paused nodes: took %v", elapsed)
		}
		for _, pid := range pids {
			if err := syscall.Kill(-pid, 0); !errors.Is(err, syscall.ESRCH) {
				t.Fatalf("process group %d still alive after teardown: %v", pid, err)
			}
		}
	})

	t.Run("SIGINT mid-pause exits 130 with zero leftover processes", func(t *testing.T) {
		const scenario = `
name: pause-interrupt
topology:
  nodes: 1
  start:
    - /bin/sh
    - -c
    - |
      sleep 60 &
      echo "$$ $!" > "${dir}/running.tmp"
      mv "${dir}/running.tmp" "${dir}/running"
      wait
  ready: {file: "${dir}/running"}
  stop_grace: 100ms
nemesis:
  warmup: 20ms
  duration: 30s
  interval: 30s
  actions:
    - { type: pause_node, target: "0", pause_duration: 30s }
`
		bin, cfg := buildFuss(t), writeYAML(t, scenario)
		temp := t.TempDir()
		t.Setenv("TMPDIR", temp)
		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		cmd := exec.CommandContext(ctx, bin, "-target-config", cfg, "-target", "/bin/sh")
		cmd.Stdout, cmd.Stderr = os.Stdout, os.Stderr
		if err := cmd.Start(); err != nil {
			t.Fatal(err)
		}
		defer func() { _ = cmd.Process.Kill(); _ = cmd.Wait() }()

		var leader, child int
		for ctx.Err() == nil {
			markers, _ := filepath.Glob(filepath.Join(temp, "fuss-pause-interrupt-*", "running"))
			if len(markers) == 1 {
				if _, err := fmt.Sscanf(string(readTestFile(t, markers[0])), "%d %d", &leader, &child); err == nil && leader > 0 && child > 0 {
					break
				}
			}
			waitTrial(ctx, 10*time.Millisecond)
		}
		if leader == 0 || child == 0 {
			t.Fatal("pause-interrupt node never started")
		}
		t.Cleanup(func() { _ = syscall.Kill(-leader, syscall.SIGKILL) })

		// Wait until SIGSTOP puts the leader into stopped state (T).
		stopped := false
		for ctx.Err() == nil {
			out, err := exec.Command("ps", "-o", "state=", "-p", fmt.Sprint(leader)).Output()
			if err == nil && strings.Contains(string(out), "T") {
				stopped = true
				break
			}
			waitTrial(ctx, 10*time.Millisecond)
		}
		if !stopped {
			t.Fatal("node never entered stopped state T")
		}

		if err := cmd.Process.Signal(syscall.SIGINT); err != nil {
			t.Fatal(err)
		}
		var exit *exec.ExitError
		if err := cmd.Wait(); !errors.As(err, &exit) || exit.ExitCode() != 128+int(syscall.SIGINT) {
			t.Fatalf("wait = %v; want exit %d", err, 128+int(syscall.SIGINT))
		}
		if err := syscall.Kill(-leader, 0); !errors.Is(err, syscall.ESRCH) {
			t.Fatalf("paused process group %d survived SIGINT: %v", leader, err)
		}
		if entries, err := os.ReadDir(temp); err != nil || len(entries) != 0 {
			t.Fatalf("interrupted temp dir has leftover entries %v: %v", entries, err)
		}
	})
}

func TestPauseNodeReportingAndSometimes(t *testing.T) {
	ops := []history.OpRecord{
		{Process: 1, Op: history.OpPut, Key: "k", Value: "v1", Status: history.StatusOK, CallNS: 10, ReturnNS: 20},
		{Process: 2, Op: history.OpGet, Key: "k", Value: "", Status: history.StatusOK, CallNS: 30, ReturnNS: 40},
	}

	t.Run("successful pause_node reported in summary and satisfies SOMETIMES", func(t *testing.T) {
		ev := NemesisEvent{
			TimestampNS: 15,
			Action:      "pause_node",
			Targets:     []string{"node_0"},
			Details:     "pause_duration=2s",
		}
		events := []NemesisEvent{ev}
		if !nemesisActionExecuted(ev) || !nemesisActionFired(ev) {
			t.Fatalf("expected successful pause_node executed and fired")
		}
		if !faultActionFired(events, "pause_node") || !faultDuringInflight(ops, events) {
			t.Fatalf("expected successful pause_node to satisfy SOMETIMES checks")
		}
		cr, _ := runCoreChecks(coreSpec{ops: ops, nemesis: events, porcupine: true, porcupineTimeout: time.Second})
		if !strings.Contains(cr.Summary, "action=pause_node targets=node_0") ||
			!strings.Contains(cr.Summary, "pause_duration=2s") {
			t.Fatalf("summary missing pause_node details:\n%s", cr.Summary)
		}
	})

	t.Run("partial multi-node pause_node reported with error preserved", func(t *testing.T) {
		ev := NemesisEvent{
			TimestampNS: 15,
			Action:      "pause_node",
			Targets:     []string{"node_0", "node_1"},
			Details:     "scope=majority pause_duration=2s paused=1 error=node already paused",
		}
		events := []NemesisEvent{ev}
		if !nemesisActionExecuted(ev) || !nemesisActionFired(ev) {
			t.Fatalf("expected partial pause_node executed and fired")
		}
		if !faultActionFired(events, "pause_node") || !faultDuringInflight(ops, events) {
			t.Fatalf("expected partial pause_node to satisfy SOMETIMES checks")
		}
		cr, _ := runCoreChecks(coreSpec{ops: ops, nemesis: events, porcupine: true, porcupineTimeout: time.Second})
		if !strings.Contains(cr.Summary, "scope=majority pause_duration=2s paused=1 error=node already paused") {
			t.Fatalf("summary missing partial pause_node details:\n%s", cr.Summary)
		}
	})

	t.Run("failed or skipped pause_node rejected from summary and SOMETIMES", func(t *testing.T) {
		cases := []NemesisEvent{
			{TimestampNS: 15, Action: "pause_node", Targets: []string{"node_0"}, Details: "pause_duration=2s error=node not running"},
			{TimestampNS: 15, Action: "pause_node", Targets: []string{"node_0"}, Details: "pause_duration=2s error=node already paused"},
			{TimestampNS: 15, Action: "pause_node", Targets: nil, Details: "scope=majority pause_duration=2s error=no running topology nodes"},
			{TimestampNS: 15, Action: "pause_node", Targets: []string{"node_0"}, Details: "pause_duration=2s error=failed paused=1"},
		}
		for _, ev := range cases {
			if nemesisActionExecuted(ev) || nemesisActionFired(ev) {
				t.Fatalf("failed pause_node must not be reported as run: %+v", ev)
			}
			events := []NemesisEvent{ev}
			if faultActionFired(events, "pause_node") || faultDuringInflight(ops, events) {
				t.Fatalf("failed pause_node satisfied SOMETIMES: %+v", ev)
			}
			cr, _ := runCoreChecks(coreSpec{ops: ops, nemesis: events, porcupine: true, porcupineTimeout: time.Second})
			if !strings.Contains(cr.Summary, "nemesis:\n(none)\n") {
				t.Fatalf("summary included failed pause_node:\n%s", cr.Summary)
			}
		}
	})

	t.Run("actionForReplay restores pause_node scope and duration", func(t *testing.T) {
		y := &YAMLAdapter{}
		got := y.actionForReplay(NemesisEvent{
			Action:  "pause_node",
			Targets: []string{"node_0", "node_2"},
			Details: "scope=majority pause_duration=750ms",
		})
		if got.Scope != "majority" || got.pauseFor != 750*time.Millisecond || got.PauseDuration != "750ms" {
			t.Fatalf("actionForReplay = %+v; want scope=majority pauseFor=750ms", got)
		}
	})

	t.Run("actionForReplay preserves single scope when YAML also has majority pause_node", func(t *testing.T) {
		y := &YAMLAdapter{cfg: yamlTarget{Nemesis: yamlNemesis{Actions: []yamlNemesisAction{
			{Type: "pause_node", Scope: "majority", PauseDuration: "3s", pauseFor: 3 * time.Second},
			{Type: "pause_node", Scope: "single", Target: "1", PauseDuration: "750ms", pauseFor: 750 * time.Millisecond},
		}}}}
		got := y.actionForReplay(NemesisEvent{
			Action:  "pause_node",
			Targets: []string{"node_1"},
			Details: "pause_duration=750ms",
		})
		if got.Scope != "single" || got.Target != "node_1" || got.pauseFor != 750*time.Millisecond {
			t.Fatalf("actionForReplay = %+v; want scope=single target=node_1 pauseFor=750ms", got)
		}
		if details := actionDetails(got, ""); strings.Contains(details, "scope=majority") {
			t.Fatalf("replayed single-node actionDetails leaked majority scope: %q", details)
		}
	})
}

func TestPauseNodeExternalDeathDisarmsPauseState(t *testing.T) {
	y := &YAMLAdapter{cfg: yamlTarget{Topology: yamlTopology{StopGrace: "200ms"}}}
	rt := &topologyRuntime{Nodes: make([]*topologyNode, 1), procs: newProcTracker()}
	node, tickFile := spawnTickingNode(t, y, rt, 0)
	rt.Nodes[0] = node
	t.Cleanup(func() { _ = y.stopTopology(rt) })

	waitFileSizeAbove(t, tickFile, 1, 2*time.Second)

	if detail := y.pauseNodeFor(rt, 0, 50*time.Millisecond); detail != "" {
		t.Fatalf("pauseNodeFor = %q; want empty", detail)
	}
	rt.mu.Lock()
	genBeforeKill := node.pauseGen
	pid := node.PID
	done := node.waitDone
	if !node.paused || node.pauseTimer == nil {
		rt.mu.Unlock()
		t.Fatalf("expected paused=true and non-nil pauseTimer before external kill")
	}
	rt.mu.Unlock()

	// Externally SIGKILL the paused process group and wait for watchCmd to reap it.
	if err := syscall.Kill(-pid, syscall.SIGKILL); err != nil {
		t.Fatalf("external SIGKILL: %v", err)
	}
	select {
	case <-done:
	case <-time.After(2 * time.Second):
		t.Fatal("watchCmd did not observe externally killed paused node")
	}

	rt.mu.Lock()
	dead := node.dead
	paused := node.paused
	timer := node.pauseTimer
	genAfterKill := node.pauseGen
	rt.mu.Unlock()
	if !dead || paused || timer != nil || genAfterKill <= genBeforeKill {
		t.Fatalf("after external SIGKILL: dead=%v paused=%v timer=%v pauseGen=%d (before=%d)",
			dead, paused, timer, genAfterKill, genBeforeKill)
	}

	// Neither stale timer expiry, heal_all, nor teardown should modify state or fail.
	y.contNode(rt, 0, genBeforeKill)
	y.nemesisUnpauseAll(rt)
	time.Sleep(80 * time.Millisecond)
	if err := y.stopTopology(rt); err != nil {
		t.Fatalf("stopTopology after external kill: %v", err)
	}
}

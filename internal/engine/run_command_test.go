package engine

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"syscall"
	"testing"
	"time"
	"unicode/utf8"
)

func TestRunCommandValidation(t *testing.T) {
	const head = `name: fixture
binary:
  default: "true"
topology:
  nodes: 3
  start: ["true"]
nemesis:
  duration: 1s
  interval: 1s
  actions:
`
	valid := []struct {
		name string
		body string
		want func(t *testing.T, a yamlNemesisAction)
	}{
		{
			name: "minimal",
			body: "    - type: run_command\n      cmd: [\"/bin/true\"]\n",
			want: func(t *testing.T, a yamlNemesisAction) {
				if a.Name != "run_command" || a.Target != "random" || a.OnError != "record" || a.cmdTimeout != 10*time.Second || len(a.HealCmd) != 0 || a.holdFor != 0 {
					t.Fatalf("defaults %+v timeout %s hold %s", a, a.cmdTimeout, a.holdFor)
				}
				if len(a.expectExit) != 1 || a.expectExit[0] != 0 {
					t.Fatalf("expect_exit default %+v", a.expectExit)
				}
			},
		},
		{
			name: "paired heal",
			body: "    - type: run_command\n      cmd: [\"/bin/true\"]\n      heal_cmd: [\"/bin/true\"]\n      duration: 4s\n",
			want: func(t *testing.T, a yamlNemesisAction) {
				if a.holdFor != 4*time.Second || len(a.HealCmd) != 1 {
					t.Fatalf("hold %s heal %v", a.holdFor, a.HealCmd)
				}
			},
		},
		{
			name: "target none",
			body: "    - type: run_command\n      target: none\n      cmd: [\"/bin/true\"]\n",
			want: func(t *testing.T, a yamlNemesisAction) {
				if a.Target != "none" {
					t.Fatalf("target %q", a.Target)
				}
			},
		},
		{
			name: "pinned node_1",
			body: "    - type: run_command\n      target: node_1\n      cmd: [\"/bin/true\"]\n",
			want: func(t *testing.T, a yamlNemesisAction) {
				if a.Target != "node_1" {
					t.Fatalf("target %q", a.Target)
				}
			},
		},
	}
	for _, tc := range valid {
		t.Run(tc.name, func(t *testing.T) {
			a, err := LoadYAMLTarget(writeYAML(t, head+tc.body))
			if err != nil {
				t.Fatal(err)
			}
			tc.want(t, a.cfg.Nemesis.Actions[0])
		})
	}
	invalid := []struct{ name, body, want string }{
		{"empty cmd", "    - type: run_command\n      cmd: []\n", "cmd"},
		{"empty cmd0", "    - type: run_command\n      cmd: [\"\"]\n", "cmd"},
		{"empty heal", "    - type: run_command\n      cmd: [\"/bin/true\"]\n      heal_cmd: [\"\"]\n      duration: 1s\n", "heal_cmd"},
		{"heal without duration", "    - type: run_command\n      cmd: [\"/bin/true\"]\n      heal_cmd: [\"/bin/true\"]\n", "duration"},
		{"duration without heal", "    - type: run_command\n      cmd: [\"/bin/true\"]\n      duration: 1s\n", "heal_cmd"},
		{"zero duration", "    - type: run_command\n      cmd: [\"/bin/true\"]\n      heal_cmd: [\"/bin/true\"]\n      duration: 0s\n", "duration"},
		{"zero timeout", "    - type: run_command\n      cmd: [\"/bin/true\"]\n      timeout: 0s\n", "timeout"},
		{"negative timeout", "    - type: run_command\n      cmd: [\"/bin/true\"]\n      timeout: -1ms\n", "timeout"},
		{"target leader", "    - type: run_command\n      target: leader\n      cmd: [\"/bin/true\"]\n", "leader"},
		{"target follower", "    - type: run_command\n      target: follower\n      cmd: [\"/bin/true\"]\n", "follower"},
		{"node_99", "    - type: run_command\n      target: node_99\n      cmd: [\"/bin/true\"]\n", "outside"},
		{"bad on_error", "    - type: run_command\n      cmd: [\"/bin/true\"]\n      on_error: abort\n", "on_error"},
		{"empty expect_exit", "    - type: run_command\n      cmd: [\"/bin/true\"]\n      expect_exit: []\n", "expect_exit"},
		{"expect_exit range", "    - type: run_command\n      cmd: [\"/bin/true\"]\n      expect_exit: [256]\n", "expect_exit"},
		{"expect_exit on kill", "    - type: kill_node\n      target: random\n      expect_exit: [0]\n", "expect_exit"},
	}
	for _, tc := range invalid {
		t.Run(tc.name, func(t *testing.T) {
			_, err := LoadYAMLTarget(writeYAML(t, head+tc.body))
			if err == nil || !strings.Contains(err.Error(), tc.want) {
				t.Fatalf("error %v, want %q", err, tc.want)
			}
		})
	}
}

func TestRunCommandEnv(t *testing.T) {
	nodes := []TopologyNode{
		{I: 0, ID: "node_0", ClientAddr: "127.0.0.1:1000", ClientProxyAddr: "127.0.0.1:2000", PeerAddr: "127.0.0.1:3000", DataDir: "/data/0"},
		{I: 1, ID: "node_1", ClientAddr: "127.0.0.1:1001", ClientProxyAddr: "127.0.0.1:2001", PeerAddr: "127.0.0.1:3001", DataDir: "/data/1"},
		{I: 2, ID: "node_2", ClientAddr: "127.0.0.1:1002", ClientProxyAddr: "127.0.0.1:2002", PeerAddr: "127.0.0.1:3002", DataDir: "/data/2"},
	}
	base := []string{"PATH=/bin", "FUSS_PHASE=stale", "FUSS_TARGET_ID=nope", "OTHER=1"}
	t.Run("proxied", func(t *testing.T) {
		env := envMap(buildFussCommandEnv(base, nodes, 1, "inject"))
		if env["PATH"] != "/bin" || env["OTHER"] != "1" {
			t.Fatalf("inherited %+v", env)
		}
		if env["FUSS_PHASE"] != "inject" || env["FUSS_TARGET_ID"] != "node_1" || env["FUSS_TARGET_INDEX"] != "1" {
			t.Fatalf("identity %+v", env)
		}
		if env["FUSS_TARGET_CLIENT_ADDR"] != "127.0.0.1:1001" || env["FUSS_TARGET_CLIENT_PROXY_ADDR"] != "127.0.0.1:2001" || env["FUSS_TARGET_PEER_ADDR"] != "127.0.0.1:3001" || env["FUSS_TARGET_DATA_DIR"] != "/data/1" {
			t.Fatalf("target addrs %+v", env)
		}
		if env["FUSS_ALL_CLIENT_ADDRS"] != "127.0.0.1:1000,127.0.0.1:1001,127.0.0.1:1002" {
			t.Fatalf("all %s", env["FUSS_ALL_CLIENT_ADDRS"])
		}
		if env["FUSS_OTHER_CLIENT_ADDRS"] != "127.0.0.1:1000,127.0.0.1:1002" || env["FUSS_OTHER_CLIENT_ADDR"] != "127.0.0.1:1000" {
			t.Fatalf("other %s %s", env["FUSS_OTHER_CLIENT_ADDRS"], env["FUSS_OTHER_CLIENT_ADDR"])
		}
		if strings.Contains(env["FUSS_ALL_CLIENT_ADDRS"], ":2000") || strings.Contains(env["FUSS_OTHER_CLIENT_ADDRS"], "1001") {
			t.Fatalf("client lists used a proxy or included the target: %+v", env)
		}
		if got := countKey(buildFussCommandEnv(base, nodes, 1, "heal"), "FUSS_PHASE"); got != 1 {
			t.Fatalf("duplicate FUSS_PHASE count %d", got)
		}
	})
	t.Run("no proxy", func(t *testing.T) {
		plain := append([]TopologyNode(nil), nodes...)
		for i := range plain {
			plain[i].ClientProxyAddr = ""
		}
		env := envMap(buildFussCommandEnv(base, plain, 0, "heal"))
		if env["FUSS_TARGET_CLIENT_PROXY_ADDR"] != "" || env["FUSS_TARGET_CLIENT_ADDR"] != "127.0.0.1:1000" || env["FUSS_TARGET_PEER_ADDR"] != "127.0.0.1:3000" {
			t.Fatalf("%+v", env)
		}
		if env["FUSS_ALL_CLIENT_ADDRS"] != "127.0.0.1:1000,127.0.0.1:1001,127.0.0.1:1002" || strings.Contains(env["FUSS_ALL_CLIENT_ADDRS"], ":3000") {
			t.Fatalf("all %s", env["FUSS_ALL_CLIENT_ADDRS"])
		}
	})
	t.Run("target none", func(t *testing.T) {
		env := envMap(buildFussCommandEnv(nil, nodes, -1, "inject"))
		if env["FUSS_TARGET_ID"] != "" || env["FUSS_TARGET_INDEX"] != "" || env["FUSS_TARGET_CLIENT_ADDR"] != "" || env["FUSS_TARGET_CLIENT_PROXY_ADDR"] != "" || env["FUSS_TARGET_PEER_ADDR"] != "" || env["FUSS_TARGET_DATA_DIR"] != "" {
			t.Fatalf("target fields %+v", env)
		}
		if env["FUSS_OTHER_CLIENT_ADDRS"] != env["FUSS_ALL_CLIENT_ADDRS"] || env["FUSS_OTHER_CLIENT_ADDR"] != "127.0.0.1:1000" {
			t.Fatalf("other %+v", env)
		}
	})
	t.Run("sole node", func(t *testing.T) {
		env := envMap(buildFussCommandEnv(nil, nodes[:1], 0, "inject"))
		if env["FUSS_OTHER_CLIENT_ADDRS"] != "" || env["FUSS_OTHER_CLIENT_ADDR"] != "" || env["FUSS_ALL_CLIENT_ADDRS"] != "127.0.0.1:1000" {
			t.Fatalf("%+v", env)
		}
	})
}

func TestRunCommandInjectAndHeal(t *testing.T) {
	t.Run("timer then not again", func(t *testing.T) {
		logPath := filepath.Join(t.TempDir(), "env.log")
		script := writeRunScript(t, logPath, "")
		body := runCommandYAML(3, true, fmt.Sprintf(`
  warmup: 10ms
  duration: 250ms
  interval: 250ms
  quiet_period: 20ms
  actions:
    - type: run_command
      name: mark
      target: node_1
      cmd: ["/bin/sh", %s]
      heal_cmd: ["/bin/sh", %s]
      duration: 40ms
      timeout: 2s
`, yamlString(script), yamlString(script)), "    - else: PASS\n")
		result := runCommandTrial(t, body, 1)
		if result.verdict != "PASS" {
			t.Fatalf("verdict %s %v", result.verdict, result.problems)
		}
		lines := readLines(t, logPath)
		if len(lines) != 2 || !strings.HasPrefix(lines[0], "inject ") || !strings.HasPrefix(lines[1], "heal ") {
			t.Fatalf("lines %#v", lines)
		}
		inject := strings.Fields(lines[0])
		heal := strings.Fields(lines[1])
		node := result.topology[1]
		if inject[1] != "node_1" || heal[1] != "node_1" || inject[2] != node.ClientAddr || heal[2] != node.ClientAddr {
			t.Fatalf("lines %#v node %+v", lines, node)
		}
		if inject[2] == node.ClientProxyAddr || inject[2] == "" {
			t.Fatalf("client addr %q proxy %q", inject[2], node.ClientProxyAddr)
		}
		other := strings.Split(inject[3], ",")
		if len(other) != 2 || other[0] != result.topology[0].ClientAddr || other[1] != result.topology[2].ClientAddr {
			t.Fatalf("other %v topology %+v", other, result.topology)
		}
		phases := runCommandPhases(result.nemesis, "mark")
		if len(phases) != 2 || phases[0] != "inject" || phases[1] != "heal" {
			t.Fatalf("events %+v", result.nemesis)
		}
	})
	t.Run("end of trial once", func(t *testing.T) {
		logPath := filepath.Join(t.TempDir(), "env.log")
		script := writeRunScript(t, logPath, "")
		body := runCommandYAML(1, false, fmt.Sprintf(`
  warmup: 5ms
  duration: 120ms
  interval: 120ms
  quiet_period: 10ms
  actions:
    - type: run_command
      name: late
      target: node_0
      cmd: ["/bin/sh", %s]
      heal_cmd: ["/bin/sh", %s]
      duration: 30s
      timeout: 2s
`, yamlString(script), yamlString(script)), "    - else: PASS\n")
		result := runCommandTrial(t, body, 2)
		if result.verdict != "PASS" {
			t.Fatalf("verdict %s %v", result.verdict, result.problems)
		}
		lines := readLines(t, logPath)
		if len(lines) != 2 || !strings.HasPrefix(lines[0], "inject ") || !strings.HasPrefix(lines[1], "heal ") {
			t.Fatalf("lines %#v", lines)
		}
		if strings.Fields(lines[0])[2] != result.topology[0].ClientAddr {
			t.Fatalf("addr %q node %+v", lines[0], result.topology[0])
		}
	})
}

func TestRunCommandOnError(t *testing.T) {
	t.Run("record continues", func(t *testing.T) {
		body := runCommandYAML(1, false, `
  duration: 40ms
  interval: 40ms
  actions:
    - type: run_command
      name: boom
      target: node_0
      cmd: ["/bin/sh", "-c", "exit 7"]
      on_error: record
      timeout: 2s
`, "    - else: PASS\n")
		result := runCommandTrial(t, body, 3)
		if result.verdict != "PASS" {
			t.Fatalf("verdict %s reason %s %v", result.verdict, result.reason, result.problems)
		}
		ev := findRunEvent(t, result.nemesis, "boom", "inject")
		if ev.ExitCode == nil || *ev.ExitCode != 7 || ev.TimedOut {
			t.Fatalf("%+v", ev)
		}
		if nemesisActionExecuted(ev) || nemesisActionFired(ev) || faultActionFired(result.nemesis, "run_command") {
			t.Fatalf("failed inject must not satisfy fault_action_fired: %+v", ev)
		}
		if !hasAction(result.nemesis, "heal_all") {
			t.Fatalf("schedule stopped early: %+v", result.nemesis)
		}
	})
	t.Run("fail_trial", func(t *testing.T) {
		body := runCommandYAML(1, false, `
  duration: 2s
  interval: 2s
  actions:
    - type: run_command
      name: boom
      target: node_0
      cmd: ["/bin/sh", "-c", "exit 7"]
      on_error: fail_trial
      timeout: 2s
`, "    - else: PASS\n")
		result := runCommandTrial(t, body, 4)
		if result.verdict != "UNKNOWN" || !strings.Contains(result.reason, runCommandFailed) {
			t.Fatalf("verdict %s reason %q %v", result.verdict, result.reason, result.problems)
		}
		ev := findRunEvent(t, result.nemesis, "boom", "inject")
		if ev.ExitCode == nil || *ev.ExitCode != 7 {
			t.Fatalf("%+v", ev)
		}
	})
	t.Run("missing binary", func(t *testing.T) {
		body := runCommandYAML(1, false, `
  duration: 2s
  interval: 2s
  actions:
    - type: run_command
      name: missing
      target: none
      cmd: ["/nonexistent/fuss-missing-bin"]
      on_error: record
      timeout: 2s
`, "    - else: PASS\n")
		result := runCommandTrial(t, body, 5)
		if result.verdict != "UNKNOWN" || !strings.Contains(result.reason, runCommandNotFound) {
			t.Fatalf("verdict %s reason %q %v", result.verdict, result.reason, result.problems)
		}
	})
}

func TestRunCommandTimeoutKillsProcessGroup(t *testing.T) {
	dir := t.TempDir()
	childFile := filepath.Join(dir, "child")
	parentFile := filepath.Join(dir, "parent")
	script := "sleep 30 & echo $! > \"$1\"; echo $$ > \"$2\"; wait"
	res := runFussCommand(context.Background(), []string{"/bin/sh", "-c", script, "sh", childFile, parentFile}, os.Environ(), 200*time.Millisecond)
	if !res.TimedOut {
		t.Fatalf("timed_out false: %+v", res)
	}
	child := mustPID(t, childFile)
	parent := mustPID(t, parentFile)
	if err := syscall.Kill(child, 0); !errors.Is(err, syscall.ESRCH) {
		t.Fatalf("grandchild %d still alive: %v", child, err)
	}
	if err := syscall.Kill(parent, 0); !errors.Is(err, syscall.ESRCH) {
		t.Fatalf("child %d still alive: %v", parent, err)
	}
}

func TestRunCommandCancelSkipsHeal(t *testing.T) {
	dir := t.TempDir()
	childFile := filepath.Join(dir, "child")
	parentFile := filepath.Join(dir, "parent")
	healFile := filepath.Join(dir, "healed")
	inject := fmt.Sprintf("sleep 30 & echo $! > %q; echo $$ > %q; wait", childFile, parentFile)
	rt := &topologyRuntime{
		Nodes:        []*topologyNode{{Index: 0, DataDir: dir, Ready: true}},
		clientListen: []string{"127.0.0.1:9"},
		peerListen:   []string{"127.0.0.1:10"},
		Nemesis:      &nemesisRun{},
	}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	trial := NewBaseTrial(1, dir, "/bin/sh", "cancel")
	trial.ctx = ctx
	go func() {
		if _, err := waitPIDFile(childFile); err != nil {
			return
		}
		if _, err := waitPIDFile(parentFile); err != nil {
			return
		}
		cancel()
	}()
	y := &YAMLAdapter{}
	y.fireRunCommand(trial, rt, yamlNemesisAction{
		Type:       "run_command",
		Name:       "cancel",
		Target:     "node_0",
		Cmd:        []string{"/bin/sh", "-c", inject},
		HealCmd:    []string{"/bin/sh", "-c", "echo healed > " + strconv.Quote(healFile)},
		OnError:    "record",
		cmdTimeout: 5 * time.Second,
		holdFor:    20 * time.Millisecond,
	}, nil, time.Now())
	y.healPendingRunCommands(trial, rt, time.Now())
	if _, err := os.Stat(healFile); !os.IsNotExist(err) {
		t.Fatalf("heal_cmd ran: %v", err)
	}
	phases := runCommandPhases(mustEvents(t, rt), "cancel")
	if len(phases) != 1 || phases[0] != "inject" {
		t.Fatalf("phases %v", phases)
	}
	child := mustPID(t, childFile)
	parent := mustPID(t, parentFile)
	if err := syscall.Kill(child, 0); !errors.Is(err, syscall.ESRCH) {
		t.Fatalf("grandchild %d still alive: %v", child, err)
	}
	if err := syscall.Kill(parent, 0); !errors.Is(err, syscall.ESRCH) {
		t.Fatalf("child %d still alive: %v", parent, err)
	}
}

func TestRunCommandReplayMovedBundle(t *testing.T) {
	root := t.TempDir()
	logPath := filepath.Join(root, "seen.log")
	script := writeRunScript(t, logPath, "")
	body := runCommandYAML(3, true, fmt.Sprintf(`
  warmup: 5ms
  duration: 80ms
  interval: 80ms
  quiet_period: 10ms
  actions:
    - type: run_command
      name: pick
      target: random
      cmd: ["/bin/sh", %s]
      heal_cmd: ["/bin/sh", %s]
      duration: 20ms
      timeout: 2s
`, yamlString(script), yamlString(script)), "    - else: FAIL\n")
	result := runCommandTrial(t, body, 11)
	if result.verdict != "FAIL" {
		t.Fatalf("verdict %s %v", result.verdict, result.problems)
	}
	live := findRunEvent(t, result.nemesis, "pick", "inject")
	if live.TargetNodeID == "" || live.TargetIndex == nil {
		t.Fatalf("live event %+v", live)
	}
	bundle := filepath.Join(root, "bundle")
	scenario := writeYAML(t, body)
	if err := writeReplayBundle(bundle, scenario, "/bin/sh", "run-command", 11, replayFacts{
		Verdict:        "FAIL",
		HasNemesis:     true,
		Nemesis:        result.nemesis,
		Topology:       result.topology,
		FailureSummary: "FAIL\n",
	}); err != nil {
		t.Fatal(err)
	}
	moved := filepath.Join(root, "moved")
	if err := os.Rename(bundle, moved); err != nil {
		t.Fatal(err)
	}
	t.Chdir(moved)
	code, stdout, stderr := callCLI(t, "-replay-bundle", ".")
	if code != exitPass {
		t.Fatalf("replay exit %d\nstdout:\n%s\nstderr:\n%s", code, stdout, stderr)
	}
	injects := filterPhase(readLines(t, logPath), "inject")
	if len(injects) < 2 {
		t.Fatalf("inject lines %#v", injects)
	}
	liveFields := strings.Fields(injects[0])
	replayFields := strings.Fields(injects[1])
	if liveFields[1] != live.TargetNodeID || replayFields[1] != live.TargetNodeID {
		t.Fatalf("target live %s event %s replay %s", liveFields[1], live.TargetNodeID, replayFields[1])
	}
	if replayFields[2] == liveFields[2] || replayFields[2] == "" {
		t.Fatalf("replay reused %q", replayFields[2])
	}
	origAddr := ""
	for _, n := range result.topology {
		if n.ID == live.TargetNodeID {
			origAddr = n.ClientAddr
		}
	}
	if replayFields[2] == origAddr {
		t.Fatalf("replay kept stale addr %s", origAddr)
	}

	events, err := loadNemesisEvents(moved)
	if err != nil {
		t.Fatal(err)
	}
	next := (*live.TargetIndex + 1) % 3
	nextID := nodeName(next)
	for i := range events {
		if events[i].Action != "run_command" {
			continue
		}
		events[i].TargetIndex = intPtr(next)
		events[i].TargetNodeID = nextID
		events[i].Targets = []string{nextID}
	}
	adapter, err := LoadYAMLTarget(filepath.Join(moved, "scenario.yaml"))
	if err != nil {
		t.Fatal(err)
	}
	adapter.replaySchedule = &events
	bin, _, err := adapter.ResolveBinary("")
	if err != nil {
		t.Fatal(err)
	}
	edited, err := runAdapterTrial(adapter, 11, bin, true)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if edited != nil {
			os.RemoveAll(edited.dir)
		}
	})
	if edited.verdict != "FAIL" {
		t.Fatalf("edited verdict %s %v", edited.verdict, edited.problems)
	}
	got := findRunEvent(t, edited.nemesis, "pick", "inject")
	if got.TargetNodeID != nextID {
		t.Fatalf("replayed target %s, want %s", got.TargetNodeID, nextID)
	}
	injects = filterPhase(readLines(t, logPath), "inject")
	if len(injects) < 3 {
		t.Fatalf("inject lines %#v", injects)
	}
	editedFields := strings.Fields(injects[len(injects)-1])
	if editedFields[1] != nextID {
		t.Fatalf("env target %q want %s (%q)", editedFields[1], nextID, injects[len(injects)-1])
	}
	var fresh string
	for _, n := range edited.topology {
		if n.ID == nextID {
			fresh = n.ClientAddr
		}
	}
	if editedFields[2] != fresh || fresh == "" || fresh == origAddr {
		t.Fatalf("env addr %q fresh %q stale %q", editedFields[2], fresh, origAddr)
	}
}

func TestRunCommandShrinkAtomic(t *testing.T) {
	fault, noop := NemesisEvent{
		Action: "run_command", Phase: "inject", Name: "fault", Pair: "fault", HealCmd: []string{"/bin/true"},
	}, NemesisEvent{
		Action: "run_command", Phase: "heal", Name: "fault", Pair: "fault",
	}
	idle, idleHeal := NemesisEvent{
		Action: "run_command", Phase: "inject", Name: "noop", Pair: "noop", HealCmd: []string{"/bin/true"},
	}, NemesisEvent{
		Action: "run_command", Phase: "heal", Name: "noop", Pair: "noop",
	}
	units := atomicFaultUnits([]NemesisEvent{fault, idle, noop, idleHeal, {Action: "heal_all", Details: "recovery"}})
	if len(units) != 3 || len(units[0]) != 2 || units[0][0].Name != "fault" || units[0][1].Phase != "heal" || len(units[1]) != 2 || units[1][0].Name != "noop" {
		t.Fatalf("units %+v", units)
	}

	root := t.TempDir()
	faultScript := writePhaseScript(t, root, "fault", true)
	noopScript := writePhaseScript(t, root, "noop", false)
	scenario := fmt.Sprintf(`
name: shrink-run
binary:
  default: sh
  extra: ["/bin/sh"]
topology:
  nodes: 1
  data_dir: "${dir}/node${i}"
  ports: {base: 0}
  start: ["/bin/sh", "-c", "printf '%%s\\n' up > \"${data_dir}/ready\"; exec sleep 30"]
  ready:
    file: "${data_dir}/ready"
    contains: up
    timeout: 2s
  stop_grace: 50ms
nemesis:
  warmup: 1ms
  duration: 100ms
  interval: 100ms
  quiet_period: 10ms
  actions:
    - type: run_command
      name: fault
      target: node_0
      cmd: ["/bin/sh", %s]
      heal_cmd: ["/bin/sh", %s]
      duration: 20ms
      timeout: 2s
    - type: run_command
      name: noop
      target: node_0
      cmd: ["/bin/sh", %s]
      heal_cmd: ["/bin/sh", %s]
      duration: 20ms
      timeout: 2s
check:
  command:
    command: ["/bin/sh", "-c", "if [ -f \"${dir}/node0/fault\" ]; then echo yes; else echo no; fi"]
    as: fault
  rules:
    - if: {fault_contains: "yes"}
      verdict: FAIL
    - else: PASS
`, yamlString(faultScript), yamlString(faultScript), yamlString(noopScript), yamlString(noopScript))
	scenarioPath := writeYAML(t, scenario)
	cmd := []string{"/bin/sh", faultScript}
	idleCmd := []string{"/bin/sh", noopScript}
	events := []NemesisEvent{
		{TimestampNS: int64(2 * time.Millisecond), Action: "run_command", Name: "fault", Phase: "inject", TargetNodeID: "node_0", TargetIndex: intPtr(0), Targets: []string{"node_0"}, Cmd: cmd, HealCmd: cmd, TimeoutMS: 2000, OnError: "record", Pair: "fault"},
		{TimestampNS: int64(15 * time.Millisecond), Action: "run_command", Name: "fault", Phase: "heal", TargetNodeID: "node_0", TargetIndex: intPtr(0), Targets: []string{"node_0"}, Cmd: cmd, HealCmd: cmd, TimeoutMS: 2000, OnError: "record", Pair: "fault"},
		{TimestampNS: int64(30 * time.Millisecond), Action: "run_command", Name: "noop", Phase: "inject", TargetNodeID: "node_0", TargetIndex: intPtr(0), Targets: []string{"node_0"}, Cmd: idleCmd, HealCmd: idleCmd, TimeoutMS: 2000, OnError: "record", Pair: "noop"},
		{TimestampNS: int64(45 * time.Millisecond), Action: "run_command", Name: "noop", Phase: "heal", TargetNodeID: "node_0", TargetIndex: intPtr(0), Targets: []string{"node_0"}, Cmd: idleCmd, HealCmd: idleCmd, TimeoutMS: 2000, OnError: "record", Pair: "noop"},
	}
	dir := filepath.Join(root, "bundle")
	if err := writeReplayBundle(dir, scenarioPath, "/bin/sh", "shrink-run", 1, replayFacts{
		Verdict:        "FAIL",
		HasNemesis:     true,
		Nemesis:        events,
		FailureSummary: "FAIL\n",
	}); err != nil {
		t.Fatal(err)
	}
	out := filepath.Join(root, "shrunk")
	code, stdout, stderr := callCLI(t, "shrink", dir, "-out", out)
	if code != exitPass {
		t.Fatalf("shrink exit %d\nstdout:\n%s\nstderr:\n%s", code, stdout, stderr)
	}
	saved, err := loadNemesisEvents(out)
	if err != nil {
		t.Fatal(err)
	}
	var faultEvents, noopEvents []NemesisEvent
	for _, ev := range saved {
		switch ev.Name {
		case "fault":
			faultEvents = append(faultEvents, ev)
		case "noop":
			noopEvents = append(noopEvents, ev)
		}
	}
	if len(noopEvents) != 0 {
		t.Fatalf("noop kept: %+v", noopEvents)
	}
	if len(faultEvents) != 2 || faultEvents[0].Phase != "inject" || faultEvents[1].Phase != "heal" || len(faultEvents[0].HealCmd) == 0 || faultEvents[0].TargetNodeID != "node_0" || faultEvents[1].TargetNodeID != "node_0" {
		t.Fatalf("fault pair %+v", faultEvents)
	}
}

func TestRunCommandTriageAndLegacyBundle(t *testing.T) {
	legacy := []byte(`{
  "format": 1,
  "fuss_revision": "v0.8.0",
  "target": {"name": "legacy", "binary": "true", "checksum": "sha256:legacy"},
  "seed": 1,
  "scenario": "scenario.yaml",
  "scenario_sha256": "sha256:abc",
  "inputs": {"seed": 1, "n": 1, "scenario": "scenario.yaml"},
  "ack": {"line": ""},
  "cut": {"target": "", "direction": "", "trigger_fired": false, "links_cut": 0, "links_total": 0},
  "read": {"text": "", "ok": false, "missing": false},
  "verdict": "FAIL"
}`)
	var bundle replayBundle
	if err := json.Unmarshal(legacy, &bundle); err != nil {
		t.Fatal(err)
	}
	if bundle.FussRevision != "v0.8.0" || bundle.Seed != 1 || bundle.Verdict != "FAIL" {
		t.Fatalf("%+v", bundle)
	}
	oldEvents := []byte(`[{"timestamp_ns":1,"action":"heal_all","details":"recovery"}]`)
	var decoded []NemesisEvent
	if err := json.Unmarshal(oldEvents, &decoded); err != nil {
		t.Fatal(err)
	}
	if decoded[0].Action != "heal_all" || decoded[0].Name != "" || decoded[0].Phase != "" || decoded[0].TargetNodeID != "" || decoded[0].StdoutTail != "" || decoded[0].Pair != "" || decoded[0].TargetIndex != nil {
		t.Fatalf("legacy event %+v", decoded[0])
	}

	script := filepath.Join(t.TempDir(), "wide.sh")
	body := "#!/bin/sh\ni=0\nwhile [ \"$i\" -lt 1500 ]; do printf '\\303\\251'; i=$((i+1)); done\nprintf 'END'\nprintf '\\303\\251tail\\n' >&2\n"
	if err := os.WriteFile(script, []byte(body), 0o755); err != nil {
		t.Fatal(err)
	}
	scenario := runCommandYAML(1, false, fmt.Sprintf(`
  duration: 80ms
  interval: 80ms
  actions:
    - type: run_command
      name: wide
      target: node_0
      cmd: ["/bin/sh", %s]
      timeout: 2s
`, yamlString(script)), "    - else: FAIL\n")
	result := runCommandTrial(t, scenario, 9)
	if result.verdict != "FAIL" {
		t.Fatalf("verdict %s %v", result.verdict, result.problems)
	}
	ev := findRunEvent(t, result.nemesis, "wide", "inject")
	if ev.TargetNodeID != "node_0" || !utf8.ValidString(ev.StdoutTail) || !utf8.ValidString(ev.StderrTail) || len(ev.StdoutTail) > runCommandOutputCap || len(ev.StderrTail) > runCommandOutputCap {
		t.Fatalf("tails stdout %d stderr %d valid %v %v id %s", len(ev.StdoutTail), len(ev.StderrTail), utf8.ValidString(ev.StdoutTail), utf8.ValidString(ev.StderrTail), ev.TargetNodeID)
	}
	if !strings.HasSuffix(ev.StdoutTail, "END") || !strings.Contains(ev.StderrTail, "tail") {
		t.Fatalf("stdout %q stderr %q", ev.StdoutTail[max(0, len(ev.StdoutTail)-20):], ev.StderrTail)
	}
	dir := filepath.Join(t.TempDir(), "triage")
	facts := collectReplayFacts(result, "/bin/sh")
	facts.Verdict = result.verdict
	facts.FailureSummary = "FAIL\n"
	if err := writeReplayBundle(dir, writeYAML(t, scenario), "/bin/sh", "run-command", 9, facts); err != nil {
		t.Fatal(err)
	}
	var doc triageDoc
	if err := json.Unmarshal(readTestFile(t, filepath.Join(dir, "triage.json")), &doc); err != nil {
		t.Fatal(err)
	}
	var window *NemesisEvent
	for i := range doc.FaultWindow {
		if doc.FaultWindow[i].Action == "run_command" && doc.FaultWindow[i].Name == "wide" {
			window = &doc.FaultWindow[i]
			break
		}
	}
	if window == nil || window.TargetNodeID != "node_0" || window.Phase != "inject" || !strings.HasSuffix(window.StdoutTail, "END") || len(window.StdoutTail) > runCommandOutputCap || !utf8.ValidString(window.StdoutTail) || !utf8.ValidString(window.StderrTail) {
		t.Fatalf("fault_window %+v", doc.FaultWindow)
	}
	sample, err := json.Marshal(window)
	if err != nil {
		t.Fatal(err)
	}
	t.Logf("SAMPLE %s", sample)
}

func runCommandYAML(nodes int, proxy bool, nemesis, rules string) string {
	proxyLine := ""
	if proxy {
		proxyLine = "  client_via_proxy: true\n"
	}
	return fmt.Sprintf(`
name: run-command
binary:
  default: sh
  extra: ["/bin/sh"]
topology:
  nodes: %d
%s  data_dir: "${dir}/node${i}"
  ports: {base: 0}
  start: ["/bin/sh", "-c", "printf '%%s\\n' up > \"${data_dir}/ready\"; exec sleep 30"]
  ready:
    file: "${data_dir}/ready"
    contains: up
    timeout: 2s
  stop_grace: 50ms
nemesis:
%s
check:
  rules:
%s`, nodes, proxyLine, nemesis, rules)
}

func runCommandTrial(t *testing.T, body string, seed int64) *adapterTrialResult {
	t.Helper()
	adapter, err := LoadYAMLTarget(writeYAML(t, body))
	if err != nil {
		t.Fatal(err)
	}
	bin, _, err := adapter.ResolveBinary("")
	if err != nil {
		t.Fatal(err)
	}
	result, err := runAdapterTrial(adapter, seed, bin, true)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if result != nil {
			os.RemoveAll(result.dir)
		}
	})
	return result
}

func writeRunScript(t *testing.T, logPath, extra string) string {
	t.Helper()
	path := filepath.Join(t.TempDir(), "mark.sh")
	body := fmt.Sprintf("#!/bin/sh\nprintf '%%s %%s %%s %%s\\n' \"$FUSS_PHASE\" \"$FUSS_TARGET_ID\" \"$FUSS_TARGET_CLIENT_ADDR\" \"$FUSS_OTHER_CLIENT_ADDRS\" >> %q\n%s", logPath, extra)
	if err := os.WriteFile(path, []byte(body), 0o755); err != nil {
		t.Fatal(err)
	}
	return path
}

func writePhaseScript(t *testing.T, root, name string, fault bool) string {
	t.Helper()
	path := filepath.Join(root, name+".sh")
	body := "#!/bin/sh\nprintf '%s\\n' \"$FUSS_PHASE\" >> \"$FUSS_TARGET_DATA_DIR/" + name + "-phases\"\n"
	if fault {
		body += "if [ \"$FUSS_PHASE\" = inject ]; then printf '%s\\n' fault > \"$FUSS_TARGET_DATA_DIR/fault\"; fi\n"
	}
	if err := os.WriteFile(path, []byte(body), 0o755); err != nil {
		t.Fatal(err)
	}
	return path
}

func yamlString(s string) string {
	return strconv.Quote(s)
}

func envMap(env []string) map[string]string {
	out := map[string]string{}
	for _, entry := range env {
		key, val, ok := strings.Cut(entry, "=")
		if ok {
			out[key] = val
		}
	}
	return out
}

func countKey(env []string, key string) int {
	n := 0
	for _, entry := range env {
		k, _, ok := strings.Cut(entry, "=")
		if ok && k == key {
			n++
		}
	}
	return n
}

func readLines(t *testing.T, path string) []string {
	t.Helper()
	b, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	text := strings.TrimRight(string(b), "\n")
	if text == "" {
		return nil
	}
	return strings.Split(text, "\n")
}

func filterPhase(lines []string, phase string) []string {
	var out []string
	for _, line := range lines {
		if strings.HasPrefix(line, phase+" ") {
			out = append(out, line)
		}
	}
	return out
}

func runCommandPhases(events []NemesisEvent, name string) []string {
	var out []string
	for _, ev := range events {
		if ev.Action == "run_command" && ev.Name == name {
			out = append(out, ev.Phase)
		}
	}
	return out
}

func findRunEvent(t *testing.T, events []NemesisEvent, name, phase string) NemesisEvent {
	t.Helper()
	for _, ev := range events {
		if ev.Action == "run_command" && ev.Name == name && ev.Phase == phase {
			return ev
		}
	}
	t.Fatalf("missing %s %s in %+v", name, phase, events)
	return NemesisEvent{}
}

func hasAction(events []NemesisEvent, action string) bool {
	for _, ev := range events {
		if ev.Action == action {
			return true
		}
	}
	return false
}

func mustEvents(t *testing.T, rt *topologyRuntime) []NemesisEvent {
	t.Helper()
	events, _ := rt.nemesisEvents()
	return events
}

func mustPID(t *testing.T, path string) int {
	t.Helper()
	pid, err := waitPIDFile(path)
	if err != nil {
		t.Fatal(err)
	}
	return pid
}

func waitPIDFile(path string) (int, error) {
	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		b, err := os.ReadFile(path)
		if err == nil {
			if pid, conv := strconv.Atoi(strings.TrimSpace(string(b))); conv == nil && pid > 0 {
				return pid, nil
			}
		}
		time.Sleep(5 * time.Millisecond)
	}
	return 0, fmt.Errorf("no pid in %s", path)
}

func TestRunCommandActionFiredVacuous(t *testing.T) {
	zero := 0
	seven := 7

	t.Run("failing inject", func(t *testing.T) {
		ev := NemesisEvent{
			Action:   "run_command",
			Phase:    "inject",
			ExitCode: &seven,
			Targets:  []string{"node_0"},
		}
		if nemesisActionExecuted(ev) || nemesisActionFired(ev) || faultActionFired([]NemesisEvent{ev}, "run_command") {
			t.Fatalf("exit 7 inject must be vacuous: %+v", ev)
		}
	})

	t.Run("timeout", func(t *testing.T) {
		ev := NemesisEvent{
			Action:   "run_command",
			Phase:    "inject",
			ExitCode: &zero,
			TimedOut: true,
			Targets:  []string{"node_0"},
		}
		if nemesisActionExecuted(ev) || nemesisActionFired(ev) || faultActionFired([]NemesisEvent{ev}, "run_command") {
			t.Fatalf("timed_out inject must be vacuous: %+v", ev)
		}
	})

	t.Run("failed inject with ok heal", func(t *testing.T) {
		inject := NemesisEvent{
			Action:   "run_command",
			Name:     "pair",
			Phase:    "inject",
			ExitCode: &seven,
			Pair:     "pair",
			Targets:  []string{"node_0"},
		}
		heal := NemesisEvent{
			Action:   "run_command",
			Name:     "pair",
			Phase:    "heal",
			ExitCode: &zero,
			Pair:     "pair",
			Targets:  []string{"node_0"},
		}
		events := []NemesisEvent{inject, heal}
		if nemesisActionExecuted(inject) || nemesisActionFired(inject) {
			t.Fatalf("failed inject must not fire: %+v", inject)
		}
		if nemesisActionExecuted(heal) || nemesisActionFired(heal) {
			t.Fatalf("heal must not count as fired: %+v", heal)
		}
		if faultActionFired(events, "run_command") {
			t.Fatalf("ok heal must not unlock fault_action_fired after failed inject: %+v", events)
		}
	})

	t.Run("successful inject", func(t *testing.T) {
		ev := NemesisEvent{
			Action:   "run_command",
			Phase:    "inject",
			ExitCode: &zero,
			Targets:  []string{"node_0"},
		}
		if !nemesisActionExecuted(ev) || !nemesisActionFired(ev) || !faultActionFired([]NemesisEvent{ev}, "run_command") {
			t.Fatalf("exit 0 inject must fire: %+v", ev)
		}
		legacy := NemesisEvent{
			Action:   "run_command",
			ExitCode: &zero,
			Targets:  []string{"node_0"},
		}
		if !nemesisActionExecuted(legacy) || !nemesisActionFired(legacy) {
			t.Fatalf("empty phase exit 0 must fire: %+v", legacy)
		}
	})
}

func TestRunCommandExpectExit(t *testing.T) {
	t.Run("listed exit lands", func(t *testing.T) {
		body := runCommandYAML(1, false, `
  duration: 40ms
  interval: 40ms
  actions:
    - type: run_command
      name: maybe
      target: node_0
      cmd: ["/bin/sh", "-c", "exit 7"]
      expect_exit: [0, 7]
      on_error: record
      timeout: 2s
`, "    - else: PASS\n")
		result := runCommandTrial(t, body, 4)
		if result.verdict != "PASS" {
			t.Fatalf("verdict %s reason %s %v", result.verdict, result.reason, result.problems)
		}
		ev := findRunEvent(t, result.nemesis, "maybe", "inject")
		if ev.ExitCode == nil || *ev.ExitCode != 7 || !ev.Landed || !nemesisActionFired(ev) {
			t.Fatalf("exit 7 in expect_exit must land: %+v", ev)
		}
		if !faultActionFired(result.nemesis, "run_command") || !faultActionFired(result.nemesis, "maybe") {
			t.Fatalf("named and type fired checks: %+v", result.nemesis)
		}
		tally := result.commands["maybe"]
		if tally.Attempted < 1 || tally.Landed < 1 || tally.TimedOut != 0 {
			t.Fatalf("tally %+v", result.commands)
		}
	})
	t.Run("unlisted exit is attempted only", func(t *testing.T) {
		body := runCommandYAML(1, false, `
  duration: 40ms
  interval: 40ms
  actions:
    - type: run_command
      name: boom
      target: node_0
      cmd: ["/bin/sh", "-c", "exit 7"]
      on_error: record
      timeout: 2s
`, "    - else: PASS\n")
		result := runCommandTrial(t, body, 5)
		if result.verdict != "PASS" {
			t.Fatalf("verdict %s reason %s %v", result.verdict, result.reason, result.problems)
		}
		ev := findRunEvent(t, result.nemesis, "boom", "inject")
		if ev.ExitCode == nil || *ev.ExitCode != 7 || ev.Landed || nemesisActionFired(ev) {
			t.Fatalf("exit 7 must not land: %+v", ev)
		}
		if faultActionFired(result.nemesis, "run_command") || faultActionFired(result.nemesis, "boom") {
			t.Fatalf("unlisted exit must not fire: %+v", result.nemesis)
		}
		tally := result.commands["boom"]
		if tally.Attempted < 1 || tally.Landed != 0 {
			t.Fatalf("tally %+v", result.commands)
		}
	})
	t.Run("fail_trial accepts listed exit", func(t *testing.T) {
		body := runCommandYAML(1, false, `
  duration: 40ms
  interval: 40ms
  actions:
    - type: run_command
      name: listed
      target: node_0
      cmd: ["/bin/sh", "-c", "exit 7"]
      expect_exit: [7]
      on_error: fail_trial
      timeout: 2s
`, "    - else: PASS\n")
		result := runCommandTrial(t, body, 6)
		if result.verdict != "PASS" {
			t.Fatalf("verdict %s reason %s %v", result.verdict, result.reason, result.problems)
		}
		ev := findRunEvent(t, result.nemesis, "listed", "inject")
		if !ev.Landed {
			t.Fatalf("fail_trial listed exit must land: %+v", ev)
		}
	})
}

func TestRunCommandNamedFaultActionLoads(t *testing.T) {
	path := writeYAML(t, `
name: named-run
topology:
  nodes: 1
  start: ["true"]
nemesis:
  duration: 1s
  interval: 1s
  actions:
    - type: run_command
      name: boom
      cmd: ["/bin/true"]
properties:
  sometimes:
    - fault_action_fired:
        action: boom
`)
	a, err := LoadYAMLTarget(path)
	if err != nil {
		t.Fatal(err)
	}
	if len(a.cfg.Properties.Sometimes) != 1 || a.cfg.Properties.Sometimes[0].FaultActionFired.Action != "boom" {
		t.Fatalf("sometimes %+v", a.cfg.Properties.Sometimes)
	}
	if a.cfg.Properties.Sometimes[0].Name != "fault_action_fired_boom" {
		t.Fatalf("name %q", a.cfg.Properties.Sometimes[0].Name)
	}
}

func TestRunCommandJSONKeepsAcksUnderEvidence(t *testing.T) {
	body := runCommandYAML(1, false, `
  duration: 40ms
  interval: 40ms
  actions:
    - type: run_command
      name: mark
      target: node_0
      cmd: ["/bin/sh", "-c", "exit 0"]
      timeout: 2s
`, "    - else: PASS\n")
	scenario := writeYAML(t, body)
	code, stdout, stderr := callCLI(t, "-target-config", scenario, "-seed", "1", "-n", "1", "-json")
	if code != 0 {
		t.Fatalf("exit %d stderr %s stdout %s", code, stderr, stdout)
	}
	var trial map[string]any
	for _, line := range strings.Split(strings.TrimSpace(stdout), "\n") {
		var obj map[string]any
		if err := json.Unmarshal([]byte(line), &obj); err != nil {
			t.Fatal(err)
		}
		if obj["type"] == "trial" {
			trial = obj
		}
	}
	if trial == nil {
		t.Fatalf("no trial line in %s", stdout)
	}
	if _, ok := trial["acks"]; ok {
		t.Fatalf("acks must stay under evidence: %#v", trial)
	}
	ev, _ := trial["evidence"].(map[string]any)
	if ev == nil {
		t.Fatalf("missing evidence: %#v", trial)
	}
	if _, ok := ev["acks"]; !ok {
		t.Fatalf("evidence missing acks: %#v", ev)
	}
	cmds, _ := trial["commands"].(map[string]any)
	mark, _ := cmds["mark"].(map[string]any)
	if mark == nil || mark["landed"].(float64) < 1 || mark["attempted"].(float64) < 1 {
		t.Fatalf("commands %+v", trial["commands"])
	}
}

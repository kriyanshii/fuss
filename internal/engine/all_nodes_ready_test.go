package engine

import (
	"context"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/kriyanshii/fuss/history"
)

func spawnSleepNode(t *testing.T, y *YAMLAdapter, rt *topologyRuntime, idx int, dataDir string) *topologyNode {
	t.Helper()
	cmd := exec.Command("/bin/sleep", "60")
	cmd.SysProcAttr = &syscall.SysProcAttr{Setpgid: true}
	if err := cmd.Start(); err != nil {
		t.Fatal(err)
	}
	done := make(chan struct{})
	n := &topologyNode{
		Index:    idx,
		PID:      cmd.Process.Pid,
		DataDir:  dataDir,
		cmd:      cmd,
		waitDone: done,
		args:     []string{"/bin/sleep", "60"},
	}
	go y.watchCmd(rt, n, cmd, done, n.PID)
	return n
}

func makeQuietOKHistory() *history.Log {
	log := history.NewLog(time.Now())
	log.Append(history.OpRecord{
		Process:  1,
		Op:       history.OpPut,
		Key:      "k",
		Value:    "v1",
		Status:   history.StatusOK,
		CallNS:   10,
		ReturnNS: 20,
	})
	return log
}

func TestAllNodesReadyConfigValidation(t *testing.T) {
	valid := []struct {
		name string
		body string
	}{
		{"check true", "name: ok\ntopology:\n  nodes: 3\n  start: [/bin/sleep, '1']\ncheck:\n  all_nodes_ready: true\n"},
		{"check false", "name: ok\ntopology:\n  nodes: 3\n  start: [/bin/sleep, '1']\ncheck:\n  all_nodes_ready: false\n"},
		{"property eventually true", "name: ok\ntopology:\n  nodes: 3\n  start: [/bin/sleep, '1']\nproperties:\n  eventually:\n    - all_nodes_ready: true\n"},
		{"property eventually empty map", "name: ok\ntopology:\n  nodes: 3\n  start: [/bin/sleep, '1']\nproperties:\n  eventually:\n    - all_nodes_ready: {}\n"},
	}
	for _, tc := range valid {
		t.Run(tc.name, func(t *testing.T) {
			if _, err := LoadYAMLTarget(writeYAML(t, tc.body)); err != nil {
				t.Fatalf("unexpected error: %v", err)
			}
		})
	}

	invalid := []struct {
		name    string
		body    string
		wantErr string
	}{
		{
			"check requires topology.nodes",
			"name: bad\ncheck:\n  all_nodes_ready: true\n",
			"all_nodes_ready requires topology.nodes",
		},
		{
			"property requires topology.nodes",
			"name: bad\nproperties:\n  eventually:\n    - all_nodes_ready: true\n",
			"all_nodes_ready requires topology.nodes",
		},
		{
			"property under always rejected",
			"name: bad\ntopology:\n  nodes: 3\n  start: [/bin/sleep, '1']\nproperties:\n  always:\n    - all_nodes_ready: true\n",
			"belongs under properties.eventually",
		},
		{
			"property under sometimes rejected",
			"name: bad\ntopology:\n  nodes: 3\n  start: [/bin/sleep, '1']\nproperties:\n  sometimes:\n    - info_ops_observed: {}\n      all_nodes_ready: true\n",
			"cannot include a check",
		},
		{
			"property eventually false rejected",
			"name: bad\ntopology:\n  nodes: 3\n  start: [/bin/sleep, '1']\nproperties:\n  eventually:\n    - all_nodes_ready: false\n",
			"needs only eventually_available or all_nodes_ready",
		},
		{
			"unknown nested key rejected",
			"name: bad\ntopology:\n  nodes: 3\n  start: [/bin/sleep, '1']\ncheck:\n  all_nodes_ready:\n    bogus: 1\n",
			"bogus",
		},
	}
	for _, tc := range invalid {
		t.Run(tc.name, func(t *testing.T) {
			_, err := LoadYAMLTarget(writeYAML(t, tc.body))
			if err == nil || !strings.Contains(err.Error(), tc.wantErr) {
				t.Fatalf("err = %v; want substring %q", err, tc.wantErr)
			}
		})
	}
}

func TestAllNodesReadyDefaultUnchangedTwoOfThree(t *testing.T) {
	for _, tc := range []struct {
		name  string
		extra string
	}{
		{"omitted", ""},
		{"explicit false", "  all_nodes_ready: false\n"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			probe := filepath.Join(t.TempDir(), "ready.sh")
			script := "#!/bin/sh\nif [ \"$FUSS_NODE_ID\" = \"node_2\" ]; then echo 'node_2 stranded' >&2; exit 1; fi\necho READY\n"
			if err := os.WriteFile(probe, []byte(script), 0o755); err != nil {
				t.Fatal(err)
			}
			cfg := `
name: quorum-default
topology:
  nodes: 3
  start: ["/bin/sleep", "60"]
  ready:
    command: ["/bin/sh", "` + probe + `"]
    contains: READY
    timeout: 1s
  stop_grace: 20ms
nemesis:
  duration: 1s
  interval: 1s
  quiet_period: 1s
  actions:
    - type: heal_all
workload:
  driver: http_kv
  targets: "http://127.0.0.1:1"
  put: {url: "${target}/k/${key}", body: "${value}"}
  get: {url: "${target}/k/${key}"}
check:
  eventually_available:
    n: 1
` + tc.extra
			y, err := LoadYAMLTarget(writeYAML(t, cfg))
			if err != nil {
				t.Fatal(err)
			}
			trial := NewBaseTrial(1, t.TempDir(), "/bin/sh", "quorum-default")
			rt := &topologyRuntime{
				Nodes:    make([]*topologyNode, 3),
				AllReady: true,
				Nemesis:  &nemesisRun{Done: true},
			}
			for i := 0; i < 3; i++ {
				rt.Nodes[i] = spawnSleepNode(t, y, rt, i, t.TempDir())
			}
			t.Cleanup(func() { _ = y.stopTopology(rt) })
			y.nemesisReady(trial, rt)
			trial.Data()["topology"] = rt
			trial.Data()["history"] = makeQuietOKHistory()
			trial.Data()["quiet_start_ns"] = int64(0)
			trial.Data()["quiet_end_ns"] = int64(100)

			cr := y.CheckNamed(trial, true, "end")
			if cr.Verdict != "PASS" {
				t.Fatalf("default behavior changed with 2/3 nodes ready: %+v", cr)
			}
		})
	}

	t.Run("default nemesis post-quiet failure still returns UNKNOWN nodes_not_ready", func(t *testing.T) {
		probe := filepath.Join(t.TempDir(), "ready.sh")
		script := "#!/bin/sh\nif [ \"$1\" = \"2\" ]; then echo 'node_2 stranded' >&2; exit 1; fi\necho READY\n"
		if err := os.WriteFile(probe, []byte(script), 0o755); err != nil {
			t.Fatal(err)
		}
		cfg := `
name: quorum-nemesis-unknown
topology:
  nodes: 3
  start: ["/bin/sleep", "60"]
  ready:
    command: ["/bin/sh", "` + probe + `", "${i}"]
    contains: READY
    timeout: 120ms
  stop_grace: 20ms
nemesis:
  duration: 1s
  interval: 1s
  quiet_period: 1s
  actions:
    - type: heal_all
workload:
  driver: http_kv
  targets: "http://127.0.0.1:1"
  put: {url: "${target}/k/${key}", body: "${value}"}
  get: {url: "${target}/k/${key}"}
check:
  eventually_available:
    n: 1
`
		y, err := LoadYAMLTarget(writeYAML(t, cfg))
		if err != nil {
			t.Fatal(err)
		}
		trial := NewBaseTrial(1, t.TempDir(), "/bin/sh", "quorum-nemesis-unknown")
		rt := &topologyRuntime{
			Nodes:    make([]*topologyNode, 3),
			AllReady: true,
			Nemesis:  &nemesisRun{Done: true},
		}
		for i := 0; i < 3; i++ {
			rt.Nodes[i] = spawnSleepNode(t, y, rt, i, t.TempDir())
		}
		t.Cleanup(func() { _ = y.stopTopology(rt) })
		y.nemesisReady(trial, rt)
		trial.Data()["topology"] = rt
		trial.Data()["history"] = makeQuietOKHistory()
		trial.Data()["quiet_start_ns"] = int64(0)
		trial.Data()["quiet_end_ns"] = int64(100)

		cr := y.CheckNamed(trial, true, "end")
		if cr.Verdict != "UNKNOWN" || cr.Reason != "nodes_not_ready" {
			t.Fatalf("default nemesis post-quiet verdict = %q/%q; want UNKNOWN/nodes_not_ready", cr.Verdict, cr.Reason)
		}
	})
}

func TestAllNodesReadyFailsWhenOneOfThreeStranded(t *testing.T) {
	probe := filepath.Join(t.TempDir(), "ready.sh")
	// Probe relies strictly on FUSS_NODE_ID to verify the engine exports it per node.
	script := `#!/bin/sh
if [ -z "${FUSS_NODE_ID:-}" ]; then
  echo "missing FUSS_NODE_ID" >&2
  exit 2
fi
if [ "$FUSS_NODE_ID" = "node_2" ]; then
  echo "not a voter" >&2
  exit 1
fi
echo "READY $FUSS_NODE_ID"
`
	if err := os.WriteFile(probe, []byte(script), 0o755); err != nil {
		t.Fatal(err)
	}

	variants := []struct {
		name  string
		check string
	}{
		{
			"check.all_nodes_ready",
			"check:\n  eventually_available: {n: 1}\n  all_nodes_ready: true\n",
		},
		{
			"properties.eventually.all_nodes_ready",
			"properties:\n  eventually:\n    - eventually_available: {n: 1}\n    - all_nodes_ready: true\n",
		},
	}
	for _, tc := range variants {
		t.Run(tc.name, func(t *testing.T) {
			cfg := `
name: stranded-check
topology:
  nodes: 3
  start: ["/bin/sleep", "60"]
  ready:
    command: ["/bin/sh", "` + probe + `"]
    contains: READY
    timeout: 150ms
  stop_grace: 20ms
nemesis:
  duration: 1s
  interval: 1s
  quiet_period: 1s
  actions:
    - type: heal_all
workload:
  driver: http_kv
  targets: "http://127.0.0.1:1"
  put: {url: "${target}/k/${key}", body: "${value}"}
  get: {url: "${target}/k/${key}"}
` + tc.check
			y, err := LoadYAMLTarget(writeYAML(t, cfg))
			if err != nil {
				t.Fatal(err)
			}
			trial := NewBaseTrial(1, t.TempDir(), "/bin/sh", "stranded-check")
			rt := &topologyRuntime{
				Nodes:    make([]*topologyNode, 3),
				AllReady: true,
				Nemesis:  &nemesisRun{Done: true},
			}
			for i := 0; i < 3; i++ {
				rt.Nodes[i] = spawnSleepNode(t, y, rt, i, t.TempDir())
			}
			t.Cleanup(func() { _ = y.stopTopology(rt) })
			y.nemesisReady(trial, rt)
			trial.Data()["topology"] = rt
			trial.Data()["history"] = makeQuietOKHistory()
			trial.Data()["quiet_start_ns"] = int64(0)
			trial.Data()["quiet_end_ns"] = int64(100)

			cr := y.CheckNamed(trial, true, "end")
			if cr.Verdict != "FAIL" || cr.Reason != "all_nodes_ready" {
				t.Fatalf("verdict=%q reason=%q problems=%v; want FAIL/all_nodes_ready", cr.Verdict, cr.Reason, cr.Problems)
			}
			note := propertyNote(cr)
			if !strings.Contains(note, "node_2") || !strings.Contains(note, "exit status 1") || !strings.Contains(note, "not a voter") {
				t.Fatalf("failure detail = %q; want node_2, exit status 1, and probe output", note)
			}
			if strings.Contains(note, "node_0") || strings.Contains(note, "node_1") {
				t.Fatalf("healthy nodes falsely listed as stranded: %q", note)
			}

			// Verify JUnit surfaces all_nodes_ready as a <failure> naming node_2.
			res := &adapterTrialResult{
				verdict:      cr.Verdict,
				reason:       cr.Reason,
				problems:     cr.Problems,
				summary:      cr.Summary,
				acks:         cr.Evidence,
				took:         time.Millisecond,
				startedReady: true,
				nemesisRan:   true,
				nemesis:      []NemesisEvent{{Action: "kill_node", Targets: []string{"node_0"}}},
			}
			if ClassifyTrial(factsFromResult(res)) != ClassCorrectnessFail {
				t.Fatalf("post-fault all_nodes_ready class = %v", ClassifyTrial(factsFromResult(res)))
			}
			if props, ok := trial.Data()["properties"].([]PropertyOutcome); ok {
				res.properties = props
			}
			xmlData, err := buildJUnit(junitReport{
				Target: "stranded-check",
				Mode:   "live",
				Trials: 1,
				Cases:  []junitTrial{junitTrialFrom(1, res, "")},
			})
			if err != nil {
				t.Fatal(err)
			}
			doc := parseJUnit(t, xmlData)
			c := doc.Suite.Cases[0]
			if c.Failure == nil || c.Error != nil || !strings.Contains(c.Failure.Message, "node_2") || !strings.Contains(c.Failure.Body, "not a voter") {
				t.Fatalf("junit failure = %+v", c.Failure)
			}
		})
	}

	t.Run("safety failure still outranks all_nodes_ready", func(t *testing.T) {
		cfg := `
name: precedence
topology:
  nodes: 3
  start: ["/bin/sleep", "60"]
  ready:
    command: ["/bin/sh", "` + probe + `"]
    contains: READY
    timeout: 120ms
  stop_grace: 20ms
nemesis:
  duration: 1s
  interval: 1s
  quiet_period: 1s
  actions:
    - type: heal_all
workload:
  driver: http_kv
  targets: "http://127.0.0.1:1"
  put: {url: "${target}/k/${key}", body: "${value}"}
  get: {url: "${target}/k/${key}"}
properties:
  always:
    - porcupine: {timeout: 1s}
  eventually:
    - all_nodes_ready: true
`
		y, err := LoadYAMLTarget(writeYAML(t, cfg))
		if err != nil {
			t.Fatal(err)
		}
		trial := NewBaseTrial(1, t.TempDir(), "/bin/sh", "precedence")
		rt := &topologyRuntime{
			Nodes:    make([]*topologyNode, 3),
			AllReady: true,
			Nemesis:  &nemesisRun{Done: true},
		}
		for i := 0; i < 3; i++ {
			rt.Nodes[i] = spawnSleepNode(t, y, rt, i, t.TempDir())
		}
		t.Cleanup(func() { _ = y.stopTopology(rt) })
		y.nemesisReady(trial, rt)
		log := history.NewLog(time.Now())
		log.Append(history.OpRecord{Process: 1, Op: history.OpPut, Key: "k", Value: "v1", Status: history.StatusOK, CallNS: 1, ReturnNS: 2})
		log.Append(history.OpRecord{Process: 2, Op: history.OpGet, Key: "k", Value: "", Status: history.StatusOK, CallNS: 4, ReturnNS: 5})
		trial.Data()["topology"] = rt
		trial.Data()["history"] = log
		trial.Data()["read_back_done"] = true

		cr := y.CheckNamed(trial, true, "end")
		if cr.Verdict != "NONLINEARIZABLE" || !strings.Contains(cr.Summary, "NONLINEARIZABLE") {
			t.Fatalf("safety verdict masked by all_nodes_ready: %+v", cr)
		}
	})
}

func TestAllNodesReadyPassesWhenThirdNodeConvergesBeforeDeadline(t *testing.T) {
	markerDir := t.TempDir()
	for _, id := range []string{"node_0", "node_1"} {
		if err := os.WriteFile(filepath.Join(markerDir, id), []byte("ok"), 0o644); err != nil {
			t.Fatal(err)
		}
	}
	probe := filepath.Join(t.TempDir(), "ready.sh")
	script := `#!/bin/sh
if [ -f "` + markerDir + `/${FUSS_NODE_ID}" ]; then
  echo "READY ${FUSS_NODE_ID}"
  exit 0
fi
echo "waiting for ${FUSS_NODE_ID}" >&2
exit 1
`
	if err := os.WriteFile(probe, []byte(script), 0o755); err != nil {
		t.Fatal(err)
	}
	cfg := `
name: converges
topology:
  nodes: 3
  start: ["/bin/sleep", "60"]
  ready:
    command: ["/bin/sh", "` + probe + `"]
    contains: READY
    timeout: 2s
  stop_grace: 20ms
properties:
  eventually:
    - all_nodes_ready: true
`
	y, err := LoadYAMLTarget(writeYAML(t, cfg))
	if err != nil {
		t.Fatal(err)
	}
	trial := NewBaseTrial(1, t.TempDir(), "/bin/sh", "converges")
	rt := &topologyRuntime{Nodes: make([]*topologyNode, 3), AllReady: true}
	for i := 0; i < 3; i++ {
		rt.Nodes[i] = spawnSleepNode(t, y, rt, i, t.TempDir())
	}
	t.Cleanup(func() { _ = y.stopTopology(rt) })
	trial.Data()["topology"] = rt

	go func() {
		time.Sleep(80 * time.Millisecond)
		_ = os.WriteFile(filepath.Join(markerDir, "node_2"), []byte("ok"), 0o644)
	}()

	cr := y.CheckNamed(trial, true, "end")
	if cr.Verdict != "PASS" {
		t.Fatalf("expected PASS after node_2 converged before deadline, got %+v", cr)
	}
	props, _ := trial.Data()["properties"].([]PropertyOutcome)
	if len(props) != 1 || props[0].Name != "all_nodes_ready" || !props[0].Hit {
		t.Fatalf("properties = %+v; want all_nodes_ready hit=true", props)
	}
}

func TestAllNodesReadyBoundariesAndCancellation(t *testing.T) {
	t.Run("zero topology nodes fails without vacuous pass", func(t *testing.T) {
		y := &YAMLAdapter{cfg: yamlTarget{Check: yamlCheck{AllNodesReady: &yamlFlag{on: true}}}}
		trial := NewBaseTrial(1, t.TempDir(), "/bin/sh", "empty")
		trial.Data()["topology"] = &topologyRuntime{AllReady: true}
		cr := y.evalAllNodesReady(trial)
		if cr.Verdict != "FAIL" || cr.Reason != "all_nodes_ready" {
			t.Fatalf("0-node evalAllNodesReady = %+v; want FAIL", cr)
		}
	})

	t.Run("pre-cancelled context returns promptly", func(t *testing.T) {
		y := &YAMLAdapter{cfg: yamlTarget{
			Topology: yamlTopology{
				Nodes: 1,
				Ready: yamlTopoReady{Command: []string{"/bin/sleep", "60"}, Timeout: "30s"},
			},
			Check: yamlCheck{AllNodesReady: &yamlFlag{on: true}},
		}}
		ctx, cancel := context.WithCancel(context.Background())
		cancel()
		trial := NewBaseTrial(1, t.TempDir(), "/bin/sh", "cancel")
		trial.ctx = ctx
		rt := &topologyRuntime{Nodes: []*topologyNode{{Index: 0}}, AllReady: true}
		trial.Data()["topology"] = rt
		start := time.Now()
		cr := y.evalAllNodesReady(trial)
		if time.Since(start) > time.Second {
			t.Fatalf("pre-cancelled evalAllNodesReady blocked for %v", time.Since(start))
		}
		if cr.Verdict != "FAIL" || !strings.Contains(propertyNote(cr), "context canceled") {
			t.Fatalf("pre-cancelled cr = %+v", cr)
		}
	})
}

func TestAllNodesReadyDoesNotUpgradeInconclusiveTrials(t *testing.T) {
	cfg := `
name: inconclusive-ready
topology:
  nodes: 1
  start: ["/bin/sleep", "60"]
  ready:
    command: ["/bin/sleep", "3"]
    contains: READY
    timeout: 3s
  stop_grace: 20ms
nemesis:
  duration: 1s
  interval: 1s
  quiet_period: 1s
  actions:
    - type: heal_all
properties:
  eventually:
    - all_nodes_ready: true
`
	y, err := LoadYAMLTarget(writeYAML(t, cfg))
	if err != nil {
		t.Fatal(err)
	}
	cases := []struct {
		name, reason string
		ready        bool
		nemesis      *nemesisRun
	}{
		{name: "pre-fault startup", reason: "nodes_not_ready"},
		{name: "aborted schedule", reason: "injected fail_trial", ready: true, nemesis: &nemesisRun{AbortReason: "injected fail_trial"}},
		{name: "nemesis not finished", reason: "nemesis_not_finished", ready: true, nemesis: &nemesisRun{}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			trial := NewBaseTrial(1, t.TempDir(), "/bin/sh", "inconclusive-ready")
			rt := &topologyRuntime{
				Nodes:    make([]*topologyNode, 1),
				AllReady: tc.ready,
				Nemesis:  tc.nemesis,
			}
			rt.Nodes[0] = spawnSleepNode(t, y, rt, 0, t.TempDir())
			t.Cleanup(func() { _ = y.stopTopology(rt) })
			trial.Data()["topology"] = rt
			start := time.Now()
			cr := y.CheckNamed(trial, true, "end")
			if time.Since(start) > time.Second {
				t.Fatalf("ready probe ran, took %s, verdict %+v", time.Since(start), cr)
			}
			if cr.Verdict != "UNKNOWN" || cr.Reason != tc.reason {
				t.Fatalf("verdict=%q reason=%q; want UNKNOWN/%s (%v)", cr.Verdict, cr.Reason, tc.reason, cr.Problems)
			}
		})
	}
}

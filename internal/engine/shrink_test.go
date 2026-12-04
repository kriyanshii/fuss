package engine

import (
	"encoding/json"
	"errors"
	"fmt"
	"math/rand"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/kriyanshii/fuss/history"
)

func TestShrinkableFaultsDropRecovery(t *testing.T) {
	got := shrinkableFaults([]NemesisEvent{
		{Action: "heal_all"},
		{Action: "isolate_node", Targets: []string{"node_0"}},
		{Action: "heal_all", Details: "recovery"},
		{Action: "heal_all", Details: "recovery restarted node_1"},
	})
	if len(got) != 2 || got[0].Action != "heal_all" || got[1].Action != "isolate_node" {
		t.Fatalf("faults = %+v", got)
	}
}

func TestShrinkBundleKeepsTheOneFailingEvent(t *testing.T) {
	root := t.TempDir()
	scenario := filepath.Join(root, "scenario.yaml")
	if err := os.WriteFile(scenario, []byte("name: repkv-bug\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	bin, err := os.Executable()
	if err != nil {
		t.Fatal(err)
	}
	faults := []NemesisEvent{
		{TimestampNS: int64(100 * time.Millisecond), Action: "heal_all"},
		{TimestampNS: int64(200 * time.Millisecond), Action: "pause_node", Targets: []string{"node_0"}},
		{TimestampNS: int64(300 * time.Millisecond), Action: "kill_node", Targets: []string{"node_1"}},
		{TimestampNS: int64(400 * time.Millisecond), Action: "isolate_node", Targets: []string{"node_2"}, Mode: "reset", Direction: "both"},
		{TimestampNS: int64(500 * time.Millisecond), Action: "cut_link", Targets: []string{"node_0", "node_1"}, Direction: "outbound"},
		{TimestampNS: int64(600 * time.Millisecond), Action: "heal_all"},
	}
	out := filepath.Join(root, "shrunk")
	rep, err := executeShrink(shrinkInput{
		out:          out,
		scenarioPath: scenario,
		binaryPath:   bin,
		targetName:   "repkv-bug",
		seed:         4,
		verdict:      "NONLINEARIZABLE",
		faults:       faults,
	}, 3, func(events []NemesisEvent) (string, shrinkObservation, error) {
		trial := t.TempDir()
		if err := os.WriteFile(filepath.Join(trial, "target.log"), []byte("target\n"), 0o644); err != nil {
			return "", shrinkObservation{}, err
		}
		verdict := "PASS"
		for _, ev := range events {
			if ev.Action == "isolate_node" && len(ev.Targets) == 1 && ev.Targets[0] == "node_2" {
				verdict = "NONLINEARIZABLE"
				break
			}
		}
		nem := append([]NemesisEvent(nil), events...)
		nem = append(nem, NemesisEvent{Action: "heal_all", Details: "recovery"})
		return verdict, shrinkObservation{
			dir: trial,
			facts: replayFacts{
				Verdict:        verdict,
				HasNemesis:     true,
				Nemesis:        nem,
				HasHistory:     true,
				History:        []history.OpRecord{{Op: history.OpGet, Key: "k", Status: history.StatusOK}},
				PorcupineHTML:  []byte("<html>trace</html>\n"),
				FailureSummary: "NONLINEARIZABLE key=k\n",
			},
		}, nil
	})
	if err != nil {
		t.Fatal(err)
	}
	if rep.before != 6 || rep.after != 1 || rep.trials < 2 {
		t.Fatalf("report %+v", rep)
	}
	if len(rep.kept) != 1 || rep.kept[0].Action != "isolate_node" || rep.kept[0].Targets[0] != "node_2" {
		t.Fatalf("kept %+v", rep.kept)
	}
	for _, name := range []string{"scenario.yaml", "bundle.json", "nemesis_events.json", "history.jsonl", "porcupine.html", "summary.txt", "target.log", "triage.json"} {
		if _, err := os.Stat(filepath.Join(out, name)); err != nil {
			t.Fatalf("%s: %v", name, err)
		}
	}
	body, err := os.ReadFile(filepath.Join(out, "nemesis_events.json"))
	if err != nil {
		t.Fatal(err)
	}
	var saved []NemesisEvent
	if err := json.Unmarshal(body, &saved); err != nil {
		t.Fatal(err)
	}
	if len(saved) != 2 || saved[0].Action != "isolate_node" || saved[1].Action != "heal_all" || !strings.Contains(saved[1].Details, "recovery") {
		t.Fatalf("saved schedule %+v", saved)
	}
	var meta replayBundle
	if err := json.Unmarshal(readTestFile(t, filepath.Join(out, "bundle.json")), &meta); err != nil {
		t.Fatal(err)
	}
	if meta.Verdict != "NONLINEARIZABLE" || meta.Seed != 4 {
		t.Fatalf("bundle %+v", meta)
	}
}

func TestShrinkBundleFlagExclusive(t *testing.T) {
	bin := buildFuss(t)
	cmd := exec.Command(bin, "-shrink-bundle", "a", "-save-failed-bundle", "b")
	out, err := cmd.CombinedOutput()
	var ee *exec.ExitError
	if !errors.As(err, &ee) || ee.ExitCode() != exitSetup {
		t.Fatalf("exit %v\n%s", err, out)
	}
	if !strings.Contains(string(out), "-shrink-bundle") {
		t.Fatalf("output:\n%s", out)
	}
}

func TestFixedNemesisScheduleReplaysTargets(t *testing.T) {
	buildTopologyHold(t)
	const body = `
name: shrink-replay
binary:
  default: hold
  extra: ["./testdata/yaml/topology/hold"]
topology:
  nodes: 3
  data_dir: "${dir}/node${i}"
  ports: { base: 0 }
  start: ["${binary}", "${data_dir}"]
  ready:
    file: "${data_dir}/ready"
    contains: READY
    timeout: 2s
  stop_grace: 200ms
nemesis:
  warmup: 10ms
  duration: 80ms
  interval: 40ms
  quiet_period: 10ms
  actions:
    - { type: isolate_node, target: "0", mode: reset, direction: both, weight: 1 }
    - { type: heal_all, weight: 1 }
check:
  file_count:
    glob: "${dir}/node*/ready"
    as: ready_files
  rules:
    - if: { ready_files_eq: 3 }
      verdict: PASS
    - else: FAIL
`
	a, trial, rt, _ := startNemesisYAML(t, 3, body)
	trial.Data()["nemesis_fixed"] = []NemesisEvent{
		{TimestampNS: int64(20 * time.Millisecond), Action: "isolate_node", Targets: []string{"node_1"}, Mode: "reset", Direction: "both"},
		{TimestampNS: int64(50 * time.Millisecond), Action: "heal_all"},
		{TimestampNS: int64(90 * time.Millisecond), Action: "heal_all", Details: "recovery"},
	}
	if _, _, err := a.WaitBeforeKill(trial, 3); err != nil {
		t.Fatal(err)
	}
	evs, ran := rt.nemesisEvents()
	if !ran || len(evs) != 3 {
		t.Fatalf("events %+v ran %v", evs, ran)
	}
	if evs[0].Action != "isolate_node" || len(evs[0].Targets) != 1 || evs[0].Targets[0] != "node_1" {
		t.Fatalf("first event %+v", evs[0])
	}
	if evs[1].Action != "heal_all" || strings.Contains(evs[1].Details, "recovery") {
		t.Fatalf("middle event %+v", evs[1])
	}
	if evs[2].Action != "heal_all" || !strings.Contains(evs[2].Details, "recovery") {
		t.Fatalf("recovery %+v", evs[2])
	}
	if !rt.Nemesis.Done || !rt.Nemesis.ReadyOK {
		t.Fatalf("nemesis %+v", rt.Nemesis)
	}
}

func readTestFile(t *testing.T, path string) []byte {
	t.Helper()
	b, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	return b
}

func TestShrinkBundlePathSafety(t *testing.T) {
	got, err := resolveShrinkOut("./runs/seed-1/", "")
	if err != nil || got != filepath.Join("runs", "seed-1-shrunk") {
		t.Fatalf("trailing slash out = %q, err = %v", got, err)
	}
	root := t.TempDir()
	dir := filepath.Join(root, "seed-1")
	if err := os.MkdirAll(dir, 0o755); err != nil {
		t.Fatal(err)
	}
	got, err = resolveShrinkOut(dir+string(os.PathSeparator), "")
	if err != nil || got != dir+"-shrunk" {
		t.Fatalf("abs trailing slash out = %q, err = %v", got, err)
	}
	if _, err := resolveShrinkOut(dir, dir+string(os.PathSeparator)); err == nil {
		t.Fatal("expected error when -shrink-out matches -shrink-bundle")
	}

	bin := buildFuss(t)
	cmd := exec.Command(bin, "-shrink-bundle", dir, "-shrink-out", dir)
	out, err := cmd.CombinedOutput()
	var ee *exec.ExitError
	if !errors.As(err, &ee) || ee.ExitCode() != exitSetup {
		t.Fatalf("exit %v (want %d)\n%s", err, exitSetup, out)
	}
	if !strings.Contains(string(out), "-shrink-out") {
		t.Fatalf("unexpected output:\n%s", out)
	}
}

func TestShrinkBundleZeroFaults(t *testing.T) {
	root := t.TempDir()
	scenario := filepath.Join(root, "scenario.yaml")
	if err := os.WriteFile(scenario, []byte("name: baseline-bug\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	bin, err := os.Executable()
	if err != nil {
		t.Fatal(err)
	}
	faults := []NemesisEvent{
		{TimestampNS: int64(10 * time.Millisecond), Action: "pause_node", Targets: []string{"node_0"}},
		{TimestampNS: int64(20 * time.Millisecond), Action: "kill_node", Targets: []string{"node_1"}},
		{TimestampNS: int64(30 * time.Millisecond), Action: "isolate_node", Targets: []string{"node_2"}},
	}
	var dirs []string
	out := filepath.Join(root, "shrunk")
	rep, err := executeShrink(shrinkInput{
		out:          out,
		scenarioPath: scenario,
		binaryPath:   bin,
		targetName:   "baseline-bug",
		seed:         1,
		verdict:      "NONLINEARIZABLE",
		faults:       faults,
	}, 2, func(events []NemesisEvent) (string, shrinkObservation, error) {
		trial, err := os.MkdirTemp(root, "trial-")
		if err != nil {
			return "", shrinkObservation{}, err
		}
		dirs = append(dirs, trial)
		nem := append([]NemesisEvent(nil), events...)
		nem = append(nem, NemesisEvent{Action: "heal_all", Details: "recovery"})
		return "NONLINEARIZABLE", shrinkObservation{
			dir:   trial,
			facts: replayFacts{Verdict: "NONLINEARIZABLE", HasNemesis: true, Nemesis: nem},
		}, nil
	})
	if err != nil {
		t.Fatal(err)
	}
	if rep.before != 3 || rep.after != 0 || len(rep.kept) != 0 {
		t.Fatalf("expected shrink to 0 faults, got %+v", rep)
	}
	for _, d := range dirs {
		if _, err := os.Stat(d); !os.IsNotExist(err) {
			t.Fatalf("leaked trial dir %s", d)
		}
	}
}

func TestRunAdapterTrialRemovesTempDirOnError(t *testing.T) {
	y, err := LoadYAMLTarget(writeYAML(t, "name: leak-check\n"))
	if err != nil {
		t.Fatal(err)
	}
	tmp := t.TempDir()
	t.Setenv("TMPDIR", tmp)
	if _, err := runAdapterTrial(y, 1, filepath.Join(tmp, "missing-binary"), true); err == nil {
		t.Fatal("expected start error for missing binary")
	}
	entries, err := os.ReadDir(tmp)
	if err != nil {
		t.Fatal(err)
	}
	if len(entries) != 0 {
		t.Fatalf("leaked temp entries after failed trial: %v", entries)
	}
}

func TestRunFixedNemesisWorkloadRNGMatchesRunNemesis(t *testing.T) {
	runOne := func(fixed []NemesisEvent) ([]history.OpRecord, map[string]int) {
		srv1 := startFakeRESPServer(t)
		srv2 := startFakeRESPServer(t)
		body := fmt.Sprintf(`
name: rng-sync
topology:
  nodes: 1
  ready: { timeout: 50ms }
nemesis:
  warmup: 5ms
  duration: 120ms
  interval: 20ms
  quiet_period: 10ms
  actions:
    - { type: heal_all, weight: 3 }
    - { type: isolate_node, target: random, mode: reset, weight: 2 }
workload:
  driver: resp_kv
  workers: 1
  rate: 80
  keyspace: 7
  timeout: 200ms
  targets: "%s,%s"
`, srv1, srv2)
		y, err := LoadYAMLTarget(writeYAML(t, body))
		if err != nil {
			t.Fatal(err)
		}
		trial := NewBaseTrial(42, t.TempDir(), "", "rng-sync")
		trial.Data()["topology"] = &topologyRuntime{Nodes: []*topologyNode{{Index: 0}}}
		if fixed != nil {
			trial.Data()["nemesis_fixed"] = fixed
		}
		if err := y.runNemesis(trial, rand.New(rand.NewSource(42))); err != nil {
			t.Fatal(err)
		}
		log, _ := trial.Data()["history"].(*history.Log)
		return log.Snapshot(), map[string]int{srv1: 0, srv2: 1}
	}

	orig, origTargets := runOne(nil)
	shrunk, shrunkTargets := runOne([]NemesisEvent{})
	n := min(len(orig), len(shrunk))
	if n < 3 {
		t.Fatalf("too few ops: orig=%d shrunk=%d", len(orig), len(shrunk))
	}
	for i := 0; i < n; i++ {
		a, b := orig[i], shrunk[i]
		if a.Op != b.Op || a.Key != b.Key || a.Value != b.Value || origTargets[a.Target] != shrunkTargets[b.Target] {
			t.Fatalf("op %d diverged:\n  orig:   %+v (idx=%d)\n  shrunk: %+v (idx=%d)", i, a, origTargets[a.Target], b, shrunkTargets[b.Target])
		}
	}
}

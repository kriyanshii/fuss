package engine

import (
	"encoding/json"
	"errors"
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
	for _, name := range []string{"scenario.yaml", "bundle.json", "nemesis_events.json", "history.jsonl", "porcupine.html", "summary.txt", "target.log"} {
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

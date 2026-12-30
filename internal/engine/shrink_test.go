package engine

import (
	"bytes"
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
	}, 3, func(events []NemesisEvent, _ shrinkCall) (string, shrinkObservation, error) {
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
	if _, err := resolveShrinkOut(dir, filepath.Join(dir, "..", "seed-1")); err == nil {
		t.Fatal("expected error when relative path resolves to input bundle")
	}
	link := filepath.Join(root, "seed-link")
	if err := os.Symlink(dir, link); err != nil {
		t.Fatal(err)
	}
	for _, pair := range [][2]string{
		{dir, link},
		{link, dir},
		{dir, link + string(os.PathSeparator)},
	} {
		if _, err := resolveShrinkOut(pair[0], pair[1]); err == nil {
			t.Fatalf("expected error for symlink pair %q -> %q", pair[0], pair[1])
		}
	}
	parentAlias := filepath.Join(root, "parent-alias")
	if err := os.Symlink(root, parentAlias); err != nil {
		t.Fatal(err)
	}
	if _, err := resolveShrinkOut(filepath.Join(root, "nonexistent"), filepath.Join(parentAlias, "nonexistent")); err == nil {
		t.Fatal("expected error when symlinked parent resolves to same non-existent path")
	}

	bin := buildFuss(t)
	cmd := exec.Command(bin, "-shrink-bundle", dir, "-shrink-out", dir)
	out, err := cmd.CombinedOutput()
	var ee *exec.ExitError
	if !errors.As(err, &ee) || ee.ExitCode() != exitSetup {
		t.Fatalf("exit %v (want %d)\n%s", err, exitSetup, out)
	}
	if !strings.Contains(string(out), "refusing to overwrite") {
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
	}, 2, func(events []NemesisEvent, _ shrinkCall) (string, shrinkObservation, error) {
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

func TestShrinkKeepsScopePauseAndPartition(t *testing.T) {
	root := t.TempDir()
	scenario := filepath.Join(root, "scenario.yaml")
	if err := os.WriteFile(scenario, []byte("name: shrink-fields\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	pause := NemesisEvent{
		TimestampNS: int64(10 * time.Millisecond),
		Action:      "pause_node",
		Targets:     []string{"node_1"},
		Details:     "scope=majority pause_duration=750ms",
	}
	kill := NemesisEvent{
		TimestampNS: int64(20 * time.Millisecond),
		Action:      "kill_node",
		Targets:     []string{"node_2"},
		Details:     "scope=single restart_delay=0s",
	}
	power := NemesisEvent{
		TimestampNS: int64(30 * time.Millisecond),
		Action:      "power_cut",
		Targets:     []string{"node_0", "node_1", "node_2"},
		Details:     "scope=all restart_delay=1s",
	}
	partition := NemesisEvent{
		TimestampNS: int64(40 * time.Millisecond),
		Action:      "partition_halves",
		Targets:     []string{"node_0"},
		Mode:        "reset",
		Direction:   "outbound",
		Flow:        "a_to_b",
		Details:     "minority=node_0",
	}
	faults := []NemesisEvent{pause, kill}
	for i := 0; i < 8; i++ {
		faults = append(faults, NemesisEvent{
			TimestampNS: int64((50 + i) * int(time.Millisecond)),
			Action:      "heal_all",
		})
	}
	faults = append(faults, power, partition)
	if len(faults) < 12 {
		t.Fatalf("schedule length %d", len(faults))
	}
	out := filepath.Join(root, "shrunk")
	rep, err := executeShrink(shrinkInput{
		out:          out,
		scenarioPath: scenario,
		binaryPath:   "/bin/sh",
		targetName:   "shrink-fields",
		seed:         9,
		verdict:      "LOST WRITE",
		faults:       faults,
	}, 1, func(events []NemesisEvent, _ shrinkCall) (string, shrinkObservation, error) {
		verdict := "PASS"
		var sawPause, sawKill bool
		for _, ev := range events {
			if ev.Action == "pause_node" && len(ev.Targets) == 1 && ev.Targets[0] == "node_1" && ev.Details == pause.Details {
				sawPause = true
			}
			if ev.Action == "kill_node" && len(ev.Targets) == 1 && ev.Targets[0] == "node_2" && ev.Details == kill.Details {
				sawKill = true
			}
		}
		if sawPause && sawKill {
			verdict = "LOST WRITE"
		}
		nem := append([]NemesisEvent(nil), events...)
		nem = append(nem, NemesisEvent{Action: "heal_all", Details: "recovery"})
		return verdict, shrinkObservation{
			facts: replayFacts{Verdict: verdict, HasNemesis: true, Nemesis: nem, FailureSummary: verdict + "\n"},
		}, nil
	})
	if err != nil {
		t.Fatal(err)
	}
	if rep.after != 2 || len(rep.kept) != 2 || !sameNemesisEvent(rep.kept[0], pause) || !sameNemesisEvent(rep.kept[1], kill) {
		t.Fatalf("kept %+v", rep.kept)
	}
	var saved []NemesisEvent
	if err := json.Unmarshal(readTestFile(t, filepath.Join(out, "nemesis_events.json")), &saved); err != nil {
		t.Fatal(err)
	}
	if len(saved) != 3 || !sameNemesisEvent(saved[0], pause) || !sameNemesisEvent(saved[1], kill) || saved[2].Action != "heal_all" {
		t.Fatalf("saved %+v", saved)
	}
}

func sameNemesisEvent(a, b NemesisEvent) bool {
	if a.TimestampNS != b.TimestampNS || a.Action != b.Action || a.Mode != b.Mode || a.Direction != b.Direction || a.Flow != b.Flow || a.Details != b.Details || len(a.Targets) != len(b.Targets) {
		return false
	}
	for i := range a.Targets {
		if a.Targets[i] != b.Targets[i] {
			return false
		}
	}
	return true
}

func TestShrinkMaxStepsKeepsBestSoFar(t *testing.T) {
	root := t.TempDir()
	scenario := filepath.Join(root, "scenario.yaml")
	if err := os.WriteFile(scenario, []byte("name: shrink-cap\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	var faults []NemesisEvent
	for i := 0; i < 6; i++ {
		faults = append(faults, NemesisEvent{TimestampNS: int64(i), Action: "heal_all"})
	}
	rep, err := executeShrink(shrinkInput{
		out:          filepath.Join(root, "shrunk"),
		scenarioPath: scenario,
		binaryPath:   "/bin/sh",
		targetName:   "shrink-cap",
		seed:         1,
		verdict:      "FAIL",
		faults:       faults,
		maxSteps:     1,
	}, 1, func(events []NemesisEvent, _ shrinkCall) (string, shrinkObservation, error) {
		nem := append([]NemesisEvent(nil), events...)
		return "FAIL", shrinkObservation{
			facts: replayFacts{Verdict: "FAIL", HasNemesis: true, Nemesis: nem},
		}, nil
	})
	if err != nil {
		t.Fatal(err)
	}
	if !rep.capped || rep.before != 6 || rep.after != 6 || rep.trials != 1 {
		t.Fatalf("report %+v", rep)
	}
}

func TestFussShrinkMinimizesBundle(t *testing.T) {
	const scenario = `
name: shrink-cli
binary:
  default: sh
topology:
  nodes: 1
  data_dir: "${dir}/node${i}"
  ports: { base: 0 }
  start: ["/bin/sh", "-c", "rm -f \"${data_dir}/ready\"; printf '%s\n' boot >> \"${data_dir}/boots\"; printf '%s\n' up > \"${data_dir}/ready\"; exec sleep 30"]
  ready:
    file: "${data_dir}/ready"
    contains: up
    timeout: 2s
  stop_grace: 50ms
nemesis:
  warmup: 1ms
  duration: 150ms
  interval: 5ms
  quiet_period: 10ms
  actions:
    - { type: kill_node, target: "0", restart_delay: 0s }
    - { type: pause_node, target: "0", pause_duration: 15ms }
    - { type: heal_all }
    - { type: partition_halves, mode: reset, direction: outbound }
check:
  command:
    command: ["/bin/sh", "-c", "grep -c '^boot$' \"${dir}/node0/boots\" || true"]
    as: boots
  rules:
    - if: { boots_contains: "2" }
      verdict: NONLINEARIZABLE
    - else: PASS
`
	root := t.TempDir()
	t.Setenv("TMPDIR", root)
	dir := filepath.Join(root, "bundle")
	scenarioPath := writeYAML(t, scenario)
	kill := NemesisEvent{
		TimestampNS: int64(2 * time.Millisecond),
		Action:      "kill_node",
		Targets:     []string{"node_0"},
		Details:     "scope=single restart_delay=0s",
	}
	events := []NemesisEvent{kill}
	for i := 0; i < 11; i++ {
		events = append(events, NemesisEvent{
			TimestampNS: int64((4 + i) * int(time.Millisecond)),
			Action:      "pause_node",
			Targets:     []string{"node_0"},
			Details:     "scope=single pause_duration=15ms",
		})
	}
	if err := writeReplayBundle(dir, scenarioPath, "/bin/sh", "shrink-cli", 3, replayFacts{
		Verdict:        "NONLINEARIZABLE",
		HasNemesis:     true,
		Nemesis:        events,
		FailureSummary: "NONLINEARIZABLE\n",
	}); err != nil {
		t.Fatal(err)
	}
	before := map[string][]byte{}
	entries, err := os.ReadDir(dir)
	if err != nil {
		t.Fatal(err)
	}
	for _, ent := range entries {
		before[ent.Name()] = readTestFile(t, filepath.Join(dir, ent.Name()))
	}
	out := filepath.Join(root, "minimized")
	code, stdout, stderr := callCLI(t, "shrink", dir, "-out", out, "-attempts=1")
	if code != exitPass {
		t.Fatalf("exit %d\nstdout:\n%s\nstderr:\n%s", code, stdout, stderr)
	}
	for name, body := range before {
		if got := readTestFile(t, filepath.Join(dir, name)); string(got) != string(body) {
			t.Fatalf("source bundle file %s changed", name)
		}
	}
	afterEntries, err := os.ReadDir(dir)
	if err != nil {
		t.Fatal(err)
	}
	if len(afterEntries) != len(before) {
		t.Fatalf("source bundle entry count changed: got %d, want %d", len(afterEntries), len(before))
	}
	for _, ent := range afterEntries {
		if _, ok := before[ent.Name()]; !ok {
			t.Fatalf("unexpected new file in source bundle: %s", ent.Name())
		}
	}
	var saved []NemesisEvent
	if err := json.Unmarshal(readTestFile(t, filepath.Join(out, "nemesis_events.json")), &saved); err != nil {
		t.Fatal(err)
	}
	faults := shrinkableFaults(saved)
	if len(faults) != 1 || faults[0].Action != "kill_node" || len(faults[0].Targets) != 1 || faults[0].Targets[0] != "node_0" {
		t.Fatalf("minimized schedule %+v", saved)
	}
	var meta replayBundle
	if err := json.Unmarshal(readTestFile(t, filepath.Join(out, "bundle.json")), &meta); err != nil {
		t.Fatal(err)
	}
	if !meta.Minimized || meta.Verdict != "NONLINEARIZABLE" || meta.Seed != 3 {
		t.Fatalf("bundle.json %+v", meta)
	}
	summary := string(readTestFile(t, filepath.Join(out, "summary.txt")))
	if !strings.Contains(summary, "NONLINEARIZABLE") {
		t.Fatalf("summary.txt:\n%s", summary)
	}
	var triage triageDoc
	if err := json.Unmarshal(readTestFile(t, filepath.Join(out, "triage.json")), &triage); err != nil {
		t.Fatal(err)
	}
	if triage.Verdict != "NONLINEARIZABLE" || triage.ReplayCommand != triageReplayCommand || triage.Seed != 3 {
		t.Fatalf("triage %+v", triage)
	}
	if len(triage.FaultWindow) != len(saved) {
		t.Fatalf("triage.FaultWindow len=%d, nemesis_events.json len=%d", len(triage.FaultWindow), len(saved))
	}
	for i := range saved {
		if !sameNemesisEvent(triage.FaultWindow[i], saved[i]) {
			t.Fatalf("triage.FaultWindow[%d] = %+v, nemesis_events.json[%d] = %+v", i, triage.FaultWindow[i], i, saved[i])
		}
	}
	again, err := resolveShrinkOut(dir, "")
	if err != nil {
		t.Fatal(err)
	}
	if _, err := os.Stat(again); !os.IsNotExist(err) {
		t.Fatalf("default output %s should not exist when -out is set: %v", again, err)
	}

	// Flags before <bundle-dir> work identically.
	outBefore := filepath.Join(root, "minimized-before")
	code, stdout, stderr = callCLI(t, "shrink", "-attempts=1", "-out", outBefore, dir)
	if code != exitPass {
		t.Fatalf("flags-before exit %d\nstdout:\n%s\nstderr:\n%s", code, stdout, stderr)
	}
	var savedBefore []NemesisEvent
	if err := json.Unmarshal(readTestFile(t, filepath.Join(outBefore, "nemesis_events.json")), &savedBefore); err != nil {
		t.Fatal(err)
	}
	if got := shrinkableFaults(savedBefore); len(got) != 1 || got[0].Action != "kill_node" {
		t.Fatalf("flags-before minimized schedule %+v", savedBefore)
	}

	// Symlink, relative-path, and trailing-slash overwrite attempts are rejected without clobbering.
	link := filepath.Join(root, "bundle-link")
	if err := os.Symlink(dir, link); err != nil {
		t.Fatal(err)
	}
	wd, err := os.Getwd()
	if err != nil {
		t.Fatal(err)
	}
	relDir, err := filepath.Rel(wd, dir)
	if err != nil {
		t.Fatal(err)
	}
	for _, args := range [][]string{
		{"shrink", dir, "-out", dir},
		{"shrink", dir + string(os.PathSeparator), "-out", dir},
		{"shrink", dir, "-out", relDir},
		{"shrink", relDir, "-out", dir + string(os.PathSeparator)},
		{"shrink", dir, "-out", dir + "/../bundle"},
		{"shrink", dir, "-out", link},
		{"shrink", link, "-out", dir},
	} {
		code, stdout, stderr = callCLI(t, args...)
		if code != exitSetup || !strings.Contains(stderr, "refusing to overwrite") {
			t.Fatalf("args %v exit %d\nstdout:\n%s\nstderr:\n%s", args, code, stdout, stderr)
		}
	}
	for name, body := range before {
		if got := readTestFile(t, filepath.Join(dir, name)); string(got) != string(body) {
			t.Fatalf("source bundle file %s changed after overwrite rejections", name)
		}
	}

	// Negative -max-steps exits 2 without creating the output directory.
	negOut := filepath.Join(root, "neg-out")
	code, stdout, stderr = callCLI(t, "shrink", dir, "-out", negOut, "-max-steps", "-1")
	if code != exitSetup || !strings.Contains(stderr, "-max-steps") {
		t.Fatalf("negative -max-steps exit %d\nstdout:\n%s\nstderr:\n%s", code, stdout, stderr)
	}
	if _, err := os.Stat(negOut); !os.IsNotExist(err) {
		t.Fatalf("negative -max-steps created output dir %s: %v", negOut, err)
	}

	// PASS bundle exits 2 without creating the output directory.
	passDir := filepath.Join(root, "pass-bundle")
	if err := writeReplayBundle(passDir, scenarioPath, "/bin/sh", "shrink-cli", 3, replayFacts{
		Verdict:    "PASS",
		HasNemesis: true,
		Nemesis:    events,
	}); err != nil {
		t.Fatal(err)
	}
	passOut := filepath.Join(root, "pass-out")
	code, stdout, stderr = callCLI(t, "shrink", passDir, "-out", passOut)
	if code != exitSetup || !strings.Contains(stderr, "not a failure") {
		t.Fatalf("PASS bundle exit %d\nstdout:\n%s\nstderr:\n%s", code, stdout, stderr)
	}
	if _, err := os.Stat(passOut); !os.IsNotExist(err) {
		t.Fatalf("PASS bundle created output dir %s: %v", passOut, err)
	}

	// Unreadable/corrupt bundle exits 2 without creating the output directory.
	badDir := filepath.Join(root, "bad-bundle")
	if err := os.MkdirAll(badDir, 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(badDir, "bundle.json"), []byte("{not-json"), 0o644); err != nil {
		t.Fatal(err)
	}
	badOut := filepath.Join(root, "bad-out")
	code, stdout, stderr = callCLI(t, "shrink", badDir, "-out", badOut)
	if code != exitSetup {
		t.Fatalf("corrupt bundle exit %d\nstdout:\n%s\nstderr:\n%s", code, stdout, stderr)
	}
	if _, err := os.Stat(badOut); !os.IsNotExist(err) {
		t.Fatalf("corrupt bundle created output dir %s: %v", badOut, err)
	}

	missing := filepath.Join(root, "missing")
	missingOut := filepath.Join(root, "missing-out")
	code, stdout, stderr = callCLI(t, "shrink", missing, "-out", missingOut)
	if code != exitSetup || !strings.Contains(stderr, "missing") {
		t.Fatalf("missing exit %d\nstdout:\n%s\nstderr:\n%s", code, stdout, stderr)
	}
	if _, err := os.Stat(missingOut); !os.IsNotExist(err) {
		t.Fatalf("missing bundle created output dir %s: %v", missingOut, err)
	}
	code, _, stderr = callCLI(t, "shrink")
	if code != exitSetup || !strings.Contains(stderr, "usage:") {
		t.Fatalf("usage exit %d\n%s", code, stderr)
	}
}

func TestFussShrinkDoubleDashBundlePath(t *testing.T) {
	const scenario = `
name: shrink-dash
binary:
  default: sh
topology:
  nodes: 1
  data_dir: "${dir}/node${i}"
  ports: { base: 0 }
  start: ["/bin/sh", "-c", "printf '%s\n' up > \"${data_dir}/ready\"; exec sleep 30"]
  ready:
    file: "${data_dir}/ready"
    contains: up
    timeout: 2s
  stop_grace: 50ms
nemesis:
  warmup: 1ms
  duration: 30ms
  interval: 10ms
  quiet_period: 5ms
  actions:
    - { type: heal_all }
check:
  rules:
    - else: FAIL
`
	root := t.TempDir()
	t.Setenv("TMPDIR", root)
	dashDir := filepath.Join(root, "-dash-bundle")
	if err := writeReplayBundle(dashDir, writeYAML(t, scenario), "/bin/sh", "shrink-dash", 1, replayFacts{
		Verdict:        "FAIL",
		HasNemesis:     true,
		Nemesis:        []NemesisEvent{{TimestampNS: int64(2 * time.Millisecond), Action: "heal_all"}},
		FailureSummary: "FAIL\n",
	}); err != nil {
		t.Fatal(err)
	}
	t.Chdir(root)
	out := filepath.Join(root, "dash-out")
	code, stdout, stderr := callCLI(t, "shrink", "-attempts=1", "-out", out, "--", "-dash-bundle")
	if code != exitPass {
		t.Fatalf("double-dash exit %d\nstdout:\n%s\nstderr:\n%s", code, stdout, stderr)
	}
	var meta replayBundle
	if err := json.Unmarshal(readTestFile(t, filepath.Join(out, "bundle.json")), &meta); err != nil {
		t.Fatal(err)
	}
	if !meta.Minimized || meta.Verdict != "FAIL" {
		t.Fatalf("bundle.json %+v", meta)
	}
}

func TestFussShrinkMaxStepsPartialReduction(t *testing.T) {
	const scenario = `
name: shrink-max-steps
binary:
  default: sh
topology:
  nodes: 1
  data_dir: "${dir}/node${i}"
  ports: { base: 0 }
  start: ["/bin/sh", "-c", "rm -f \"${data_dir}/ready\"; printf '%s\n' boot >> \"${data_dir}/boots\"; printf '%s\n' up > \"${data_dir}/ready\"; exec sleep 30"]
  ready:
    file: "${data_dir}/ready"
    contains: up
    timeout: 2s
  stop_grace: 50ms
nemesis:
  warmup: 1ms
  duration: 80ms
  interval: 5ms
  quiet_period: 10ms
  actions:
    - { type: kill_node, target: "0", restart_delay: 0s }
    - { type: heal_all }
check:
  command:
    command: ["/bin/sh", "-c", "grep -c '^boot$' \"${dir}/node0/boots\" || true"]
    as: boots
  rules:
    - if: { boots_contains: "2" }
      verdict: NONLINEARIZABLE
    - else: PASS
`
	root := t.TempDir()
	t.Setenv("TMPDIR", root)
	dir := filepath.Join(root, "bundle")
	events := []NemesisEvent{{
		TimestampNS: int64(2 * time.Millisecond),
		Action:      "kill_node",
		Targets:     []string{"node_0"},
		Details:     "restart_delay=0s",
	}}
	for i := 0; i < 11; i++ {
		events = append(events, NemesisEvent{
			TimestampNS: int64((4 + i) * int(time.Millisecond)),
			Action:      "heal_all",
		})
	}
	if err := writeReplayBundle(dir, writeYAML(t, scenario), "/bin/sh", "shrink-max-steps", 1, replayFacts{
		Verdict:        "NONLINEARIZABLE",
		HasNemesis:     true,
		Nemesis:        events,
		FailureSummary: "NONLINEARIZABLE\n",
	}); err != nil {
		t.Fatal(err)
	}
	// Step 1 confirms all 12 events; step 2 drops the first half (PASS);
	// step 3 drops the second half (NONLINEARIZABLE, 6 events); step 4 hits the cap.
	out := filepath.Join(root, "capped")
	code, stdout, stderr := callCLI(t, "shrink", dir, "-out", out, "-attempts=1", "-max-steps", "3")
	if code != exitPass {
		t.Fatalf("max-steps exit %d\nstdout:\n%s\nstderr:\n%s", code, stdout, stderr)
	}
	if !strings.Contains(stdout, "-max-steps") {
		t.Fatalf("expected -max-steps note in stdout:\n%s", stdout)
	}
	var saved []NemesisEvent
	if err := json.Unmarshal(readTestFile(t, filepath.Join(out, "nemesis_events.json")), &saved); err != nil {
		t.Fatal(err)
	}
	faults := shrinkableFaults(saved)
	if len(faults) <= 1 || len(faults) >= len(events) {
		t.Fatalf("expected partial reduction (1 < len < %d), got %d: %+v", len(events), len(faults), faults)
	}
	if faults[0].Action != "kill_node" {
		t.Fatalf("expected kill_node preserved in partial reduction, got %+v", faults)
	}
}

func TestFussShrinkRejectsMismatchedCheckReason(t *testing.T) {
	// Boot 1 writes ready and succeeds; boot 2 (after kill_node) never writes
	// ready, yielding Verdict=UNKNOWN CheckReason=nodes_not_ready. Without
	// kill_node, check.rules returns Verdict=UNKNOWN CheckReason="".
	const scenario = `
name: shrink-reason
binary:
  default: sh
topology:
  nodes: 1
  data_dir: "${dir}/node${i}"
  ports: { base: 0 }
  start: ["/bin/sh", "-c", "if [ ! -f \"${data_dir}/seen\" ]; then touch \"${data_dir}/seen\"; printf '%s\n' up > \"${data_dir}/ready\"; else rm -f \"${data_dir}/ready\"; fi; exec sleep 30"]
  ready:
    file: "${data_dir}/ready"
    contains: up
    timeout: 120ms
  stop_grace: 50ms
nemesis:
  warmup: 1ms
  duration: 40ms
  interval: 10ms
  quiet_period: 10ms
  actions:
    - { type: kill_node, target: "0", restart_delay: 0s }
    - { type: heal_all }
check:
  rules:
    - else: UNKNOWN
`
	root := t.TempDir()
	t.Setenv("TMPDIR", root)
	dir := filepath.Join(root, "bundle")
	events := []NemesisEvent{
		{TimestampNS: int64(2 * time.Millisecond), Action: "kill_node", Targets: []string{"node_0"}, Details: "restart_delay=0s"},
		{TimestampNS: int64(8 * time.Millisecond), Action: "heal_all"},
		{TimestampNS: int64(14 * time.Millisecond), Action: "heal_all"},
	}
	if err := writeReplayBundle(dir, writeYAML(t, scenario), "/bin/sh", "shrink-reason", 1, replayFacts{
		Verdict:        "UNKNOWN",
		CheckReason:    "nodes_not_ready",
		HasNemesis:     true,
		Nemesis:        events,
		FailureSummary: "UNKNOWN\n",
	}); err != nil {
		t.Fatal(err)
	}
	out := filepath.Join(root, "shrunk-reason")
	code, stdout, stderr := callCLI(t, "shrink", dir, "-out", out, "-attempts=1")
	if code != exitPass {
		t.Fatalf("shrink reason exit %d\nstdout:\n%s\nstderr:\n%s", code, stdout, stderr)
	}
	var saved []NemesisEvent
	if err := json.Unmarshal(readTestFile(t, filepath.Join(out, "nemesis_events.json")), &saved); err != nil {
		t.Fatal(err)
	}
	faults := shrinkableFaults(saved)
	if len(faults) != 1 || faults[0].Action != "kill_node" {
		t.Fatalf("expected kill_node kept to preserve CheckReason, got %+v", saved)
	}
	var meta replayBundle
	if err := json.Unmarshal(readTestFile(t, filepath.Join(out, "bundle.json")), &meta); err != nil {
		t.Fatal(err)
	}
	if meta.Verdict != "UNKNOWN" || meta.CheckReason != "nodes_not_ready" {
		t.Fatalf("bundle.json %+v", meta)
	}
}

func TestFussShrinkAndReplayAcceptEmptySavedCheckReason(t *testing.T) {
	const scenario = `
name: shrink-reason
binary:
  default: sh
topology:
  nodes: 1
  data_dir: "${dir}/node${i}"
  ports: { base: 0 }
  start: ["/bin/sh", "-c", "if [ ! -f \"${data_dir}/seen\" ]; then touch \"${data_dir}/seen\"; printf '%s\n' up > \"${data_dir}/ready\"; else rm -f \"${data_dir}/ready\"; fi; exec sleep 30"]
  ready:
    file: "${data_dir}/ready"
    contains: up
    timeout: 120ms
  stop_grace: 50ms
nemesis:
  warmup: 1ms
  duration: 40ms
  interval: 10ms
  quiet_period: 10ms
  actions:
    - { type: kill_node, target: "0", restart_delay: 0s }
    - { type: heal_all }
check:
  rules:
    - else: UNKNOWN
`
	root := t.TempDir()
	t.Setenv("TMPDIR", root)
	dir := filepath.Join(root, "legacy-empty-reason")
	events := []NemesisEvent{
		{TimestampNS: int64(2 * time.Millisecond), Action: "kill_node", Targets: []string{"node_0"}, Details: "restart_delay=0s"},
		{TimestampNS: int64(8 * time.Millisecond), Action: "heal_all"},
		{TimestampNS: int64(14 * time.Millisecond), Action: "heal_all"},
	}
	if err := writeReplayBundle(dir, writeYAML(t, scenario), "/bin/sh", "shrink-reason", 1, replayFacts{
		Verdict:        "UNKNOWN",
		CheckReason:    "",
		HasNemesis:     true,
		Nemesis:        events,
		FailureSummary: "UNKNOWN\n",
	}); err != nil {
		t.Fatal(err)
	}
	var saved replayBundle
	if err := json.Unmarshal(readTestFile(t, filepath.Join(dir, "bundle.json")), &saved); err != nil {
		t.Fatal(err)
	}
	if saved.CheckReason != "" {
		t.Fatalf("legacy bundle recorded check_reason %q", saved.CheckReason)
	}

	code, stdout, stderr := callCLI(t, "-replay-bundle", dir, "-target", "/bin/sh")
	if code != exitPass {
		t.Fatalf("replay empty check_reason exit %d\nstdout:\n%s\nstderr:\n%s", code, stdout, stderr)
	}

	out := filepath.Join(root, "shrunk-empty-reason")
	code, stdout, stderr = callCLI(t, "shrink", dir, "-out", out, "-attempts=1")
	if code != exitPass {
		t.Fatalf("shrink empty check_reason exit %d\nstdout:\n%s\nstderr:\n%s", code, stdout, stderr)
	}
}

func TestActionForReplayKillNodeRestartDelay(t *testing.T) {
	y := &YAMLAdapter{cfg: yamlTarget{Nemesis: yamlNemesis{Actions: []yamlNemesisAction{
		{Type: "kill_node", Target: "random", RestartDelay: "3s", restartDelay: 3 * time.Second},
		{Type: "kill_node", Target: "random", RestartDelay: "150ms", restartDelay: 150 * time.Millisecond},
	}}}}
	got := y.actionForReplay(NemesisEvent{
		Action:  "kill_node",
		Targets: []string{"node_1"},
		Details: "restart_delay=150ms restart_in=150ms",
	})
	if got.Target != "node_1" || got.RestartDelay != "150ms" || got.restartDelay != 150*time.Millisecond {
		t.Fatalf("150ms kill_node = %+v", got)
	}
	got = y.actionForReplay(NemesisEvent{
		Action:  "kill_node",
		Targets: []string{"node_2"},
		Details: "restarted",
	})
	if got.Target != "node_2" || got.RestartDelay != "" || got.restartDelay != 0 {
		t.Fatalf("restarted kill_node = %+v", got)
	}
	got = y.actionForReplay(NemesisEvent{
		Action:  "kill_node",
		Targets: []string{"node_0"},
		Details: "restart_delay=0s restarted",
	})
	if got.Target != "node_0" || got.RestartDelay != "0s" || got.restartDelay != 0 {
		t.Fatalf("0s kill_node = %+v", got)
	}
}

func TestFussShrinkCancelStopsProcesses(t *testing.T) {
	for _, tc := range []struct {
		name string
		sig  syscall.Signal
		want int
	}{
		{"SIGINT", syscall.SIGINT, 128 + int(syscall.SIGINT)},
		{"SIGTERM", syscall.SIGTERM, 128 + int(syscall.SIGTERM)},
	} {
		t.Run(tc.name, func(t *testing.T) {
			const scenario = `
name: shrink-cancel
binary:
  default: sh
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
  quiet_period: 1s
  actions:
    - { type: pause_node, target: "0", pause_duration: 30s }
`
			bin := buildFuss(t)
			root := t.TempDir()
			t.Setenv("TMPDIR", root)
			dir := filepath.Join(root, "bundle")
			if err := writeReplayBundle(dir, writeYAML(t, scenario), "/bin/sh", "shrink-cancel", 1, replayFacts{
				Verdict:        "UNAVAILABLE",
				HasNemesis:     true,
				Nemesis:        []NemesisEvent{{TimestampNS: int64(time.Second), Action: "pause_node", Targets: []string{"node_0"}, Details: "scope=single pause_duration=30s"}},
				FailureSummary: "UNAVAILABLE\n",
			}); err != nil {
				t.Fatal(err)
			}
			ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
			defer cancel()
			logPath := filepath.Join(root, "shrink.log")
			logf, err := os.Create(logPath)
			if err != nil {
				t.Fatal(err)
			}
			outDir := filepath.Join(root, "out")
			cmd := exec.CommandContext(ctx, bin, "shrink", "-attempts=1", dir, "-out", outDir)
			cmd.Stdout = logf
			cmd.Stderr = logf
			if err := cmd.Start(); err != nil {
				t.Fatal(err)
			}
			defer func() { _ = cmd.Process.Kill(); _ = cmd.Wait(); _ = logf.Close() }()

			var leader, child int
			for ctx.Err() == nil {
				markers, _ := filepath.Glob(filepath.Join(root, "fuss-shrink-cancel-*", "running"))
				if len(markers) == 1 {
					if _, err := fmt.Sscanf(string(readTestFile(t, markers[0])), "%d %d", &leader, &child); err == nil && leader > 0 && child > 0 {
						break
					}
				}
				waitTrial(ctx, 10*time.Millisecond)
			}
			if leader == 0 || child == 0 {
				_ = logf.Sync()
				t.Fatalf("shrink-cancel node never started\n%s", readTestFile(t, logPath))
			}
			t.Cleanup(func() { _ = syscall.Kill(-leader, syscall.SIGKILL) })
			if err := cmd.Process.Signal(tc.sig); err != nil {
				t.Fatal(err)
			}
			var exit *exec.ExitError
			if err := cmd.Wait(); !errors.As(err, &exit) || exit.ExitCode() != tc.want {
				t.Fatalf("wait = %v; want exit %d", err, tc.want)
			}
			if err := syscall.Kill(-leader, 0); !errors.Is(err, syscall.ESRCH) {
				t.Fatalf("process group %d survived %s: %v", leader, tc.name, err)
			}
			if err := syscall.Kill(child, 0); !errors.Is(err, syscall.ESRCH) {
				t.Fatalf("child %d survived %s: %v", child, tc.name, err)
			}
			entries, err := os.ReadDir(root)
			if err != nil {
				t.Fatal(err)
			}
			for _, ent := range entries {
				if strings.HasPrefix(ent.Name(), "fuss-") {
					t.Fatalf("leaked trial dir %s", ent.Name())
				}
			}
			if _, err := os.Stat(outDir); !os.IsNotExist(err) {
				t.Fatalf("output dir %s should not exist after %s: %v", outDir, tc.name, err)
			}
		})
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

type shrinkScriptResult struct {
	verdict string
	reason  string
	label   string
	err     error
}

type shrinkScript struct {
	t            *testing.T
	seed         int64
	results      []shrinkScriptResult
	calls        []shrinkCall
	dirs         []string
	checkCleaned bool
	cancel       context.CancelFunc
}

func (s *shrinkScript) run(events []NemesisEvent, call shrinkCall) (string, shrinkObservation, error) {
	s.t.Helper()
	if call.Seed != s.seed {
		s.t.Errorf("attempt seed = %d, want %d", call.Seed, s.seed)
	}
	st, err := os.Stat(call.Dir)
	if err != nil || !st.IsDir() {
		s.t.Errorf("attempt dir %s: %v", call.Dir, err)
	}
	if s.checkCleaned {
		for _, prev := range s.dirs {
			if _, err := os.Stat(prev); !os.IsNotExist(err) {
				s.t.Errorf("attempt dir %s was not removed before the next attempt", prev)
			}
		}
	}
	s.dirs = append(s.dirs, call.Dir)
	s.calls = append(s.calls, call)
	i := len(s.calls) - 1
	if i >= len(s.results) {
		s.t.Fatalf("runner call %d has no scripted result", i+1)
	}
	if s.cancel != nil && i == 0 {
		s.cancel()
	}
	res := s.results[i]
	if res.err != nil {
		return "", shrinkObservation{}, res.err
	}
	nem := append([]NemesisEvent(nil), events...)
	return res.verdict, shrinkObservation{
		facts: replayFacts{Verdict: res.verdict, CheckReason: res.reason, Label: res.label, HasNemesis: true, Nemesis: nem},
	}, nil
}

func shrinkAttemptFixture(t *testing.T, seed int64, verdict string, faults []NemesisEvent) shrinkInput {
	t.Helper()
	root := t.TempDir()
	scenario := filepath.Join(root, "scenario.yaml")
	if err := os.WriteFile(scenario, []byte("name: shrink-attempts\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	return shrinkInput{
		out:          filepath.Join(root, "shrunk"),
		scenarioPath: scenario,
		binaryPath:   "/bin/sh",
		targetName:   "shrink-attempts",
		seed:         seed,
		verdict:      verdict,
		faults:       faults,
	}
}

func shrinkResultCode(err error) int {
	if err == nil {
		return exitPass
	}
	if errors.Is(err, errShrinkNoRepro) {
		return exitFail
	}
	return exitSetup
}

func verdicts(list ...string) []shrinkScriptResult {
	out := make([]shrinkScriptResult, len(list))
	for i, v := range list {
		out[i] = shrinkScriptResult{verdict: v}
	}
	return out
}

func TestShrinkAttemptsMatrix(t *testing.T) {
	fault := []NemesisEvent{{Action: "isolate_node", Targets: []string{"node_0"}}}
	const seed int64 = 42

	t.Run("default flag is 3", func(t *testing.T) {
		fs, _, attempts, _, _, _, _ := newShrinkCommandFlags()
		if err := fs.Parse([]string{}); err != nil {
			t.Fatal(err)
		}
		if *attempts != 3 {
			t.Fatalf("default -attempts = %d, want 3", *attempts)
		}
	})

	t.Run("default repro keeps original schedule", func(t *testing.T) {
		in := shrinkAttemptFixture(t, seed, "NONLINEARIZABLE", fault)
		script := &shrinkScript{t: t, seed: seed, results: verdicts("NONLINEARIZABLE", "NONLINEARIZABLE", "NONLINEARIZABLE", "PASS", "PASS", "PASS")}
		oldJSON := jsonOut
		jsonOut = false
		t.Cleanup(func() { jsonOut = oldJSON })
		var rep shrinkReport
		var err error
		_, stdout, stderr := captureOutput(t, func() int {
			rep, err = executeShrink(in, 3, script.run)
			if err == nil {
				printShrinkReport(rep)
			}
			return shrinkResultCode(err)
		})
		if shrinkResultCode(err) != exitPass || len(script.calls) != 4 {
			t.Fatalf("exit %d calls %d err %v\nstdout:\n%s\nstderr:\n%s", shrinkResultCode(err), len(script.calls), err, stdout, stderr)
		}
		if rep.after != 1 || len(rep.kept) != 1 || rep.kept[0].Action != "isolate_node" || rep.attemptsLimit != 3 || rep.trials != 4 {
			t.Fatalf("report %+v", rep)
		}
		if _, statErr := os.Stat(in.out); statErr != nil {
			t.Fatalf("output bundle: %v", statErr)
		}
		if !strings.Contains(stderr, "reproduced on attempt 3/3") || !strings.Contains(stdout, "attempts_limit=3 trials_run=4") {
			t.Fatalf("stdout:\n%s\nstderr:\n%s", stdout, stderr)
		}
		for _, call := range script.calls {
			if call.Seed != seed {
				t.Fatalf("seed changed to %d", call.Seed)
			}
		}
	})

	t.Run("baseline short-circuit", func(t *testing.T) {
		in := shrinkAttemptFixture(t, seed, "NONLINEARIZABLE", nil)
		script := &shrinkScript{t: t, seed: seed, results: verdicts("NONLINEARIZABLE", "NONLINEARIZABLE", "NONLINEARIZABLE")}
		_, err := executeShrink(in, 3, script.run)
		if shrinkResultCode(err) != exitPass || len(script.calls) != 3 {
			t.Fatalf("exit %d calls %d err %v", shrinkResultCode(err), len(script.calls), err)
		}
	})

	t.Run("baseline non-reproduction", func(t *testing.T) {
		in := shrinkAttemptFixture(t, seed, "NONLINEARIZABLE", fault)
		script := &shrinkScript{t: t, seed: seed, results: verdicts("PASS", "PASS", "PASS")}
		_, err := executeShrink(in, 3, script.run)
		if shrinkResultCode(err) != exitFail || len(script.calls) != 1 || !errors.Is(err, errShrinkNoRepro) {
			t.Fatalf("exit %d calls %d err %v", shrinkResultCode(err), len(script.calls), err)
		}
		if _, statErr := os.Stat(in.out); !os.IsNotExist(statErr) {
			t.Fatalf("output bundle exists: %v", statErr)
		}
	})

	t.Run("attempts 1 stops before a later failure", func(t *testing.T) {
		in := shrinkAttemptFixture(t, seed, "NONLINEARIZABLE", fault)
		script := &shrinkScript{t: t, seed: seed, results: verdicts("PASS", "NONLINEARIZABLE")}
		_, err := executeShrink(in, 1, script.run)
		if shrinkResultCode(err) != exitFail || len(script.calls) != 1 {
			t.Fatalf("exit %d calls %d err %v", shrinkResultCode(err), len(script.calls), err)
		}
		if _, statErr := os.Stat(in.out); !os.IsNotExist(statErr) {
			t.Fatalf("output bundle exists: %v", statErr)
		}
	})

	t.Run("candidate flake rescue", func(t *testing.T) {
		in := shrinkAttemptFixture(t, seed, "NONLINEARIZABLE", fault)
		script := &shrinkScript{t: t, seed: seed, results: verdicts("NONLINEARIZABLE", "NONLINEARIZABLE", "NONLINEARIZABLE", "NONLINEARIZABLE", "NONLINEARIZABLE", "NONLINEARIZABLE")}
		rep, err := executeShrink(in, 3, script.run)
		if shrinkResultCode(err) != exitPass || len(script.calls) != 6 || rep.after != 0 {
			t.Fatalf("exit %d calls %d after %d err %v", shrinkResultCode(err), len(script.calls), rep.after, err)
		}
		if len(script.calls[1].Dir) == 0 || script.calls[2].Dir == script.calls[1].Dir {
			t.Fatalf("candidate attempts did not get distinct dirs: %+v", script.calls)
		}
	})

	t.Run("candidate rejection", func(t *testing.T) {
		in := shrinkAttemptFixture(t, seed, "NONLINEARIZABLE", fault)
		script := &shrinkScript{t: t, seed: seed, results: verdicts("NONLINEARIZABLE", "NONLINEARIZABLE", "NONLINEARIZABLE", "PASS")}
		rep, err := executeShrink(in, 3, script.run)
		if shrinkResultCode(err) != exitPass || len(script.calls) != 4 || rep.after != 1 || len(rep.kept) != 1 {
			t.Fatalf("exit %d calls %d report %+v err %v", shrinkResultCode(err), len(script.calls), rep, err)
		}
	})

	t.Run("non-matching verdict", func(t *testing.T) {
		in := shrinkAttemptFixture(t, seed, "NONLINEARIZABLE", fault)
		script := &shrinkScript{t: t, seed: seed, results: verdicts("UNKNOWN", "UNKNOWN", "UNKNOWN")}
		_, err := executeShrink(in, 3, script.run)
		if shrinkResultCode(err) != exitFail || len(script.calls) != 1 {
			t.Fatalf("exit %d calls %d err %v", shrinkResultCode(err), len(script.calls), err)
		}
	})

	t.Run("mid-retry harness error", func(t *testing.T) {
		in := shrinkAttemptFixture(t, seed, "NONLINEARIZABLE", fault)
		script := &shrinkScript{t: t, seed: seed, results: []shrinkScriptResult{
			{verdict: "NONLINEARIZABLE"},
			{err: errors.New("missing binary")},
			{verdict: "NONLINEARIZABLE"},
		}}
		_, err := executeShrink(in, 3, script.run)
		if shrinkResultCode(err) != exitSetup || len(script.calls) != 2 || !strings.Contains(err.Error(), "missing binary") {
			t.Fatalf("exit %d calls %d err %v", shrinkResultCode(err), len(script.calls), err)
		}
	})

	t.Run("invalid attempts", func(t *testing.T) {
		for _, attempts := range []int{0, -2} {
			in := shrinkAttemptFixture(t, seed, "NONLINEARIZABLE", fault)
			calls := 0
			_, err := executeShrink(in, attempts, func(_ []NemesisEvent, _ shrinkCall) (string, shrinkObservation, error) {
				calls++
				return "NONLINEARIZABLE", shrinkObservation{}, nil
			})
			if shrinkResultCode(err) != exitSetup || calls != 0 || !strings.Contains(err.Error(), "at least 1") {
				t.Fatalf("attempts %d: exit %d calls %d err %v", attempts, shrinkResultCode(err), calls, err)
			}
		}
	})

	t.Run("context canceled during attempt 1", func(t *testing.T) {
		in := shrinkAttemptFixture(t, seed, "NONLINEARIZABLE", fault)
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()
		in.ctx = ctx
		script := &shrinkScript{t: t, seed: seed, cancel: cancel, results: verdicts("PASS", "NONLINEARIZABLE", "NONLINEARIZABLE")}
		_, err := executeShrink(in, 3, script.run)
		if shrinkResultCode(err) != exitSetup || len(script.calls) != 1 || !errors.Is(err, context.Canceled) {
			t.Fatalf("exit %d calls %d err %v", shrinkResultCode(err), len(script.calls), err)
		}
	})

	t.Run("seed and directory isolation", func(t *testing.T) {
		in := shrinkAttemptFixture(t, seed, "NONLINEARIZABLE", nil)
		script := &shrinkScript{t: t, seed: seed, results: verdicts("NONLINEARIZABLE", "NONLINEARIZABLE", "NONLINEARIZABLE")}
		_, err := executeShrink(in, 3, script.run)
		if err != nil || len(script.calls) != 3 {
			t.Fatalf("calls %d err %v", len(script.calls), err)
		}
		seen := map[string]bool{}
		for _, call := range script.calls {
			if call.Seed != seed {
				t.Fatalf("seed = %d", call.Seed)
			}
			if seen[call.Dir] {
				t.Fatalf("reused dir %s", call.Dir)
			}
			seen[call.Dir] = true
			if _, statErr := os.Stat(call.Dir); !os.IsNotExist(statErr) {
				t.Fatalf("attempt dir %s leaked: %v", call.Dir, statErr)
			}
		}
		if in.seed != seed {
			t.Fatalf("bundle seed mutated to %d", in.seed)
		}
	})
}

func TestShrinkAttemptsCLIExitCodes(t *testing.T) {
	bin := buildFuss(t)
	run := func(t *testing.T, args ...string) (int, string, string) {
		t.Helper()
		cmd := exec.Command(bin, args...)
		var stdout, stderr bytes.Buffer
		cmd.Stdout = &stdout
		cmd.Stderr = &stderr
		err := cmd.Run()
		if err == nil {
			return 0, stdout.String(), stderr.String()
		}
		var ee *exec.ExitError
		if !errors.As(err, &ee) {
			t.Fatal(err)
		}
		return ee.ExitCode(), stdout.String(), stderr.String()
	}

	t.Run("attempts 0 and -2", func(t *testing.T) {
		for _, flag := range []string{"-attempts=0", "-attempts=-2"} {
			dir := filepath.Join(t.TempDir(), "bundle")
			if err := os.MkdirAll(dir, 0o755); err != nil {
				t.Fatal(err)
			}
			if err := os.WriteFile(filepath.Join(dir, "bundle.json"), []byte("{"), 0o644); err != nil {
				t.Fatal(err)
			}
			code, stdout, stderr := run(t, "shrink", flag, dir)
			if code != exitSetup || !strings.Contains(stderr, "-attempts must be at least 1") {
				t.Fatalf("%s exit %d\nstdout:\n%s\nstderr:\n%s", flag, code, stdout, stderr)
			}
			if strings.Contains(stderr, "unexpected") || strings.Contains(stderr, "replay bundle") {
				t.Fatalf("%s opened the bundle:\n%s", flag, stderr)
			}
			if _, err := os.Stat(dir + "-shrunk"); !os.IsNotExist(err) {
				t.Fatalf("%s wrote %s: %v", flag, dir+"-shrunk", err)
			}
		}
	})

	writeFast := func(t *testing.T, verdict string) string {
		t.Helper()
		dir := filepath.Join(t.TempDir(), "bundle")
		scenario := writeYAML(t, bundleScenario)
		if err := writeReplayBundle(dir, scenario, "/bin/sh", "bundle-fixture", 17, replayFacts{
			Verdict:        verdict,
			HasNemesis:     true,
			Nemesis:        []NemesisEvent{},
			FailureSummary: verdict + "\n",
		}); err != nil {
			t.Fatal(err)
		}
		return dir
	}

	t.Run("baseline non-reproduction", func(t *testing.T) {
		dir := writeFast(t, "NONLINEARIZABLE")
		code, stdout, stderr := run(t, "shrink", dir, "-out", dir+"-shrunk")
		if code != exitFail {
			t.Fatalf("exit %d\nstdout:\n%s\nstderr:\n%s", code, stdout, stderr)
		}
		if _, err := os.Stat(dir + "-shrunk"); !os.IsNotExist(err) {
			t.Fatalf("non-reproduction wrote a bundle: %v", err)
		}
	})

	t.Run("default attempts success", func(t *testing.T) {
		dir := writeFast(t, "FAIL")
		out := dir + "-shrunk"
		code, stdout, stderr := run(t, "shrink", dir, "-out", out)
		if code != exitPass {
			t.Fatalf("exit %d\nstdout:\n%s\nstderr:\n%s", code, stdout, stderr)
		}
		if !strings.Contains(stdout, "attempts_limit=3 trials_run=3") || !strings.Contains(stderr, "reproduced on attempt 3/3") {
			t.Fatalf("stdout:\n%s\nstderr:\n%s", stdout, stderr)
		}
		meta, err := openReplayBundle(out)
		if err != nil {
			t.Fatal(err)
		}
		if meta.Seed != 17 || meta.Verdict != "FAIL" {
			t.Fatalf("bundle seed %d verdict %s", meta.Seed, meta.Verdict)
		}
	})

	t.Run("attempts 1 success", func(t *testing.T) {
		dir := writeFast(t, "FAIL")
		code, stdout, stderr := run(t, "shrink", dir, "-out", dir+"-shrunk", "-attempts=1")
		if code != exitPass {
			t.Fatalf("exit %d\nstdout:\n%s\nstderr:\n%s", code, stdout, stderr)
		}
		if !strings.Contains(stdout, "attempts_limit=1 trials_run=1") || !strings.Contains(stderr, "reproduced on attempt 1/1") {
			t.Fatalf("stdout:\n%s\nstderr:\n%s", stdout, stderr)
		}
	})
}

func TestShrinkStableAcceptance(t *testing.T) {
	fault := []NemesisEvent{{Action: "isolate_node", Targets: []string{"node_0"}}}
	const seed int64 = 42

	t.Run("flake after first match rejected", func(t *testing.T) {
		in := shrinkAttemptFixture(t, seed, "NONLINEARIZABLE", fault)
		script := &shrinkScript{t: t, seed: seed, results: []shrinkScriptResult{
			{verdict: "NONLINEARIZABLE"},
			{verdict: "PASS"},
		}}
		_, err := executeShrink(in, 3, script.run)
		if shrinkResultCode(err) != exitFail || len(script.calls) != 2 || !errors.Is(err, errShrinkNoRepro) {
			t.Fatalf("exit %d calls %d err %v", shrinkResultCode(err), len(script.calls), err)
		}
	})

	t.Run("three of three accepted", func(t *testing.T) {
		in := shrinkAttemptFixture(t, seed, "NONLINEARIZABLE", nil)
		in.reason = "rules"
		in.label = "pre-ack"
		script := &shrinkScript{t: t, seed: seed, results: []shrinkScriptResult{
			{verdict: "NONLINEARIZABLE", reason: "rules", label: "pre-ack"},
			{verdict: "NONLINEARIZABLE", reason: "rules", label: "pre-ack"},
			{verdict: "NONLINEARIZABLE", reason: "rules", label: "pre-ack"},
		}}
		rep, err := executeShrink(in, 3, script.run)
		if err != nil || rep.reproMatches != 3 || rep.shrinkTries != 3 {
			t.Fatalf("report %+v err %v", rep, err)
		}
		meta, err := openReplayBundle(in.out)
		if err != nil {
			t.Fatal(err)
		}
		if meta.ReproMatches != 3 || meta.ReproAttempts != 3 {
			t.Fatalf("bundle %+v", meta)
		}
	})

	t.Run("divergent label rejected immediately", func(t *testing.T) {
		in := shrinkAttemptFixture(t, seed, "NONLINEARIZABLE", fault)
		in.label = "pre-ack"
		script := &shrinkScript{t: t, seed: seed, results: []shrinkScriptResult{
			{verdict: "NONLINEARIZABLE", label: "post-ack"},
			{verdict: "NONLINEARIZABLE", label: "pre-ack"},
			{verdict: "NONLINEARIZABLE", label: "pre-ack"},
		}}
		_, err := executeShrink(in, 3, script.run)
		if shrinkResultCode(err) != exitFail || len(script.calls) != 1 {
			t.Fatalf("exit %d calls %d err %v", shrinkResultCode(err), len(script.calls), err)
		}
	})

	t.Run("min matches two", func(t *testing.T) {
		in := shrinkAttemptFixture(t, seed, "NONLINEARIZABLE", nil)
		in.minMatches = 2
		in.label = "pre-ack"
		accept := &shrinkScript{t: t, seed: seed, results: []shrinkScriptResult{
			{verdict: "NONLINEARIZABLE", label: "pre-ack"},
			{verdict: "PASS"},
			{verdict: "NONLINEARIZABLE", label: "pre-ack"},
		}}
		rep, err := executeShrink(in, 3, accept.run)
		if err != nil || rep.reproMatches != 2 || len(accept.calls) != 3 {
			t.Fatalf("accept report %+v calls %d err %v", rep, len(accept.calls), err)
		}

		reject := &shrinkScript{t: t, seed: seed, results: []shrinkScriptResult{
			{verdict: "NONLINEARIZABLE", label: "pre-ack"},
			{verdict: "PASS"},
			{verdict: "PASS"},
		}}
		_, err = executeShrink(in, 3, reject.run)
		if shrinkResultCode(err) != exitFail || len(reject.calls) != 3 {
			t.Fatalf("1/3 exit %d calls %d err %v", shrinkResultCode(err), len(reject.calls), err)
		}

		diverged := &shrinkScript{t: t, seed: seed, results: []shrinkScriptResult{
			{verdict: "NONLINEARIZABLE", label: "pre-ack"},
			{verdict: "NONLINEARIZABLE", label: "pre-ack"},
			{verdict: "NONLINEARIZABLE", label: "post-ack"},
		}}
		_, err = executeShrink(in, 3, diverged.run)
		if shrinkResultCode(err) != exitFail || len(diverged.calls) != 3 {
			t.Fatalf("divergent label exit %d calls %d err %v", shrinkResultCode(err), len(diverged.calls), err)
		}
	})

	t.Run("invalid min matches", func(t *testing.T) {
		for _, flag := range []string{"-min-matches=-1", "-min-matches=4"} {
			code, stdout, stderr := callCLI(t, "shrink", flag, t.TempDir())
			if code != exitSetup || stdout != "" || !strings.Contains(stderr, "-min-matches") {
				t.Fatalf("%s exit=%d stdout=%q stderr=%q", flag, code, stdout, stderr)
			}
		}
		code, stdout, stderr := callCLI(t, "-shrink-bundle", t.TempDir(), "-shrink-min-matches=-1")
		if code != exitSetup || !strings.Contains(stderr, "-shrink-min-matches") {
			t.Fatalf("top-level exit=%d stdout=%q stderr=%q", code, stdout, stderr)
		}
		code, stdout, stderr = callCLI(t, "-shrink-bundle", t.TempDir(), "-shrink-attempts=3", "-shrink-min-matches=4")
		if code != exitSetup || !strings.Contains(stderr, "-shrink-min-matches") {
			t.Fatalf("too large exit=%d stdout=%q stderr=%q", code, stdout, stderr)
		}
	})
}

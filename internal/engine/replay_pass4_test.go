package engine

import (
	"context"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func exploreShrinkReasonScenario(t *testing.T) string {
	t.Helper()
	exe := invariantsHelperCmd(t)
	return fmt.Sprintf(`
name: explore-shrink-reason
binary:
  default: sh
topology:
  nodes: 1
  data_dir: "${dir}/node${i}"
  ports: { base: 0 }
  start: ["/bin/sh", "-c", "mkdir -p \"${data_dir}\" && touch \"${data_dir}/ready\" && exec sleep 30"]
  ready:
    file: "${data_dir}/ready"
    timeout: 2s
  stop_grace: 50ms
workload:
  wait_first_ack: true
nemesis:
  warmup: 1ms
  duration: 40ms
  interval: 10ms
  quiet_period: 10ms
  actions:
    - { type: kill_node, target: "0", restart_delay: 0s }
    - { type: heal_all }
check:
  kind: invariants
  command: [%q, "-test.run=^TestInvariantsHelperProcess$"]
  env:
    GO_WANT_INVARIANTS_HELPER: "1"
    INVARIANTS_HELPER_MODE: "fail_always"
`, exe)
}

func TestExploreLiveShrinkUsesFullTuple(t *testing.T) {
	root := t.TempDir()
	t.Setenv("TMPDIR", root)
	scenario := writeYAML(t, exploreShrinkReasonScenario(t))
	saved := filepath.Join(root, "explore-fail")
	code, stdout, stderr := callCLI(t, "-target-config", scenario, "-target", "/bin/sh", "-seed", "1", "-n", "1", "-save-bundle", saved)
	if code != exitFail {
		t.Fatalf("save exit %d\nstdout:\n%s\nstderr:\n%s", code, stdout, stderr)
	}
	var meta replayBundle
	if err := json.Unmarshal(readTestFile(t, filepath.Join(saved, "bundle.json")), &meta); err != nil {
		t.Fatal(err)
	}
	if meta.Verdict == "" || meta.Verdict == "PASS" || meta.CheckReason == "" || meta.Label == "" {
		t.Fatalf("live save missing tuple: %+v", meta)
	}

	out := filepath.Join(root, "explore-shrunk")
	got := LiveExploreRunner{TargetFlag: "/bin/sh"}.Shrink(context.Background(), saved, out)
	if got.Err != nil {
		t.Fatalf("explore shrink: %v", got.Err)
	}
	var shrunk replayBundle
	if err := json.Unmarshal(readTestFile(t, filepath.Join(out, "bundle.json")), &shrunk); err != nil {
		t.Fatal(err)
	}
	if shrunk.Verdict != meta.Verdict || shrunk.CheckReason != meta.CheckReason || shrunk.Label != meta.Label {
		t.Fatalf("shrunk tuple %+v, want verdict=%s reason=%s label=%s", shrunk, meta.Verdict, meta.CheckReason, meta.Label)
	}
}

func TestLiveBundleSavesPersistReasonAndLabel(t *testing.T) {
	root := t.TempDir()
	t.Setenv("TMPDIR", root)
	scenario := writeYAML(t, exploreShrinkReasonScenario(t))

	saved := filepath.Join(root, "save-bundle")
	code, stdout, stderr := callCLI(t, "-target-config", scenario, "-target", "/bin/sh", "-seed", "1", "-n", "1", "-save-bundle", saved)
	if code != exitFail {
		t.Fatalf("save-bundle exit %d\nstdout:\n%s\nstderr:\n%s", code, stdout, stderr)
	}
	assertBundleReasonAndLabel(t, saved)

	failedRoot := filepath.Join(root, "failed")
	code, stdout, stderr = callCLI(t, "-target-config", scenario, "-target", "/bin/sh", "-seed", "1", "-n", "1", "-save-failed-bundle", failedRoot)
	if code != exitFail {
		t.Fatalf("save-failed-bundle exit %d\nstdout:\n%s\nstderr:\n%s", code, stdout, stderr)
	}
	assertBundleReasonAndLabel(t, filepath.Join(failedRoot, "seed-1"))

	exploreDir := filepath.Join(root, "explore-trial")
	cfg, err := LoadYAMLTarget(scenario)
	if err != nil {
		t.Fatal(err)
	}
	trial := LiveExploreRunner{TargetFlag: "/bin/sh"}.RunTrial(context.Background(), TrialRequest{
		Index:        1,
		Seed:         1,
		Config:       &cfg.cfg,
		OutDir:       exploreDir,
		ScenarioPath: scenario,
	})
	if trial.Err != nil {
		t.Fatalf("explore trial: %v", trial.Err)
	}
	assertBundleReasonAndLabel(t, exploreDir)
}

func TestReplayEntrypointsEnforceCheckReason(t *testing.T) {
	t.Setenv("TMPDIR", t.TempDir())
	dir := saveRepeatBundle(t, "always-fail", "")
	meta, err := loadReplayBundle(dir)
	if err != nil {
		t.Fatal(err)
	}
	meta.CheckReason = "planted-reason"
	body, err := json.MarshalIndent(meta, "", "  ")
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(dir, "bundle.json"), append(body, '\n'), 0o644); err != nil {
		t.Fatal(err)
	}

	code, stdout, stderr := callCLI(t, "-replay-bundle", dir, "-repeat=1", "-json")
	if code != exitFail {
		t.Fatalf("repeat=1 exit %d\nstdout:\n%s\nstderr:\n%s", code, stdout, stderr)
	}
	if !strings.Contains(stderr, "REPLAY DIVERGED") {
		t.Fatalf("repeat=1 stderr:\n%s", stderr)
	}

	code, stdout, stderr = callCLI(t, "-replay-bundle", dir, "-repeat=3", "-json")
	if code != exitFail {
		t.Fatalf("repeat=3 exit %d\nstdout:\n%s\nstderr:\n%s", code, stdout, stderr)
	}
	sum := repeatSummary(t, stdout)
	if sum["outcome"] != replayOutcomeDiverged || sum["reason_checked"] != true {
		t.Fatalf("summary %+v", sum)
	}

	explore := LiveExploreRunner{TargetFlag: "/bin/sh"}.Replay(context.Background(), dir, 1, filepath.Join(t.TempDir(), "explore-replay"))
	if explore.Err != nil {
		t.Fatal(explore.Err)
	}
	if explore.Reproduced != 0 {
		t.Fatalf("explore replay ignored check_reason: %+v", explore)
	}
}

func TestReplayMatchesIsolateSavedReason(t *testing.T) {
	want := &replayBundle{
		Verdict:     "LOST WRITE",
		CheckReason: "lost_write",
		Ack:         bundleAck{Line: "ack 1-0", Key: "1-0"},
		Cut:         bundleCut{Target: "node_0", TriggerFired: true, LinksCut: 4},
	}
	got := replayFacts{
		Verdict:     "LOST WRITE",
		CheckReason: "lost_write",
		Ack:         bundleAck{Line: "ack 1-0", Key: "1-0"},
		Cut:         bundleCut{Target: "node_0", Direction: "both", TriggerFired: true, LinksCut: 4},
		Read:        parseReadLine("LOST WRITE read_from=node_1 leader=self after_cut=yes value_missing=yes key=1-0"),
	}
	if err := replayMatches(want, got, true); err != nil {
		t.Fatal(err)
	}
	got.CheckReason = "other"
	err := replayMatches(want, got, true)
	if err == nil || !strings.Contains(err.Error(), "reason other, bundle lost_write") {
		t.Fatalf("isolate path ignored saved check_reason: %v", err)
	}

	legacy := *want
	legacy.CheckReason = ""
	got.CheckReason = "lost_write"
	if err := replayMatches(&legacy, got, true); err != nil {
		t.Fatalf("legacy empty check_reason should skip: %v", err)
	}
}

func TestReplayMinMatchesCLI(t *testing.T) {
	t.Setenv("TMPDIR", t.TempDir())

	t.Run("invalid values", func(t *testing.T) {
		dir := saveRepeatBundle(t, "always-fail", "")
		for _, args := range [][]string{
			{"-replay-bundle", dir, "-repeat=3", "-replay-min-matches=-1"},
			{"-replay-bundle", dir, "-repeat=3", "-replay-min-matches=4"},
			{"-replay-min-matches=1"},
		} {
			code, stdout, stderr := callCLI(t, args...)
			if code != exitSetup || stdout != "" || !strings.Contains(stderr, "-replay-min-matches") {
				t.Fatalf("args %v exit=%d stdout=%q stderr=%q", args, code, stdout, stderr)
			}
		}
	})

	t.Run("intermittent default and thresholds", func(t *testing.T) {
		counter := filepath.Join(t.TempDir(), "n")
		dir := saveRepeatBundle(t, "flaky-2", counter)
		code, stdout, stderr := callCLI(t, "-replay-bundle", dir, "-repeat=3", "-json")
		if code != exitPass {
			t.Fatalf("default intermittent exit %d\nstdout:\n%s\nstderr:\n%s", code, stdout, stderr)
		}
		sum := repeatSummary(t, stdout)
		if sum["outcome"] != replayOutcomeIntermittent || sum["matched"] != float64(2) || sum["min_matches"] != float64(0) {
			t.Fatalf("default summary %+v", sum)
		}

		if err := os.Remove(counter); err != nil && !os.IsNotExist(err) {
			t.Fatal(err)
		}
		code, stdout, stderr = callCLI(t, "-replay-bundle", dir, "-repeat=3", "-replay-min-matches=2", "-json")
		if code != exitPass {
			t.Fatalf("min-matches 2 exit %d\nstdout:\n%s\nstderr:\n%s", code, stdout, stderr)
		}
		sum = repeatSummary(t, stdout)
		if sum["min_matches"] != float64(2) || sum["matched"] != float64(2) {
			t.Fatalf("min-matches 2 summary %+v", sum)
		}

		if err := os.Remove(counter); err != nil && !os.IsNotExist(err) {
			t.Fatal(err)
		}
		code, stdout, stderr = callCLI(t, "-replay-bundle", dir, "-repeat=3", "-replay-min-matches=3", "-json")
		if code != exitFail {
			t.Fatalf("min-matches 3 exit %d\nstdout:\n%s\nstderr:\n%s", code, stdout, stderr)
		}
	})

	t.Run("diverged stays exit 1", func(t *testing.T) {
		counter := filepath.Join(t.TempDir(), "n")
		dir := saveRepeatBundle(t, "flaky-diverge", counter)
		code, stdout, stderr := callCLI(t, "-replay-bundle", dir, "-repeat=3", "-replay-min-matches=2", "-json")
		if code != exitFail {
			t.Fatalf("diverged exit %d\nstdout:\n%s\nstderr:\n%s", code, stdout, stderr)
		}
		sum := repeatSummary(t, stdout)
		if sum["outcome"] != replayOutcomeDiverged || sum["diverged"] != true {
			t.Fatalf("summary %+v", sum)
		}
	})
}

func assertBundleReasonAndLabel(t *testing.T, dir string) {
	t.Helper()
	var meta replayBundle
	if err := json.Unmarshal(readTestFile(t, filepath.Join(dir, "bundle.json")), &meta); err != nil {
		t.Fatal(err)
	}
	if meta.CheckReason == "" {
		t.Fatalf("%s missing check_reason: %+v", dir, meta)
	}
	if meta.Label == "" {
		t.Fatalf("%s missing label: %+v", dir, meta)
	}
}

package engine

import (
	"encoding/json"
	"strings"
	"testing"
)

func TestReplayTrustOutcomes(t *testing.T) {
	want := &replayBundle{Verdict: "FAIL", CheckReason: "rules", Label: "pre-ack", Minimized: true}
	match := replayFacts{Verdict: "FAIL", CheckReason: "rules", Label: "pre-ack", HasNemesis: true}
	pass := replayFacts{Verdict: "PASS", CheckReason: "", Label: "pre-ack", HasNemesis: true}

	t.Run("three of three reproduced", func(t *testing.T) {
		trust := classifyReplayTrust(want, []replayFacts{match, match, match}, false)
		if trust.Outcome != replayOutcomeReproduced || trust.Matched != 3 || trust.Passed != 0 || trust.Diverged || trust.Total != 3 {
			t.Fatalf("%+v", trust)
		}
		if replayTrustExit(trust, 0) != exitPass {
			t.Fatalf("exit %d", replayTrustExit(trust, 0))
		}
		if !trust.LabelChecked {
			t.Fatal("label_checked")
		}
		if !trust.ReasonChecked {
			t.Fatal("reason_checked")
		}
	})

	t.Run("two of three intermittent", func(t *testing.T) {
		trust := classifyReplayTrust(want, []replayFacts{match, match, pass}, false)
		if trust.Outcome != replayOutcomeIntermittent || trust.Matched != 2 || trust.Passed != 1 || trust.Diverged {
			t.Fatalf("%+v", trust)
		}
		if replayTrustExit(trust, 0) != exitPass {
			t.Fatalf("default exit %d", replayTrustExit(trust, 0))
		}
		if replayTrustExit(trust, 2) != exitPass {
			t.Fatalf("min-matches 2 exit %d", replayTrustExit(trust, 2))
		}
		if replayTrustExit(trust, 3) != exitFail {
			t.Fatalf("min-matches 3 exit %d", replayTrustExit(trust, 3))
		}
	})

	t.Run("verdict flip diverged", func(t *testing.T) {
		flip := replayFacts{Verdict: "UNKNOWN", CheckReason: "rules", Label: "pre-ack", HasNemesis: true}
		trust := classifyReplayTrust(want, []replayFacts{match, flip, match}, false)
		if trust.Outcome != replayOutcomeDiverged || !trust.Diverged || len(trust.DivergentTrials) != 1 {
			t.Fatalf("%+v", trust)
		}
		if trust.DivergentTrials[0].Trial != 2 || trust.DivergentTrials[0].Verdict != "UNKNOWN" {
			t.Fatalf("%+v", trust.DivergentTrials)
		}
		if replayTrustExit(trust, 0) != exitFail {
			t.Fatalf("exit %d", replayTrustExit(trust, 0))
		}
		if replayTrustExit(trust, 2) != exitFail {
			t.Fatalf("diverged must exit 1 even with min-matches 2, got %d", replayTrustExit(trust, 2))
		}
	})

	t.Run("reason flip diverged", func(t *testing.T) {
		flip := replayFacts{Verdict: "FAIL", CheckReason: "other", Label: "pre-ack", HasNemesis: true}
		trust := classifyReplayTrust(want, []replayFacts{flip}, false)
		if trust.Outcome != replayOutcomeDiverged || !trust.Diverged {
			t.Fatalf("%+v", trust)
		}
	})

	t.Run("label flip diverged", func(t *testing.T) {
		flip := replayFacts{Verdict: "FAIL", CheckReason: "rules", Label: "post-ack", HasNemesis: true}
		trust := classifyReplayTrust(want, []replayFacts{flip}, false)
		if trust.Outcome != replayOutcomeDiverged || !trust.Diverged {
			t.Fatalf("%+v", trust)
		}
	})

	t.Run("empty saved label skips label check", func(t *testing.T) {
		legacy := &replayBundle{Verdict: "FAIL", CheckReason: "rules", Minimized: true}
		got := replayFacts{Verdict: "FAIL", CheckReason: "rules", Label: "post-ack", HasNemesis: true}
		trust := classifyReplayTrust(legacy, []replayFacts{got}, false)
		if trust.Outcome != replayOutcomeReproduced || trust.LabelChecked {
			t.Fatalf("%+v", trust)
		}
		if !trust.ReasonChecked {
			t.Fatal("reason_checked")
		}
	})

	t.Run("empty saved reason skips reason check", func(t *testing.T) {
		legacy := &replayBundle{Verdict: "FAIL", Label: "pre-ack", Minimized: true}
		got := replayFacts{Verdict: "FAIL", CheckReason: "rules", Label: "pre-ack", HasNemesis: true}
		trust := classifyReplayTrust(legacy, []replayFacts{got}, false)
		if trust.Outcome != replayOutcomeReproduced || trust.ReasonChecked {
			t.Fatalf("%+v", trust)
		}
	})

	t.Run("all pass not reproduced", func(t *testing.T) {
		trust := classifyReplayTrust(want, []replayFacts{pass, pass, pass}, false)
		if trust.Outcome != replayOutcomeNotReproduced || trust.Matched != 0 || trust.Passed != 3 || trust.Diverged {
			t.Fatalf("%+v", trust)
		}
		if replayTrustExit(trust, 0) != exitFail {
			t.Fatalf("exit %d", replayTrustExit(trust, 0))
		}
	})
}

func TestShrinkSignatureEmptySavedReason(t *testing.T) {
	got := replayFacts{Verdict: "UNKNOWN", CheckReason: "nodes_not_ready", Label: "post-ack"}
	if !shrinkSignatureMatched("UNKNOWN", "", "", got) {
		t.Fatal("empty saved check_reason should match a non-empty replay reason")
	}
	if shrinkSignatureDiverged("UNKNOWN", "", "", got) {
		t.Fatal("empty saved check_reason should not diverge")
	}
	if shrinkSignatureMatched("UNKNOWN", "nodes_not_ready", "", replayFacts{Verdict: "UNKNOWN", CheckReason: "other"}) {
		t.Fatal("non-empty saved check_reason must still match exactly")
	}
	if !shrinkSignatureDiverged("UNKNOWN", "nodes_not_ready", "", replayFacts{Verdict: "UNKNOWN", CheckReason: "other"}) {
		t.Fatal("non-empty saved check_reason mismatch must diverge")
	}
}

func TestReplayTrustJSONFields(t *testing.T) {
	want := &replayBundle{Verdict: "FAIL", CheckReason: "rules", Label: "pre-ack", Minimized: true}
	match := replayFacts{Verdict: "FAIL", CheckReason: "rules", Label: "pre-ack", HasNemesis: true}
	flip := replayFacts{Verdict: "UNKNOWN", CheckReason: "nodes_not_ready", Label: "pre-ack", HasNemesis: true}
	trust := classifyReplayTrust(want, []replayFacts{match, flip}, false)
	body, err := json.Marshal(replayTrustJSON(trust))
	if err != nil {
		t.Fatal(err)
	}
	var got map[string]any
	if err := json.Unmarshal(body, &got); err != nil {
		t.Fatal(err)
	}
	expected, _ := got["expected"].(map[string]any)
	if expected["verdict"] != "FAIL" || expected["reason"] != "rules" || expected["label"] != "pre-ack" {
		t.Fatalf("expected %+v", expected)
	}
	if got["matched"] != float64(1) || got["total"] != float64(2) || got["passed"] != float64(0) {
		t.Fatalf("counts %+v", got)
	}
	if got["diverged"] != true || got["outcome"] != replayOutcomeDiverged || got["label_checked"] != true {
		t.Fatalf("flags %+v", got)
	}
	if got["reason_checked"] != true {
		t.Fatalf("reason_checked %+v", got)
	}
	if got["min_matches"] != float64(0) {
		t.Fatalf("min_matches %+v", got)
	}
	trials, _ := got["divergent_trials"].([]any)
	if len(trials) != 1 {
		t.Fatalf("divergent_trials %+v", got["divergent_trials"])
	}
}

func TestReplayTrustCLIJSON(t *testing.T) {
	t.Setenv("TMPDIR", t.TempDir())
	dir := saveRepeatBundle(t, "always-fail", "")
	code, stdout, stderr := callCLI(t, "-replay-bundle", dir, "-repeat=3", "-json")
	if code != exitPass {
		t.Fatalf("exit %d\nstdout:\n%s\nstderr:\n%s", code, stdout, stderr)
	}
	sum := repeatSummary(t, stdout)
	if sum["outcome"] != replayOutcomeReproduced || sum["matched"] != float64(3) || sum["total"] != float64(3) || sum["diverged"] != false {
		t.Fatalf("summary %+v", sum)
	}
	if _, ok := sum["expected"].(map[string]any); !ok {
		t.Fatalf("missing expected: %+v", sum)
	}
	if !strings.Contains(stderr, "replay outcome: REPRODUCED 3/3") {
		t.Fatalf("stderr:\n%s", stderr)
	}

	code, stdout, stderr = callCLI(t, "-replay-bundle", dir, "-repeat=1", "-json")
	if code != exitPass {
		t.Fatalf("repeat=1 exit %d\nstdout:\n%s\nstderr:\n%s", code, stdout, stderr)
	}
	var sawReplay bool
	for _, line := range strings.Split(strings.TrimSpace(stdout), "\n") {
		var rec map[string]any
		if err := json.Unmarshal([]byte(line), &rec); err != nil {
			t.Fatalf("stdout line is not JSON: %q", line)
		}
		if rec["type"] == "replay" {
			sawReplay = true
			if rec["outcome"] != replayOutcomeReproduced || rec["matched"] != float64(1) || rec["total"] != float64(1) {
				t.Fatalf("replay %+v", rec)
			}
		}
	}
	if !sawReplay {
		t.Fatalf("missing replay object:\n%s", stdout)
	}
}

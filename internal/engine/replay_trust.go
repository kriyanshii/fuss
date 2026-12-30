package engine

import (
	"fmt"
	"io"
	"os"
)

const (
	replayOutcomeReproduced    = "REPRODUCED"
	replayOutcomeIntermittent  = "INTERMITTENT"
	replayOutcomeNotReproduced = "NOT_REPRODUCED"
	replayOutcomeDiverged      = "REPLAY DIVERGED"
)

// replaySignature is the failure tuple compared on replay and shrink.
type replaySignature struct {
	Verdict string `json:"verdict"`
	Reason  string `json:"reason"`
	Label   string `json:"label"`
}

// divergentTrial is one -repeat attempt whose non-PASS signature differed
// from the saved bundle.
type divergentTrial struct {
	Trial   int    `json:"trial"`
	Verdict string `json:"verdict"`
	Reason  string `json:"reason"`
	Label   string `json:"label"`
}

// replayTrust is the classified result of one or more replay attempts.
type replayTrust struct {
	Expected        replaySignature  `json:"expected"`
	Matched         int              `json:"matched"`
	Total           int              `json:"total"`
	Passed          int              `json:"passed"`
	Diverged        bool             `json:"diverged"`
	Outcome         string           `json:"outcome"`
	LabelChecked    bool             `json:"label_checked"`
	ReasonChecked   bool             `json:"reason_checked"`
	MinMatches      int              `json:"min_matches"`
	DivergentTrials []divergentTrial `json:"divergent_trials,omitempty"`
}

func bundleSignature(b *replayBundle) replaySignature {
	if b == nil {
		return replaySignature{}
	}
	return replaySignature{Verdict: b.Verdict, Reason: b.CheckReason, Label: b.Label}
}

func factsSignature(got replayFacts) replaySignature {
	return replaySignature{Verdict: got.Verdict, Reason: got.CheckReason, Label: got.Label}
}

func labelChecked(want *replayBundle) bool {
	return want != nil && want.Label != ""
}

func reasonChecked(want *replayBundle) bool {
	return want != nil && want.CheckReason != ""
}

// signatureMatches reports whether got reproduces the saved failure tuple.
// An empty saved label skips the label check so older bundles stay readable.
// An empty saved check_reason skips the reason check the same way.
func signatureMatches(want *replayBundle, got replayFacts) bool {
	if want == nil {
		return false
	}
	if got.Verdict != want.Verdict {
		return false
	}
	if reasonChecked(want) && got.CheckReason != want.CheckReason {
		return false
	}
	if labelChecked(want) && got.Label != want.Label {
		return false
	}
	return true
}

// classifyReplayTrial sorts one attempt into matched, passed, or diverged.
// A match requires replayMatches, which now includes the saved label when
// the bundle recorded one. PASS is a miss. Any other non-match is diverged.
func classifyReplayTrial(want *replayBundle, got replayFacts, pinNode bool) string {
	if replayMatches(want, got, pinNode) == nil {
		return "matched"
	}
	if got.Verdict == "PASS" {
		return "passed"
	}
	return "diverged"
}

func classifyReplayTrust(want *replayBundle, trials []replayFacts, pinNode bool) replayTrust {
	out := replayTrust{
		Expected:      bundleSignature(want),
		Total:         len(trials),
		LabelChecked:  labelChecked(want),
		ReasonChecked: reasonChecked(want),
	}
	for i, got := range trials {
		switch classifyReplayTrial(want, got, pinNode) {
		case "matched":
			out.Matched++
		case "passed":
			out.Passed++
		default:
			out.Diverged = true
			sig := factsSignature(got)
			out.DivergentTrials = append(out.DivergentTrials, divergentTrial{
				Trial:   i + 1,
				Verdict: sig.Verdict,
				Reason:  sig.Reason,
				Label:   sig.Label,
			})
		}
	}
	switch {
	case out.Diverged:
		out.Outcome = replayOutcomeDiverged
	case out.Total > 0 && out.Matched == out.Total:
		out.Outcome = replayOutcomeReproduced
	case out.Matched >= 1 && out.Passed == out.Total-out.Matched:
		out.Outcome = replayOutcomeIntermittent
	default:
		out.Outcome = replayOutcomeNotReproduced
	}
	return out
}

// replayTrustExit maps a classified replay to a process exit code.
// REPLAY DIVERGED and NOT_REPRODUCED always exit 1. Default minMatches 0
// keeps STABILITY.md: REPRODUCED and INTERMITTENT exit 0. An explicit
// minMatches N (1 <= N <= total) exits 0 only when matched >= N and
// diverged == 0.
func replayTrustExit(trust replayTrust, minMatches int) int {
	if trust.Diverged || trust.Outcome == replayOutcomeDiverged {
		return exitFail
	}
	if trust.Matched == 0 || trust.Outcome == replayOutcomeNotReproduced {
		return exitFail
	}
	if minMatches <= 0 {
		switch trust.Outcome {
		case replayOutcomeReproduced, replayOutcomeIntermittent:
			return exitPass
		default:
			return exitFail
		}
	}
	if trust.Matched >= minMatches {
		return exitPass
	}
	return exitFail
}

// requiredReplayMinMatches validates -replay-min-matches against -repeat.
// 0 keeps the STABILITY.md default. Values below 0 or above repeat are usage errors.
func requiredReplayMinMatches(minMatches, repeat int) error {
	if minMatches < 0 || minMatches > repeat {
		return fmt.Errorf("must be 0 or between 1 and %d", repeat)
	}
	return nil
}

func writeReplayTrust(w io.Writer, trust replayTrust) {
	if trust.Outcome == replayOutcomeDiverged {
		fmt.Fprintf(w, "%s %d/%d\n", replayOutcomeDiverged, trust.Matched, trust.Total)
	} else {
		fmt.Fprintf(w, "replay outcome: %s %d/%d\n", trust.Outcome, trust.Matched, trust.Total)
	}
	for _, trial := range trust.DivergentTrials {
		fmt.Fprintf(w, "divergent trial %d: verdict=%s reason=%s label=%s; expected verdict=%s reason=%s label=%s\n",
			trial.Trial, trial.Verdict, trial.Reason, trial.Label,
			trust.Expected.Verdict, trust.Expected.Reason, trust.Expected.Label)
	}
}

func emitReplayTrust(trust replayTrust) {
	if !jsonOut {
		return
	}
	rec := map[string]any{
		"type":           "replay",
		"expected":       trust.Expected,
		"matched":        trust.Matched,
		"total":          trust.Total,
		"passed":         trust.Passed,
		"diverged":       trust.Diverged,
		"outcome":        trust.Outcome,
		"label_checked":  trust.LabelChecked,
		"reason_checked": trust.ReasonChecked,
		"min_matches":    trust.MinMatches,
	}
	if len(trust.DivergentTrials) > 0 {
		rec["divergent_trials"] = trust.DivergentTrials
	}
	emit(rec)
}

func replayTrustJSON(trust replayTrust) map[string]any {
	rec := map[string]any{
		"expected":       trust.Expected,
		"matched":        trust.Matched,
		"total":          trust.Total,
		"passed":         trust.Passed,
		"diverged":       trust.Diverged,
		"outcome":        trust.Outcome,
		"label_checked":  trust.LabelChecked,
		"reason_checked": trust.ReasonChecked,
		"min_matches":    trust.MinMatches,
	}
	if len(trust.DivergentTrials) > 0 {
		rec["divergent_trials"] = trust.DivergentTrials
	}
	return rec
}

// requiredShrinkMatches turns -shrink-min-matches into the count a candidate
// must hit. 0 means every attempt.
func requiredShrinkMatches(minMatches, attempts int) (int, error) {
	if minMatches < 0 || minMatches > attempts {
		return 0, fmt.Errorf("must be 0 or between 1 and %d", attempts)
	}
	if minMatches == 0 {
		return attempts, nil
	}
	return minMatches, nil
}

func shrinkSignatureDiverged(wantVerdict, wantReason, wantLabel string, got replayFacts) bool {
	if got.Verdict == "PASS" || got.Verdict == "" {
		return false
	}
	if got.Verdict != wantVerdict {
		return true
	}
	if wantReason != "" && got.CheckReason != wantReason {
		return true
	}
	if wantLabel != "" && got.Label != wantLabel {
		return true
	}
	return false
}

func shrinkSignatureMatched(wantVerdict, wantReason, wantLabel string, got replayFacts) bool {
	if got.Verdict != wantVerdict {
		return false
	}
	if wantReason != "" && got.CheckReason != wantReason {
		return false
	}
	if wantLabel != "" && got.Label != wantLabel {
		return false
	}
	return true
}

func reportReplayTrust(trust replayTrust) {
	report := os.Stdout
	if jsonOut {
		report = os.Stderr
	}
	writeReplayTrust(report, trust)
	emitReplayTrust(trust)
}

package engine

// TrialClass is the shared class of one trial. -junit-xml, the -json
// summary counts, and -strict-exit all call ClassifyTrial.
type TrialClass int

const (
	// ClassPass is a trial whose verdict is PASS.
	ClassPass TrialClass = iota
	// ClassCorrectnessFail is a confirmed bug or a post-fault recovery failure.
	// -junit-xml emits a <failure>. -strict-exit exits 1 when any trial has this class.
	ClassCorrectnessFail
	// ClassInconclusive means the engine could not decide.
	// -junit-xml emits an <error>. -strict-exit exits 4 when this is the only non-PASS class.
	ClassInconclusive
)

// TrialFacts is the trial state ClassifyTrial reads.
type TrialFacts struct {
	Verdict string
	Reason  string
	// StartedReady is true when every node passed the initial ready check
	// before any fault.
	StartedReady bool
	// FaultsRan is true when a nemesis fault action actually fired. Skipped,
	// errored, and no-op events do not count.
	FaultsRan bool
}

// ClassifyTrial maps one trial onto ClassPass, ClassCorrectnessFail, or
// ClassInconclusive.
//
// A post-fault eventually_available miss is a correctness failure: the
// cluster started ready, a nemesis fault fired, and the quiet-window
// threshold was missed. The same UNAVAILABLE verdict without that recovery
// context is inconclusive. Post-fault all_nodes_ready is FAIL after a healthy
// start. all_nodes_ready before the cluster became ready, and a vacuous FAIL
// (bank_no_transfers, no_acknowledged_writes), are inconclusive.
func ClassifyTrial(f TrialFacts) TrialClass {
	if f.Verdict == "PASS" {
		return ClassPass
	}
	if vacuousOrPreFaultFailure(f) {
		return ClassInconclusive
	}
	if postFaultRecoveryFailure(f) {
		return ClassCorrectnessFail
	}
	switch f.Verdict {
	case "", "UNKNOWN", "UNAVAILABLE", "porcupine_timeout":
		return ClassInconclusive
	default:
		return ClassCorrectnessFail
	}
}

// vacuousOrPreFaultFailure is a FAIL that does not confirm a bug: the
// workload produced no evidence, or all_nodes_ready fired before the cluster
// passed its initial ready check.
func vacuousOrPreFaultFailure(f TrialFacts) bool {
	if f.Verdict != "FAIL" {
		return false
	}
	switch f.Reason {
	case "bank_no_transfers", "no_acknowledged_writes":
		return true
	case "all_nodes_ready":
		return !f.StartedReady
	default:
		return false
	}
}

// postFaultRecoveryFailure is an eventually_available miss after a healthy
// start and a fault that actually fired. all_nodes_ready does not use this
// path: a post-fault miss is FAIL with StartedReady set, and a pre-fault
// miss is handled by vacuousOrPreFaultFailure.
func postFaultRecoveryFailure(f TrialFacts) bool {
	if !f.StartedReady || !f.FaultsRan {
		return false
	}
	return f.Verdict == "UNAVAILABLE" && f.Reason == "eventually_available"
}

// nemesisFaultsRan reports whether a fault action actually fired.
// Skipped, errored, and no-op events stay false, matching nemesisActionFired.
func nemesisFaultsRan(events []NemesisEvent, ran bool) bool {
	if !ran {
		return false
	}
	for _, ev := range events {
		if isFaultAction(ev.Action) && nemesisActionFired(ev) {
			return true
		}
	}
	return false
}

func factsFromResult(result *adapterTrialResult) TrialFacts {
	if result == nil {
		return TrialFacts{}
	}
	return TrialFacts{
		Verdict:      result.verdict,
		Reason:       result.reason,
		StartedReady: result.startedReady,
		FaultsRan:    nemesisFaultsRan(result.nemesis, result.nemesisRan),
	}
}

func trialFacts(tr junitTrial) TrialFacts {
	return TrialFacts{
		Verdict:      tr.Verdict,
		Reason:       tr.Reason,
		StartedReady: tr.StartedReady,
		FaultsRan:    tr.FaultsRan,
	}
}

// trialExitCode is the status of a finished live sweep.
// Signals, setup errors, and a broken control are decided before this runs.
// An unmet sometimes check exits 1 in both modes.
func trialExitCode(strict bool, nonPass, correctness, inconclusive int, unmet bool) int {
	code := exitPass
	if !strict {
		if nonPass > 0 {
			code = exitFail
		}
	} else {
		switch {
		case correctness > 0:
			code = exitFail
		case inconclusive > 0:
			code = exitInconclusive
		}
	}
	if unmet && code != exitFail {
		code = exitFail
	}
	return code
}

package engine

import (
	"fmt"
	"os"
	"strings"
	"time"

	"github.com/kriyanshii/fuss/internal/summary"
)

// stepSummaryPath is the -step-summary destination. Empty means off.
var stepSummaryPath string

type stepSummaryState struct {
	scenario      string
	mode          string
	strictExit    bool
	bundleDir     string
	replayBundle  string
	controlError  string
	savedVerdict  string
	replayVerdict string
	replayMatch   bool
	reproHits     int
	reproAttempts int
	reproRate     string
	pass          int
	fail          int
	inc           int
	trials        []summary.TrialSummary
	sometimes     []summary.SometimesStat
	locksVerified bool
	tampered      []summary.TamperFile
	matched       int
	total         int
	faults        int
	drops         *int
	entries       []summary.RegressionEntry
}

type regressionStepResult struct {
	matched int
	total   int
	faults  int
	drops   *int
	entries []summary.RegressionEntry
}

var stepRun stepSummaryState

func resetStepSummary() {
	stepSummaryPath = ""
	stepRun = stepSummaryState{}
}

func noteStepScenario(scenario, mode string, strict bool, bundleDir, replayBundle string) {
	if stepSummaryPath == "" {
		return
	}
	stepRun.scenario = scenario
	stepRun.mode = mode
	stepRun.strictExit = strict
	stepRun.bundleDir = bundleDir
	stepRun.replayBundle = replayBundle
}

func noteStepControlError(err string) {
	if stepSummaryPath == "" {
		return
	}
	stepRun.controlError = err
}

func noteStepTrial(seed int64, result *adapterTrialResult, class TrialClass, bundlePath string) {
	if stepSummaryPath == "" || result == nil {
		return
	}
	tr := summary.TrialSummary{
		Seed:             seed,
		Verdict:          result.verdict,
		Label:            result.phase,
		Detail:           trialDetail(result),
		Class:            className(class),
		FaultActionFired: countFiredFaults(result.nemesis),
		DroppedDirOps:    trialDroppedDirOps(result.nemesis),
		BundlePath:       bundlePath,
	}
	stepRun.trials = append(stepRun.trials, tr)
	switch class {
	case ClassPass, ClassKnownFail:
		stepRun.pass++
	case ClassInconclusive:
		stepRun.inc++
	default:
		stepRun.fail++
	}
}

func noteStepSometimes(tallies []propertyTally, calibration bool) {
	if stepSummaryPath == "" {
		return
	}
	for _, t := range tallies {
		if t.Kind != "sometimes" {
			continue
		}
		ok, skipped := t.passed(calibration)
		if skipped {
			continue
		}
		stepRun.sometimes = append(stepRun.sometimes, summary.SometimesStat{
			Name:        t.Name,
			Hits:        t.Hits,
			TotalTrials: t.Trials,
			MinRequired: t.minHits(),
			Met:         ok,
		})
	}
}

func noteStepRegressions(locksVerified bool, controlError string, tampered []summary.TamperFile, result *regressionStepResult) {
	if stepSummaryPath == "" {
		return
	}
	stepRun.locksVerified = locksVerified
	if controlError != "" {
		stepRun.controlError = controlError
	}
	stepRun.tampered = tampered
	if result == nil {
		return
	}
	stepRun.matched = result.matched
	stepRun.total = result.total
	stepRun.faults = result.faults
	stepRun.drops = result.drops
	stepRun.entries = result.entries
}

func noteStepReplay(saved, replayed string, match bool) {
	if stepSummaryPath == "" {
		return
	}
	stepRun.savedVerdict = saved
	stepRun.replayVerdict = replayed
	stepRun.replayMatch = match
}

func noteStepRepro(hits, attempts int, rate string) {
	if stepSummaryPath == "" {
		return
	}
	stepRun.reproHits = hits
	stepRun.reproAttempts = attempts
	stepRun.reproRate = rate
}

func finishStepSummary(code int, elapsed time.Duration) {
	if stepSummaryPath == "" {
		return
	}
	if code != exitPass && code != exitFail && code != exitControlBroken && code != exitInconclusive {
		return
	}
	report := summary.Report{
		Scenario:      stepRun.scenario,
		Mode:          stepRun.mode,
		ExitCode:      code,
		StrictExit:    stepRun.strictExit,
		ControlError:  stepRun.controlError,
		DurationMs:    elapsed.Milliseconds(),
		BundleDir:     stepRun.bundleDir,
		ReplayBundle:  stepRun.replayBundle,
		SavedVerdict:  stepRun.savedVerdict,
		ReplayVerdict: stepRun.replayVerdict,
		ReplayMatch:   stepRun.replayMatch,
		ReproHits:     stepRun.reproHits,
		ReproAttempts: stepRun.reproAttempts,
		ReproRate:     stepRun.reproRate,
		PassCount:     stepRun.pass,
		FailCount:     stepRun.fail,
		IncCount:      stepRun.inc,
		Trials:        stepRun.trials,
		Sometimes:     stepRun.sometimes,
		Manifest:      stepRun.scenario,
		LocksVerified: stepRun.locksVerified,
		Tampered:      stepRun.tampered,
		MatchedCount:  stepRun.matched,
		TotalCount:    stepRun.total,
		FaultsFired:   stepRun.faults,
		DroppedDirOps: stepRun.drops,
		Entries:       stepRun.entries,
	}
	if report.Mode == "" {
		report.Mode = "sweep"
	}
	if err := summary.WriteMarkdown(stepSummaryPath, summary.RenderMarkdown(report)); err != nil {
		fmt.Fprintf(os.Stderr, "fuss: -step-summary: %v\n", err)
	}
}

func className(class TrialClass) string {
	switch class {
	case ClassPass:
		return "pass"
	case ClassInconclusive:
		return "inconclusive"
	case ClassKnownFail:
		return "known"
	default:
		return "fail"
	}
}

func trialDetail(result *adapterTrialResult) string {
	if result == nil {
		return ""
	}
	if result.listAppend != nil {
		if detail := boundBytes(listAppendMarkdown(result.listAppend.Proof, result.listAppend.NotModels), triageReasonMax); detail != "" {
			return detail
		}
	}
	if len(result.problems) > 0 {
		parts := make([]string, 0, len(result.problems))
		for _, p := range result.problems {
			parts = append(parts, p.Error())
		}
		return strings.Join(parts, "; ")
	}
	if result.reason != "" {
		return result.reason
	}
	return result.summary
}

func countFiredFaults(events []NemesisEvent) int {
	n := 0
	for _, ev := range events {
		if isFaultAction(ev.Action) && nemesisActionFired(ev) {
			n++
		}
	}
	return n
}

func trialDroppedDirOps(events []NemesisEvent) *int {
	total := 0
	seen := false
	for _, ev := range events {
		if ev.Action != "power_cut" {
			continue
		}
		ops, ok := powerCutCount(ev.Details, "dropped_dir_ops")
		if !ok {
			continue
		}
		seen = true
		total += ops
	}
	if !seen {
		return nil
	}
	return &total
}

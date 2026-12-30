package engine

import (
	"context"
	"fmt"
	"io"
	"os"
	"sort"
)

// reproRate formats a reproduction count as "k/N".
func reproRate(hits, attempts int) string {
	return fmt.Sprintf("%d/%d", hits, attempts)
}

// formatReproStatus is the human line shared by replay and explain.
func formatReproStatus(hits, attempts int, rate string) string {
	if rate == "" {
		rate = reproRate(hits, attempts)
	}
	pct := 0
	if attempts > 0 {
		pct = hits * 100 / attempts
	}
	return fmt.Sprintf("Reproduced: %s (%d%%)", rate, pct)
}

// replayBundleRepeated runs the saved schedule repeat times. Controls run
// once before the attempts. The input bundle is only read.
func replayBundleRepeated(adapter *YAMLAdapter, b *replayBundle, targetFlag string, repeat int, strict bool, minMatches int) int {
	if err := adapter.checkCrashFSSupport(); err != nil {
		fmt.Fprintln(os.Stderr, "fuss:", err)
		return exitSetup
	}
	if err := adapter.preflightWorkloadExecs(); err != nil {
		fmt.Fprintln(os.Stderr, "fuss:", err)
		return exitSetup
	}
	bin, source, err := adapter.ResolveBinary(targetFlag)
	if err != nil {
		fmt.Fprintln(os.Stderr, "fuss:", err)
		return exitSetup
	}
	fmt.Fprintf(os.Stderr, "fuss: %s = %s (from %s)\n", adapter.Name(), bin, source)

	return withTrialSignals(func(ctx context.Context) int {
		defer reapTrackedProcs()
		for _, ctlName := range adapter.Controls() {
			if ctx.Err() != nil {
				return exitFail
			}
			if err := runAdapterControl(ctx, adapter, ctlName, b.Seed, bin); err != nil {
				if ctx.Err() != nil {
					return exitFail
				}
				sayln("CONTROL BROKEN: Fuss cannot be trusted; no seeds run")
				sayln("control="+ctlName+" BROKEN:", err)
				emit(map[string]any{"type": "control", "name": ctlName, "ok": false, "error": err.Error()})
				noteStepControlError(err.Error())
				return exitControlBroken
			}
			sayln("control=" + ctlName + " OK")
			emit(map[string]any{"type": "control", "name": ctlName, "ok": true})
		}
		if ctx.Err() != nil {
			return exitFail
		}

		counts := map[string]int{}
		hits := 0
		pass, fail, correctness, inconclusive, acks := 0, 0, 0, 0, 0
		inconclusiveOnly := true
		var lastFacts, matchFacts *replayFacts
		var lastTrial, matchTrial junitTrial
		trials := make([]replayFacts, 0, repeat)
		for attempt := 1; attempt <= repeat; attempt++ {
			if ctx.Err() != nil {
				return exitFail
			}
			if adapter.replaySchedule != nil {
				cp := append([]NemesisEvent(nil), (*adapter.replaySchedule)...)
				adapter.replaySchedule = &cp
			}
			result, err := runAdapterTrialContext(ctx, adapter, b.Seed, bin, !b.NoKill)
			if err != nil {
				if ctx.Err() != nil {
					return exitFail
				}
				fmt.Fprintln(os.Stderr, "fuss:", err)
				return exitSetup
			}
			facts := collectReplayFacts(result, bin)
			trial := junitTrialFrom(b.Seed, result, "")
			if !result.unmountFailed {
				_ = os.RemoveAll(result.dir)
			}
			verdict := result.verdict
			counts[verdict]++
			class := ClassifyTrial(factsFromResult(result))
			switch class {
			case ClassPass:
				pass++
				inconclusiveOnly = false
			case ClassInconclusive:
				inconclusive++
				fail++
			default:
				correctness++
				fail++
				inconclusiveOnly = false
			}
			acks += result.acks
			copied := facts
			lastFacts = &copied
			lastTrial = trial
			trials = append(trials, facts)
			if replayMatches(b, facts, bundleRun.pinNode) == nil {
				hits++
				matched := facts
				matchFacts = &matched
				matchTrial = trial
			}
		}

		trust := classifyReplayTrust(b, trials, bundleRun.pinNode)
		trust.MinMatches = minMatches
		rate := reproRate(trust.Matched, repeat)
		summary := map[string]any{
			"type":             "summary",
			"mode":             adapter.Name(),
			"seeds":            repeat,
			"pass":             pass,
			"fail":             fail,
			"correctness_fail": correctness,
			"inconclusive":     inconclusive,
			"acks":             acks,
			"repro_hits":       trust.Matched,
			"repro_attempts":   repeat,
			"repro_rate":       rate,
			"repro_verdicts":   counts,
		}
		for k, v := range replayTrustJSON(trust) {
			summary[k] = v
		}
		emit(summary)

		reportFacts := lastFacts
		reportTrial := lastTrial
		if matchFacts != nil {
			reportFacts = matchFacts
			reportTrial = matchTrial
		}
		report := os.Stdout
		if jsonOut {
			report = os.Stderr
		}
		printReplayReport(report, b, reportFacts, bundleRun.pinNode)
		writeReproReport(report, trust.Matched, repeat, b.Verdict, counts)
		writeReplayTrust(report, trust)

		matched := trust.Matched >= 1 && !trust.Diverged
		replayed := ""
		if reportFacts != nil {
			replayed = reportFacts.Verdict
		}
		noteStepReplay(b.Verdict, replayed, matched)
		noteStepRepro(trust.Matched, repeat, rate)

		code := replayTrustExit(trust, minMatches)
		mismatch := fmt.Sprintf("reproduced %s", rate)
		if code == exitPass {
			mismatch = ""
		} else if strict && inconclusiveOnly && repeat > 0 && !trust.Diverged {
			code = exitInconclusive
		}
		if trust.Outcome == replayOutcomeDiverged {
			mismatch = replayOutcomeDiverged
		}
		return finishJUnit(code, adapter.Name(), adapter.path, b.Seed, repeat, []junitTrial{reportTrial}, nil, mismatch)
	})
}

// writeReproReport prints the k/N line and, when some attempts missed, the
// non-matching verdict counts.
func writeReproReport(w io.Writer, hits, attempts int, saved string, counts map[string]int) {
	fmt.Fprintln(w, formatReproStatus(hits, attempts, ""))
	if hits >= attempts {
		return
	}
	names := make([]string, 0, len(counts))
	for name := range counts {
		if name == saved {
			continue
		}
		names = append(names, name)
	}
	if len(names) == 0 {
		return
	}
	sort.Strings(names)
	fmt.Fprint(w, "other verdicts:")
	for _, name := range names {
		label := name
		if label == "" {
			label = "(empty)"
		}
		fmt.Fprintf(w, " %s=%d", label, counts[name])
	}
	fmt.Fprintln(w)
}

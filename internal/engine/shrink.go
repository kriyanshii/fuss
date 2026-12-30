package engine

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
)

// shrinkableFaults is the event list ddmin may delete. The trailing recovery
// heal_all always runs after the window, so it is not a candidate fault.
func shrinkableFaults(events []NemesisEvent) []NemesisEvent {
	var out []NemesisEvent
	for _, ev := range events {
		if ev.Action == "heal_all" && strings.Contains(ev.Details, "recovery") {
			continue
		}
		if ev.Action == "disk_error_clear" || ev.Action == "slow_disk_clear" || ev.Action == "corrupt_read_clear" {
			continue
		}
		out = append(out, ev)
	}
	return out
}

type shrinkObservation struct {
	facts         replayFacts
	dir           string
	unmountFailed bool
	matches       int
	attempts      int
}

type shrinkReport struct {
	before        int
	after         int
	trials        int
	attemptsLimit int
	capped        bool
	kept          []NemesisEvent
	out           string
	reproHits     int
	reproAttempts int
	reproRate     string
	reproMatches  int
	shrinkTries   int
}

// shrinkCall is one sequential replay of a candidate schedule.
// Seed is the bundle seed for every attempt. Dir is a fresh temporary
// directory for this attempt only.
type shrinkCall struct {
	Seed    int64
	Dir     string
	Attempt int
	Limit   int
}

type shrinkRunner func([]NemesisEvent, shrinkCall) (string, shrinkObservation, error)

// errShrinkStepCap stops ddmin once maxSteps candidate replays have run.
var errShrinkStepCap = errors.New("shrink step cap")

// errShrinkNoRepro reports that the original schedule failed to reproduce the saved verdict.
var errShrinkNoRepro = errors.New("original schedule did not reproduce")

type shrinkInput struct {
	out          string
	scenarioPath string
	binaryPath   string
	targetName   string
	seed         int64
	verdict      string
	reason       string
	label        string
	minMatches   int
	faults       []NemesisEvent
	noKill       bool
	// maxSteps caps candidate replays. 0 means no cap. A hit keeps the
	// smallest reproducing subset found so far.
	maxSteps int
	ctx      context.Context
}

func loadNemesisEvents(dir string) ([]NemesisEvent, error) {
	b, err := os.ReadFile(filepath.Join(dir, "nemesis_events.json"))
	if err != nil {
		return nil, fmt.Errorf("nemesis_events.json: %w", err)
	}
	var events []NemesisEvent
	if err := json.Unmarshal(b, &events); err != nil {
		return nil, fmt.Errorf("nemesis_events.json: %w", err)
	}
	for i, ev := range events {
		if ev.TimestampNS < 0 {
			return nil, fmt.Errorf("nemesis_events.json: event %d has negative timestamp_ns %d", i, ev.TimestampNS)
		}
		if ev.Action == "run_command" {
			switch ev.Phase {
			case "", "inject":
				if len(ev.Cmd) == 0 || strings.TrimSpace(ev.Cmd[0]) == "" {
					return nil, fmt.Errorf("nemesis_events.json: event %d run_command has empty cmd", i)
				}
			case "heal":
				if len(ev.HealCmd) == 0 || strings.TrimSpace(ev.HealCmd[0]) == "" {
					return nil, fmt.Errorf("nemesis_events.json: event %d run_command heal has empty heal_cmd", i)
				}
			default:
				return nil, fmt.Errorf("nemesis_events.json: event %d run_command has unknown phase %q", i, ev.Phase)
			}
		}
	}
	return events, nil
}

func resolveShrinkOut(dir, out string) (string, error) {
	cleanDir := filepath.Clean(dir)
	if out == "" {
		out = cleanDir + "-shrunk"
	}
	absDir, err := filepath.Abs(cleanDir)
	if err != nil {
		return "", fmt.Errorf("shrink bundle: %w", err)
	}
	absOut, err := filepath.Abs(out)
	if err != nil {
		return "", fmt.Errorf("shrink bundle: %w", err)
	}
	if absOut == absDir {
		return "", fmt.Errorf("shrink bundle: output %q is the input bundle; refusing to overwrite it", out)
	}
	if dirInfo, err := os.Stat(absDir); err == nil {
		if outInfo, err := os.Stat(absOut); err == nil && os.SameFile(dirInfo, outInfo) {
			return "", fmt.Errorf("shrink bundle: output %q is the input bundle; refusing to overwrite it", out)
		}
	}
	if canonicalPath(absOut) == canonicalPath(absDir) {
		return "", fmt.Errorf("shrink bundle: output %q is the input bundle; refusing to overwrite it", out)
	}
	return out, nil
}

// canonicalPath resolves symlinks in path, walking up to the deepest existing
// ancestor when path itself does not exist yet.
func canonicalPath(path string) string {
	cur := filepath.Clean(path)
	var tail []string
	for {
		if resolved, err := filepath.EvalSymlinks(cur); err == nil {
			for i := len(tail) - 1; i >= 0; i-- {
				resolved = filepath.Join(resolved, tail[i])
			}
			return filepath.Clean(resolved)
		}
		parent := filepath.Dir(cur)
		if parent == cur {
			return filepath.Clean(path)
		}
		tail = append(tail, filepath.Base(cur))
		cur = parent
	}
}

func shrinkSavedBundle(dir, out, targetFlag string, attempts, maxSteps int, json bool, repeat, minMatches int) int {
	if attempts < 1 {
		fatal(fmt.Errorf("-shrink-attempts must be at least 1"))
	}
	if _, err := requiredShrinkMatches(minMatches, attempts); err != nil {
		fatal(fmt.Errorf("min-matches %s", err))
	}
	if repeat < 1 {
		repeat = attempts
	}
	if maxSteps < 0 {
		fatal(fmt.Errorf("-max-steps must be nonnegative"))
	}
	var err error
	out, err = resolveShrinkOut(dir, out)
	if err != nil {
		fatal(err)
	}
	dir = filepath.Clean(dir)
	b, err := openReplayBundle(dir)
	if err != nil {
		fatal(err)
	}
	if b.Verdict == "" || b.Verdict == "PASS" {
		fatal(fmt.Errorf("shrink bundle: verdict %q is not a failure", b.Verdict))
	}
	scenario := filepath.Join(dir, "scenario.yaml")
	adapter, err := LoadYAMLTarget(scenario)
	if err != nil {
		fatal(err)
	}
	var events []NemesisEvent
	if adapter.nemesisActive() || !b.Minimized {
		events, err = loadNemesisEvents(dir)
		if err != nil {
			fmt.Fprintf(os.Stderr, "fuss: shrink bundle: %v\n", err)
			return exitSetup
		}
	}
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
	jsonOut = json
	in := shrinkInput{
		out:          out,
		scenarioPath: scenario,
		binaryPath:   bin,
		targetName:   b.Target.Name,
		seed:         b.Seed,
		verdict:      b.Verdict,
		reason:       b.CheckReason,
		label:        b.Label,
		minMatches:   minMatches,
		faults:       shrinkableFaults(events),
		noKill:       b.NoKill,
		maxSteps:     maxSteps,
	}
	if in.targetName == "" {
		in.targetName = adapter.Name()
	}
	return withShrinkSignals(func(ctx context.Context) int {
		in.ctx = ctx
		rep, err := executeShrink(in, attempts, func(events []NemesisEvent, call shrinkCall) (string, shrinkObservation, error) {
			return adapter.runShrinkTrial(ctx, call.Seed, bin, !b.NoKill, events)
		})
		if err != nil {
			if ctx.Err() == nil {
				fmt.Fprintf(os.Stderr, "fuss: shrink: %s\n", err)
			}
			if errors.Is(err, errShrinkNoRepro) {
				return exitFail
			}
			return exitSetup
		}
		hits, err := verifyShrinkRepro(ctx, adapter, bin, b, rep.kept, repeat)
		if err != nil {
			if ctx.Err() == nil {
				fmt.Fprintf(os.Stderr, "fuss: shrink: %s\n", err)
			}
			return exitSetup
		}
		if err := annotateTriageRepro(rep.out, hits, repeat); err != nil {
			fmt.Fprintf(os.Stderr, "fuss: shrink: %s\n", err)
			return exitSetup
		}
		rep.reproHits = hits
		rep.reproAttempts = repeat
		rep.reproRate = reproRate(hits, repeat)
		printShrinkReport(rep)
		if hits == 0 {
			return exitFail
		}
		return exitPass
	})
}

// verifyShrinkRepro replays the minimal schedule repeat times and counts
// attempts whose verdict and check reason still match the saved bundle.
// It does not write into the input bundle.
func verifyShrinkRepro(ctx context.Context, adapter *YAMLAdapter, bin string, b *replayBundle, events []NemesisEvent, repeat int) (int, error) {
	hits := 0
	for attempt := 1; attempt <= repeat; attempt++ {
		if err := ctx.Err(); err != nil {
			return hits, err
		}
		verdict, obs, err := adapter.runShrinkTrial(ctx, b.Seed, bin, !b.NoKill, append([]NemesisEvent(nil), events...))
		dropShrinkDir(obs)
		if err != nil {
			return hits, err
		}
		if obs.facts.Verdict == "" {
			obs.facts.Verdict = verdict
		}
		if shrinkSignatureMatched(b.Verdict, b.CheckReason, b.Label, obs.facts) {
			hits++
		}
	}
	return hits, nil
}

func autoShrinkTrial(ctx context.Context, y *YAMLAdapter, bin string, seed int64, result *adapterTrialResult, attempts, minMatches int, doKill bool) (map[string]any, error) {
	out := filepath.Join(result.dir, "minimized")
	in := shrinkInput{
		out:          out,
		scenarioPath: y.path,
		binaryPath:   bin,
		targetName:   y.Name(),
		seed:         seed,
		verdict:      result.verdict,
		reason:       result.reason,
		label:        result.phase,
		minMatches:   minMatches,
		faults:       shrinkableFaults(result.nemesis),
		noKill:       !doKill,
		ctx:          ctx,
	}
	rep, err := executeShrink(in, attempts, func(events []NemesisEvent, call shrinkCall) (string, shrinkObservation, error) {
		return y.runShrinkTrial(ctx, call.Seed, bin, doKill, events)
	})
	if err != nil {
		return nil, err
	}
	quote := func(s string) string { return "'" + strings.ReplaceAll(s, "'", "'\\''") + "'" }
	return map[string]any{
		"seed":    seed,
		"bundle":  rep.out,
		"command": "fuss -replay-bundle " + quote(rep.out) + " -target " + quote(bin),
		"before":  rep.before,
		"after":   rep.after,
		"trials":  rep.trials,
	}, nil
}

func (y *YAMLAdapter) runShrinkTrial(ctx context.Context, seed int64, bin string, doKill bool, events []NemesisEvent) (string, shrinkObservation, error) {
	candidate := *y
	cp := append([]NemesisEvent(nil), events...)
	candidate.replaySchedule = &cp
	result, err := runAdapterTrialContext(ctx, &candidate, seed, bin, doKill)
	if err != nil {
		return "", shrinkObservation{}, err
	}
	facts := collectReplayFacts(result, bin)
	facts.NoKill = !doKill
	return result.verdict, shrinkObservation{
		facts:         facts,
		dir:           result.dir,
		unmountFailed: result.unmountFailed,
	}, nil
}

func executeShrink(in shrinkInput, attempts int, run shrinkRunner) (shrinkReport, error) {
	if attempts < 1 {
		return shrinkReport{}, fmt.Errorf("-attempts must be at least 1")
	}
	ctx := in.ctx
	if ctx == nil {
		ctx = context.Background()
	}
	in.ctx = ctx
	kept, obs, trials, capped, err := shrinkEventsInput(in, attempts, run)
	defer dropShrinkDir(obs)
	if err != nil {
		return shrinkReport{}, err
	}
	obs.facts.Minimized = true
	obs.facts.NoKill = in.noKill
	if obs.facts.FailureSummary == "" && obs.facts.Verdict != "" && obs.facts.Verdict != "PASS" {
		obs.facts.FailureSummary = obs.facts.Verdict + "\n"
	}
	if err := writeReplayBundle(in.out, in.scenarioPath, in.binaryPath, in.targetName, in.seed, obs.facts); err != nil {
		return shrinkReport{}, err
	}
	if err := annotateBundleRepro(in.out, obs.matches, obs.attempts); err != nil {
		return shrinkReport{}, err
	}
	if obs.dir != "" {
		if err := copyTrialLogs(in.out, obs.dir, obs.facts.Topology); err != nil {
			return shrinkReport{}, err
		}
	}
	return shrinkReport{
		before:        len(in.faults),
		after:         len(kept),
		trials:        trials,
		attemptsLimit: attempts,
		capped:        capped,
		kept:          kept,
		out:           in.out,
		reproMatches:  obs.matches,
		shrinkTries:   obs.attempts,
	}, nil
}

func shrinkEventsInput(in shrinkInput, attempts int, run shrinkRunner) ([]NemesisEvent, shrinkObservation, int, bool, error) {
	faults := in.faults
	seed := in.seed
	maxSteps := in.maxSteps
	ctx := in.ctx
	verdict := in.verdict
	var steps int
	limited := func(events []NemesisEvent, call shrinkCall) (string, shrinkObservation, error) {
		if maxSteps > 0 && steps >= maxSteps {
			return "", shrinkObservation{}, errShrinkStepCap
		}
		steps++
		return run(events, call)
	}
	ok, best, trials, err := shrinkTry(faults, seed, attempts, in, ctx, limited)
	if err != nil {
		dropShrinkDir(best)
		if errors.Is(err, errShrinkStepCap) {
			return nil, shrinkObservation{}, trials, true, fmt.Errorf("%w %s within %d steps", errShrinkNoRepro, verdict, maxSteps)
		}
		return nil, shrinkObservation{}, trials, false, err
	}
	if !ok {
		dropShrinkDir(best)
		return nil, shrinkObservation{}, trials, false, fmt.Errorf("%w %s in %d attempts", errShrinkNoRepro, verdict, attempts)
	}
	current := atomicFaultUnits(faults)
	gran := 2
	for len(current) >= 2 {
		parts := gran
		if parts > len(current) {
			parts = len(current)
		}
		chunks := splitUnits(current, parts)
		accepted := false
		for i := range chunks {
			ok, got, n, err := shrinkTry(flattenUnits(concatUnits(chunks, i)), seed, attempts, in, ctx, limited)
			trials += n
			if errors.Is(err, errShrinkStepCap) {
				dropShrinkDir(got)
				return flattenUnits(current), best, trials, true, nil
			}
			if err != nil {
				dropShrinkDir(best)
				dropShrinkDir(got)
				return nil, shrinkObservation{}, trials, false, err
			}
			if !ok {
				dropShrinkDir(got)
				continue
			}
			dropShrinkDir(best)
			current = concatUnits(chunks, i)
			best = got
			if gran > 2 {
				gran--
			}
			accepted = true
			break
		}
		if accepted {
			continue
		}
		if parts >= len(current) {
			break
		}
		gran *= 2
	}
	if len(current) == 1 {
		ok, got, n, err := shrinkTry(nil, seed, attempts, in, ctx, limited)
		trials += n
		if errors.Is(err, errShrinkStepCap) {
			dropShrinkDir(got)
			return flattenUnits(current), best, trials, true, nil
		}
		if err != nil {
			dropShrinkDir(best)
			dropShrinkDir(got)
			return nil, shrinkObservation{}, trials, false, err
		}
		if ok {
			dropShrinkDir(best)
			current = nil
			best = got
		} else {
			dropShrinkDir(got)
		}
	}
	return flattenUnits(current), best, trials, false, nil
}

// shrinkTry replays one schedule sequentially. The seed never changes.
// Each attempt gets a new temporary directory, removed when that attempt
// is not the reproduction that is kept.
//
// Stopping rules, in order:
//   - divergent non-PASS signature: reject immediately
//   - PASS miss: continue unless the required match count is unreachable
//   - required matches reached: accept
//   - runner error: abort, do not start another attempt
//   - canceled context: abort before the next attempt
func shrinkTry(events []NemesisEvent, seed int64, attempts int, in shrinkInput, ctx context.Context, run shrinkRunner) (bool, shrinkObservation, int, error) {
	need, err := requiredShrinkMatches(in.minMatches, attempts)
	if err != nil {
		return false, shrinkObservation{}, 0, err
	}
	var kept shrinkObservation
	ran := 0
	matches := 0
	for attempt := 1; attempt <= attempts; attempt++ {
		if err := ctx.Err(); err != nil {
			dropShrinkDir(kept)
			return false, shrinkObservation{}, ran, err
		}
		dir, err := os.MkdirTemp("", "fuss-shrink-attempt-")
		if err != nil {
			dropShrinkDir(kept)
			return false, shrinkObservation{}, ran, err
		}
		got, obs, err := run(append([]NemesisEvent(nil), events...), shrinkCall{
			Seed:    seed,
			Dir:     dir,
			Attempt: attempt,
			Limit:   attempts,
		})
		obs = adoptAttemptDir(dir, obs)
		if errors.Is(err, errShrinkStepCap) {
			dropShrinkDir(obs)
			dropShrinkDir(kept)
			return false, shrinkObservation{}, ran, err
		}
		ran++
		if err != nil {
			dropShrinkDir(obs)
			dropShrinkDir(kept)
			return false, shrinkObservation{}, ran, err
		}
		if obs.facts.Verdict == "" {
			obs.facts.Verdict = got
		}
		if shrinkSignatureDiverged(in.verdict, in.reason, in.label, obs.facts) {
			dropShrinkDir(obs)
			dropShrinkDir(kept)
			return false, shrinkObservation{}, ran, nil
		}
		if shrinkSignatureMatched(in.verdict, in.reason, in.label, obs.facts) {
			matches++
			fmt.Fprintf(os.Stderr, "fuss: reproduced on attempt %d/%d\n", attempt, attempts)
			dropShrinkDir(kept)
			kept = obs
		} else {
			dropShrinkDir(obs)
		}
		if err := ctx.Err(); err != nil {
			dropShrinkDir(kept)
			return false, shrinkObservation{}, ran, err
		}
		remaining := attempts - attempt
		if matches+remaining < need {
			dropShrinkDir(kept)
			return false, shrinkObservation{}, ran, nil
		}
	}
	if matches < need {
		dropShrinkDir(kept)
		return false, shrinkObservation{}, ran, nil
	}
	kept.matches = matches
	kept.attempts = attempts
	return true, kept, ran, nil
}

// adoptAttemptDir keeps dir when the runner did not choose its own trial
// directory, and removes dir when the runner did.
func adoptAttemptDir(dir string, obs shrinkObservation) shrinkObservation {
	if dir == "" {
		return obs
	}
	if obs.dir == "" {
		obs.dir = dir
		return obs
	}
	if obs.dir != dir {
		os.RemoveAll(dir)
	}
	return obs
}

// withShrinkSignals cancels the shrink on SIGINT or SIGTERM and returns
// 128+sig (130 / 143), matching live multi-seed runs. Setup failures stay exit 2.
func withShrinkSignals(run func(context.Context) int) int {
	return withTrialSignals(run)
}

func dropShrinkDir(obs shrinkObservation) {
	if obs.dir != "" && !obs.unmountFailed {
		os.RemoveAll(obs.dir)
	}
}

// atomicFaultUnits groups a run_command inject with its paired heal so
// ddmin drops or keeps both. Every other event stays its own unit, in order.
func atomicFaultUnits(events []NemesisEvent) [][]NemesisEvent {
	var units [][]NemesisEvent
	wait := map[string][]int{}
	for _, ev := range events {
		if ev.Action != "run_command" {
			units = append(units, []NemesisEvent{ev})
			continue
		}
		key := ev.Pair
		if key == "" {
			key = ev.Name + "\x00" + ev.TargetNodeID
		}
		if ev.Phase == "heal" {
			if q := wait[key]; len(q) > 0 {
				idx := q[0]
				units[idx] = append(units[idx], ev)
				wait[key] = q[1:]
				continue
			}
		}
		units = append(units, []NemesisEvent{ev})
		if ev.Phase == "inject" && len(ev.HealCmd) > 0 {
			wait[key] = append(wait[key], len(units)-1)
		}
	}
	return units
}

func flattenUnits(units [][]NemesisEvent) []NemesisEvent {
	var out []NemesisEvent
	for _, unit := range units {
		out = append(out, unit...)
	}
	return out
}

func splitUnits(units [][]NemesisEvent, parts int) [][][]NemesisEvent {
	if parts < 1 {
		parts = 1
	}
	if parts > len(units) {
		parts = len(units)
	}
	n := len(units)
	base := n / parts
	extra := n % parts
	out := make([][][]NemesisEvent, 0, parts)
	i := 0
	for p := 0; p < parts; p++ {
		sz := base
		if p < extra {
			sz++
		}
		if sz == 0 {
			continue
		}
		out = append(out, units[i:i+sz])
		i += sz
	}
	return out
}

func concatUnits(chunks [][][]NemesisEvent, skip int) [][]NemesisEvent {
	var out [][]NemesisEvent
	for i, chunk := range chunks {
		if i == skip {
			continue
		}
		out = append(out, chunk...)
	}
	return out
}

func splitFaults(events []NemesisEvent, parts int) [][]NemesisEvent {
	if parts < 1 {
		parts = 1
	}
	if parts > len(events) {
		parts = len(events)
	}
	n := len(events)
	base := n / parts
	extra := n % parts
	out := make([][]NemesisEvent, 0, parts)
	i := 0
	for p := 0; p < parts; p++ {
		sz := base
		if p < extra {
			sz++
		}
		if sz == 0 {
			continue
		}
		out = append(out, events[i:i+sz])
		i += sz
	}
	return out
}

func concatExcept(chunks [][]NemesisEvent, skip int) []NemesisEvent {
	var out []NemesisEvent
	for i, chunk := range chunks {
		if i == skip {
			continue
		}
		out = append(out, chunk...)
	}
	return out
}

func printShrinkReport(rep shrinkReport) {
	say("shrunk %d faults -> %d faults in %d trials\n", rep.before, rep.after, rep.trials)
	say("attempts_limit=%d trials_run=%d\n", rep.attemptsLimit, rep.trials)
	lines := make([]string, len(rep.kept))
	for i, ev := range rep.kept {
		lines[i] = formatShrinkEvent(ev)
		say("  %s\n", lines[i])
	}
	say("wrote %s\n", rep.out)
	if rep.shrinkTries > 0 {
		say("repro_matches=%d repro_attempts=%d\n", rep.reproMatches, rep.shrinkTries)
	}
	if rep.reproAttempts > 0 {
		say("reproduced %s\n", rep.reproRate)
	}
	if rep.capped {
		say("stopped at -max-steps with the smallest reproducing schedule found so far\n")
	}
	rec := map[string]any{
		"type":           "shrink",
		"before":         rep.before,
		"after":          rep.after,
		"trials":         rep.trials,
		"attempts_limit": rep.attemptsLimit,
		"trials_run":     rep.trials,
		"capped":         rep.capped,
		"out":            rep.out,
		"events":         lines,
	}
	if rep.shrinkTries > 0 {
		rec["repro_matches"] = rep.reproMatches
	}
	if rep.reproAttempts > 0 {
		rec["repro_hits"] = rep.reproHits
		rec["repro_attempts"] = rep.reproAttempts
		rec["repro_rate"] = rep.reproRate
	} else if rep.shrinkTries > 0 {
		rec["repro_attempts"] = rep.shrinkTries
	}
	emit(rec)
}

func formatShrinkEvent(ev NemesisEvent) string {
	return fmt.Sprintf("%s targets=%s mode=%s direction=%s flow=%s",
		ev.Action, strings.Join(ev.Targets, ","), ev.Mode, ev.Direction, ev.Flow)
}

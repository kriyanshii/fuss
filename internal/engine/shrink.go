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
		out = append(out, ev)
	}
	return out
}

type shrinkObservation struct {
	facts         replayFacts
	dir           string
	unmountFailed bool
}

type shrinkReport struct {
	before int
	after  int
	trials int
	capped bool
	kept   []NemesisEvent
	out    string
}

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
	faults       []NemesisEvent
	noKill       bool
	// maxSteps caps candidate replays. 0 means no cap. A hit keeps the
	// smallest reproducing subset found so far.
	maxSteps int
}

func loadNemesisEvents(dir string) ([]NemesisEvent, error) {
	b, err := os.ReadFile(filepath.Join(dir, "nemesis_events.json"))
	if err != nil {
		return nil, fmt.Errorf("shrink bundle: nemesis_events.json: %w", err)
	}
	var events []NemesisEvent
	if err := json.Unmarshal(b, &events); err != nil {
		return nil, fmt.Errorf("shrink bundle: nemesis_events.json: %w", err)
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

func shrinkSavedBundle(dir, out, targetFlag string, attempts, maxSteps int, json bool) int {
	if attempts < 1 {
		fatal(fmt.Errorf("-shrink-attempts must be at least 1"))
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
			fmt.Fprintln(os.Stderr, "fuss:", err)
			return exitSetup
		}
	}
	if err := adapter.checkCrashFSSupport(); err != nil {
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
		faults:       shrinkableFaults(events),
		noKill:       b.NoKill,
		maxSteps:     maxSteps,
	}
	if in.targetName == "" {
		in.targetName = adapter.Name()
	}
	return withTrialSignals(func(ctx context.Context) int {
		rep, err := executeShrink(in, attempts, func(events []NemesisEvent) (string, shrinkObservation, error) {
			verdict, obs, err := adapter.runShrinkTrial(ctx, b.Seed, bin, !b.NoKill, events)
			if b.CheckReason != "" && obs.facts.CheckReason != b.CheckReason {
				verdict = ""
			}
			return verdict, obs, err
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
		printShrinkReport(rep)
		return exitPass
	})
}

func autoShrinkTrial(ctx context.Context, y *YAMLAdapter, bin string, seed int64, result *adapterTrialResult, attempts int, doKill bool) (map[string]any, error) {
	out := filepath.Join(result.dir, "minimized")
	in := shrinkInput{
		out:          out,
		scenarioPath: y.path,
		binaryPath:   bin,
		targetName:   y.Name(),
		seed:         seed,
		verdict:      result.verdict,
		faults:       shrinkableFaults(result.nemesis),
		noKill:       !doKill,
	}
	rep, err := executeShrink(in, attempts, func(events []NemesisEvent) (string, shrinkObservation, error) {
		verdict, obs, err := y.runShrinkTrial(ctx, seed, bin, doKill, events)
		if obs.facts.CheckReason != result.reason {
			verdict = ""
		}
		return verdict, obs, err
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
	return result.verdict, shrinkObservation{
		facts:         collectReplayFacts(result, bin),
		dir:           result.dir,
		unmountFailed: result.unmountFailed,
	}, nil
}

func executeShrink(in shrinkInput, attempts int, run func([]NemesisEvent) (string, shrinkObservation, error)) (shrinkReport, error) {
	kept, obs, trials, capped, err := shrinkEvents(in.faults, attempts, in.maxSteps, in.verdict, run)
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
	if obs.dir != "" {
		if err := copyTrialLog(in.out, obs.dir); err != nil {
			return shrinkReport{}, err
		}
	}
	return shrinkReport{before: len(in.faults), after: len(kept), trials: trials, capped: capped, kept: kept, out: in.out}, nil
}

func shrinkEvents(faults []NemesisEvent, attempts, maxSteps int, verdict string, run func([]NemesisEvent) (string, shrinkObservation, error)) ([]NemesisEvent, shrinkObservation, int, bool, error) {
	var steps int
	limited := func(events []NemesisEvent) (string, shrinkObservation, error) {
		if maxSteps > 0 && steps >= maxSteps {
			return "", shrinkObservation{}, errShrinkStepCap
		}
		steps++
		return run(events)
	}
	ok, best, trials, err := shrinkTry(faults, attempts, verdict, limited)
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
			ok, got, n, err := shrinkTry(flattenUnits(concatUnits(chunks, i)), attempts, verdict, limited)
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
		ok, got, n, err := shrinkTry(nil, attempts, verdict, limited)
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

func shrinkTry(events []NemesisEvent, attempts int, verdict string, run func([]NemesisEvent) (string, shrinkObservation, error)) (bool, shrinkObservation, int, error) {
	var last shrinkObservation
	ran := 0
	var runErr error
	for i := 0; i < attempts; i++ {
		got, obs, err := run(append([]NemesisEvent(nil), events...))
		if errors.Is(err, errShrinkStepCap) {
			dropShrinkDir(obs)
			return false, last, ran, err
		}
		ran++
		if err != nil {
			dropShrinkDir(obs)
			if errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
				return false, last, ran, err
			}
			runErr = err
			continue
		}
		if got == verdict {
			dropShrinkDir(last)
			return true, obs, ran, nil
		}
		dropShrinkDir(last)
		last = obs
	}
	if runErr != nil && last.facts.Verdict == "" && last.dir == "" {
		return false, last, ran, runErr
	}
	return false, last, ran, nil
}

func dropShrinkDir(obs shrinkObservation) {
	if obs.dir != "" && !obs.unmountFailed {
		os.RemoveAll(obs.dir)
	}
}

// atomicFaultUnits groups a run_command inject with its paired heal so
// ddmin drops or keeps both. Every other event stays its own unit, in order.
// An inject whose heal was never recorded stays one unit and is not an error.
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
	lines := make([]string, len(rep.kept))
	for i, ev := range rep.kept {
		lines[i] = formatShrinkEvent(ev)
		say("  %s\n", lines[i])
	}
	say("wrote %s\n", rep.out)
	if rep.capped {
		say("stopped at -max-steps with the smallest reproducing schedule found so far\n")
	}
	emit(map[string]any{
		"type":   "shrink",
		"before": rep.before,
		"after":  rep.after,
		"trials": rep.trials,
		"capped": rep.capped,
		"out":    rep.out,
		"events": lines,
	})
}

func formatShrinkEvent(ev NemesisEvent) string {
	return fmt.Sprintf("%s targets=%s mode=%s direction=%s flow=%s",
		ev.Action, strings.Join(ev.Targets, ","), ev.Mode, ev.Direction, ev.Flow)
}

package main

import (
	"flag"
	"fmt"
	"maps"
	"math/rand"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strings"
	"syscall"
	"time"

	"github.com/kriyanshii/fuss/history"
)

// stepTimeout is about 5x the slowest calibrated run (2.55s).
// settleTimeout is 3x procStale; repair was measured at ~4s with procStale=5s.
// Change them when the measurement changes, never to make a STUCK or ZOMBIE go away.
const (
	stepTimeout   = 13 * time.Second
	settleTimeout = 3 * procStale
)

// Exit codes.
const (
	exitPass          = 0
	exitFail          = 1
	exitSetup         = 2 // the environment, not Dagu, is broken
	exitControlBroken = 3 // Fuss cannot be trusted here; no seeds were run
)

func main() {
	// New adapter flag for selecting target
	adapterName := flag.String("adapter", "", `target adapter: "dagu" (default), "rqlite", "fake", or examples/<name>/<name>.yaml`)
	targetConfig := flag.String("target-config", "", "path to a YAML target config")
	saveBundle := flag.String("save-bundle", "", "after one seed, write a replay bundle (scenario, revision, checksum, ack, cut, read) to this directory")
	saveFailedBundle := flag.String("save-failed-bundle", "", "for each non-PASS seed, write a replay bundle under <dir>/seed-<seed>/")
	exportEDN := flag.String("export-edn", "", "after one seed, write a Jepsen history.edn for the trial")
	replayBundlePath := flag.String("replay-bundle", "", "replay a saved bundle and print the acknowledgement, applied partition, and read")

	seed := flag.Int64("seed", 1, "first seed; the same seed replays the same run")
	n := flag.Int("n", 1, "number of seeds to run, starting at -seed")
	doKill := flag.Bool("kill", true, "kill Dagu after the seeded delay; false runs to completion for calibration")
	killAt := flag.String("kill-at", "delay", `"delay": seeded delay from start; "end": seeded 0-90ms offset after the end line; "stratified": seeded label, then offset after its opening event; "queued" (-dag=human): when Dagu's status file shows Queued`)
	shape := flag.String("dag", dagOne, `DAG shape: "one" (step a), "two" (a then b), or "human" (kill human-task complete); "one" keeps earlier seeds replayable`)
	jsonFlag := flag.Bool("json", false, "print one JSON line per trial, control and summary instead of human output")
	target := flag.String("target", "", "path to the target binary to test; empty uses default from PATH")
	replay := flag.Int("replay", 1, "with -dag=human, run each seed this many times; a seed always picks the same kill delay")
	queuedOffset := flag.Int("queued-offset", 0, "with -kill-at=queued, the seed picks a kill 0 to this many ms after Queued is seen; 0 kills at once")
	selfCheck := flag.Bool("self-check", true, "run the zombie control first; if it is broken, no seeds are run")
	control := flag.String("control", "", `"zombie": only the zombie control, a staged stuck Running that Fuss must catch; "stranded": only the STRANDED control, a staged stranded human-task run`)
	measure := flag.Int("measure", 0, "if >0, run this many unkilled runs and print finalize timing; no verdicts")
	measureStatus := flag.Bool("measure-status", true, "with -measure, also poll Dagu's status file (false shows Fuss's observer effect)")
	flag.Parse()

	if err := validateBundleFlags(*saveBundle, *saveFailedBundle, *replayBundlePath, *n); err != nil {
		fatal(err)
	}
	if *replayBundlePath != "" {
		if *targetConfig != "" || *adapterName != "" {
			fatal(fmt.Errorf("-replay-bundle loads the scenario from the bundle"))
		}
		os.Exit(replaySavedBundle(*replayBundlePath, *jsonFlag))
	}
	if *exportEDN != "" && *n != 1 {
		fatal(fmt.Errorf("-export-edn records one seed; -n must be 1"))
	}
	bundleRun.saveDir = *saveBundle
	bundleRun.failedDir = *saveFailedBundle
	exportEDNPath = *exportEDN

	if *targetConfig != "" && *adapterName != "" {
		fatal(fmt.Errorf("-target-config and -adapter cannot be set together"))
	}
	if *targetConfig != "" {
		adapter, err := LoadYAMLTarget(*targetConfig)
		if err != nil {
			fatal(err)
		}
		jsonOut = *jsonFlag
		os.Exit(runAdapter(adapter, *target, *seed, *n, *doKill, *control))
	}
	if *adapterName != "" {
		exampleYAML := filepath.Join("examples", *adapterName, *adapterName+".yaml")
		if _, err := os.Stat(exampleYAML); err == nil {
			adapter, err := LoadYAMLTarget(exampleYAML)
			if err != nil {
				fatal(err)
			}
			jsonOut = *jsonFlag
			os.Exit(runAdapter(adapter, *target, *seed, *n, *doKill, *control))
		}
		os.Exit(runWithAdapter(*adapterName, *target, *seed, *n, *doKill, *jsonFlag, *control, *shape))
	}

	// Printed to stderr so a run never silently uses the wrong binary,
	// while stdout keeps only verdicts.
	bin, source, err := resolveDagu(*target)
	if err != nil {
		fatal(err)
	}
	daguBin = bin
	jsonOut = *jsonFlag
	fmt.Fprintf(os.Stderr, "fuss: dagu = %s (from %s)\n", daguBin, source)

	// The human mode judges by queue items and the record, not by the zombie
	// rule, so it runs its own control instead of the zombie control.
	if *shape == dagHuman {
		if *killAt != killAfterDelay && *killAt != killOnQueued {
			fatal(fmt.Errorf("-dag=human takes -kill-at=delay or -kill-at=queued, not %q", *killAt))
		}
		if *queuedOffset != 0 && *killAt != killOnQueued {
			fatal(fmt.Errorf("-queued-offset needs -kill-at=queued"))
		}
		if *queuedOffset < 0 {
			fatal(fmt.Errorf("-queued-offset must not be negative"))
		}
		os.Exit(runHuman(*seed, *n, *replay, *killAt, time.Duration(*queuedOffset)*time.Millisecond))
	}
	if *replay != 1 || *queuedOffset != 0 {
		fatal(fmt.Errorf("-replay and -queued-offset need -dag=human"))
	}

	if *measure > 0 {
		if jsonOut {
			fatal(fmt.Errorf("-json is not supported with -measure, which prints timing, not verdicts"))
		}
		runMeasure(*seed, *measure, *measureStatus)
		return
	}

	switch *control {
	case "":
	case "zombie":
		if !runZombieControl(*seed) {
			os.Exit(exitControlBroken)
		}
		return
	case "stranded":
		if err := strandedControl(); err != nil {
			sayln("control=stranded BROKEN:", err)
			emit(map[string]any{"type": "control", "name": "stranded", "ok": false, "error": err.Error()})
			os.Exit(exitControlBroken)
		}
		sayln("control=stranded OK (staged stranded run judged STRANDED)")
		emit(map[string]any{"type": "control", "name": "stranded", "ok": true})
		return
	default:
		fatal(fmt.Errorf("unknown -control %q", *control))
	}

	// A broken control means a PASS proves nothing, and whatever broke it
	// (binary, status format, ignored settings) would break every seed too.
	if *selfCheck && !runZombieControl(*seed) {
		sayln("CONTROL BROKEN: Fuss cannot be trusted here; no seeds run")
		os.Exit(exitControlBroken)
	}

	how := killAfterDelay
	switch {
	case !*doKill:
		how = noKill
	case *killAt == "end":
		how = killAfterEnd
	case *killAt == "stratified":
		how = killStratified
	case *killAt != "delay":
		fatal(fmt.Errorf("unknown -kill-at %q", *killAt))
	}
	switch {
	case *shape != dagOne && *shape != dagTwo:
		fatal(fmt.Errorf("unknown -dag %q", *shape))
	case *shape == dagTwo && (how == killAfterEnd || how == killStratified):
		// Those modes aim at the end of step a, which is not the end of a two-step run.
		fatal(fmt.Errorf("-kill-at=%s needs -dag=one", *killAt))
	case *shape == dagTwo:
		sayln("note: -dag=two settles, retries and checks rule 4 after each kill")
	}
	failed := 0
	var phases []string                     // first-seen order, for stable output
	outcomes := map[string]map[string]int{} // phase -> "Run/Step" -> count
	hits := map[string]int{}                // stratified: "target → landed" -> count
	for s := *seed; s < *seed+int64(*n); s++ {
		t := runTrial(s, how, "fuss", *shape)
		st, problems := judge(t)
		var rr retryResult
		if t.shape == dagTwo {
			rr = runRetry(t)
			problems = append(problems, rr.notes...)
			if rr.skipped == nil {
				problems = append(problems, checkRetry(rr.snapshot, rr.final, readRecord(t.record), t.runID, rr.exit)...)
			}
		}
		verdict := "PASS"
		if len(problems) > 0 {
			verdict = "FAIL"
			failed++
		}
		say("seed=%d %s delay=%v phase=%s killed=%v status=%s/%s\n",
			s, verdict, t.delay, t.phase, t.killed, st.Run, st.Step)
		if t.target != "" {
			hits[t.target+" → "+t.phase]++
			if t.target != t.phase {
				say("  MISSED target=%s landed=%s\n", t.target, t.phase)
			}
		}
		if outcomes[t.phase] == nil {
			phases = append(phases, t.phase)
			outcomes[t.phase] = map[string]int{}
		}
		outcomes[t.phase][st.Run+"/"+st.Step]++
		if t.shape == dagTwo {
			printRetry(t, rr)
		}
		// The label comes from Dagu's own file, so this is reported, not judged.
		if (t.phase == "after-save" || t.phase == "after-compact" || t.phase == "after-exit") && st.Run != "Succeeded" {
			say("  ! SURPRISE (not a verdict): Dagu had saved Succeeded before the kill but now reports %s/%s; dir=%s\n", st.Run, st.Step, t.dir)
			verdict = "SURPRISE" // keep the dir
		}
		ev := map[string]any{"delay_ms": ms(t.delay), "killed": t.killed, "run": st.Run, "step": st.Step,
			"steps": st.Steps, "problems": errStrings(problems), "exit": t.exit}
		if t.shape == dagTwo {
			retry := map[string]any{"exit": rr.exit, "snapshot": rr.snapshot.Steps, "final_run": rr.final.Run,
				"final": rr.final.Steps, "notes": errStrings(rr.notes)}
			if rr.skipped != nil {
				retry["skipped"] = rr.skipped.Error()
			}
			ev["retry"] = retry
		}
		emit(map[string]any{"type": "trial", "mode": t.shape + "/" + how, "seed": s, "label": t.phase, "target": t.target,
			"verdict": verdict, "dir": t.dir, "dir_kept": verdict != "PASS", "evidence": ev})
		if verdict == "PASS" {
			os.RemoveAll(t.dir) // a replay recreates it
			continue
		}
		for _, p := range problems {
			sayln("  -", p)
		}
		say("  took=%v exit=%d err=%v dir=%s\n", t.took.Round(time.Millisecond), t.exit, t.waitErr, t.dir)
		say("  record: %q\n", readRecord(t.record))
	}
	sayln("phases at kill:")
	for _, p := range phases {
		total := 0
		for _, c := range outcomes[p] {
			total += c
		}
		say("  %-14s %2d  %v\n", p, total, outcomes[p])
	}
	if len(hits) > 0 {
		sayln("target → landed:")
		for _, k := range slices.Sorted(maps.Keys(hits)) {
			say("  %-30s %2d\n", k, hits[k])
		}
	}
	emit(map[string]any{"type": "summary", "mode": *shape + "/" + how, "seeds": *n, "pass": *n - failed, "outcomes": outcomes, "hits": hits})
	say("%d/%d PASS\n", *n-failed, *n)
	if failed > 0 {
		os.Exit(exitFail)
	}
}

// validateBundleFlags rejects combinations that would write or replay
// more than one bundle shape. -save-bundle stays limited to a single seed.
func validateBundleFlags(save, failed, replay string, n int) error {
	if replay != "" && save != "" {
		return fmt.Errorf("-save-bundle and -replay-bundle cannot be set together")
	}
	if replay != "" && failed != "" {
		return fmt.Errorf("-save-failed-bundle and -replay-bundle cannot be set together")
	}
	if save != "" && failed != "" {
		return fmt.Errorf("-save-failed-bundle and -save-bundle cannot be set together")
	}
	if save != "" && n != 1 {
		return fmt.Errorf("-save-bundle records one seed; -n must be 1")
	}
	return nil
}

func fatal(err error) {
	reapTrackedProcs()
	fmt.Fprintln(os.Stderr, "fuss:", err)
	os.Exit(exitSetup)
}

// runWithAdapter runs trials using the new adapter interface and returns a Fuss exit code.
func runWithAdapter(adapterName, targetFlag string, seed int64, n int, doKill, jsonFlag bool, control, shape string) int {
	// Create the adapter
	var adapter Adapter
	var err error

	switch adapterName {
	case "dagu":
		adapter, err = NewDaguAdapter(shape)
	case "rqlite":
		adapter = NewRqliteAdapter()
	case "fake":
		adapter = NewFakeAdapter()
	default:
		fatal(fmt.Errorf("unknown adapter %q; supported: dagu, rqlite, fake, or examples/<name>/<name>.yaml", adapterName))
	}

	if err != nil {
		fatal(err)
	}
	jsonOut = jsonFlag
	return runAdapter(adapter, targetFlag, seed, n, doKill, control)
}

// runAdapter is the core adapter loop. Tests call it so exit codes can be checked
// without os.Exit. A control that misses a staged broken state returns 3.
func runAdapter(adapter Adapter, targetFlag string, seed int64, n int, doKill bool, control string) int {
	bin, source, err := adapter.ResolveBinary(targetFlag)
	if err != nil {
		fmt.Fprintln(os.Stderr, "fuss:", err)
		return exitSetup
	}
	if adapter.Name() == "dagu" {
		daguBin = bin
	}
	fmt.Fprintf(os.Stderr, "fuss: %s = %s (from %s)\n", adapter.Name(), bin, source)

	// Run specific control if requested
	if control != "" {
		if err := adapter.RunControl(control, seed, bin); err != nil {
			sayln("control="+control+" BROKEN:", err)
			emit(map[string]any{"type": "control", "name": control, "ok": false, "error": err.Error()})
			return exitControlBroken
		}
		sayln("control=" + control + " OK")
		emit(map[string]any{"type": "control", "name": control, "ok": true})
		return exitPass
	}

	// Run all controls before seeds
	for _, ctlName := range adapter.Controls() {
		if err := adapter.RunControl(ctlName, seed, bin); err != nil {
			sayln("CONTROL BROKEN: Fuss cannot be trusted; no seeds run")
			sayln("control="+ctlName+" BROKEN:", err)
			emit(map[string]any{"type": "control", "name": ctlName, "ok": false, "error": err.Error()})
			return exitControlBroken
		}
		sayln("control=" + ctlName + " OK")
		emit(map[string]any{"type": "control", "name": ctlName, "ok": true})
	}

	scenarioPath := ""
	var tallies []propertyTally
	calibration := !doKill
	if y, ok := adapter.(*YAMLAdapter); ok {
		scenarioPath = y.path
		tallies = y.propertyTallies()
	}
	if bundleRun.saveDir != "" && scenarioPath == "" {
		fatal(fmt.Errorf("-save-bundle needs a YAML target"))
	}
	if bundleRun.failedDir != "" && scenarioPath == "" {
		fatal(fmt.Errorf("-save-failed-bundle needs a YAML target"))
	}

	// Run trials
	failed := 0
	acks := 0
	var failedBundles []string
	for s := seed; s < seed+int64(n); s++ {
		result, err := runAdapterTrial(adapter, s, bin, doKill)
		if err != nil {
			fatal(err)
		}
		failedDest := failedBundleSeedDir(bundleRun.failedDir, s, result.verdict)
		var facts replayFacts
		if bundleRun.saveDir != "" || bundleRun.want != nil || exportEDNPath != "" || failedDest != "" {
			facts = collectReplayFacts(result, bin)
			if bundleRun.want != nil {
				got := facts
				bundleRun.got = &got
			}
		}
		if exportEDNPath != "" {
			if err := writeEDNFile(exportEDNPath, facts); err != nil {
				fatal(err)
			}
		}
		acks += result.acks
		observeProperties(tallies, result.properties)
		if result.verdict != "PASS" {
			failed++
		}

		say("seed=%d %s phase=%s killed=%v status=%s delay=%v took=%v\n",
			s, result.verdict, result.phase, result.killed,
			result.status, result.delay.Round(time.Millisecond),
			result.took.Round(time.Millisecond))

		if result.verdict != "PASS" {
			for _, p := range result.problems {
				sayln("  -", p)
			}
			if result.summary != "" {
				text := result.summary
				if !strings.HasSuffix(text, "\n") {
					text += "\n"
				}
				if jsonOut {
					fmt.Fprint(os.Stderr, text)
				} else {
					fmt.Fprint(os.Stdout, text)
				}
			}
			say("  dir=%s\n", result.dir)
		}

		ev := map[string]any{
			"delay_ms": ms(result.delay),
			"killed":   result.killed,
			"status":   result.status,
			"exit":     result.exit,
			"took_ms":  ms(result.took),
			"acks":     result.acks,
		}
		if len(result.topology) > 0 {
			ev["topology"] = result.topology
		}
		if result.isolate != nil {
			ev["isolate"] = result.isolate
		}
		if result.pause != nil {
			ev["pause"] = result.pause
		}
		if result.check != nil {
			ev["check"] = result.check
		}
		emit(map[string]any{
			"type":     "trial",
			"mode":     adapter.Name(),
			"seed":     s,
			"label":    result.phase,
			"verdict":  result.verdict,
			"dir":      result.dir,
			"dir_kept": result.verdict != "PASS",
			"evidence": ev,
		})

		if bundleRun.saveDir != "" {
			if err := missingReplayAck(facts); err != nil {
				fatal(err)
			}
			if err := writeReplayBundle(bundleRun.saveDir, scenarioPath, bin, adapter.Name(), s, facts); err != nil {
				fatal(err)
			}
			// target.log is removed with the trial dir on PASS, so copy it first.
			if err := copyTrialLog(bundleRun.saveDir, result.dir); err != nil {
				fatal(err)
			}
		}
		if failedDest != "" {
			if err := missingReplayAck(facts); err != nil {
				fatal(err)
			}
			if err := writeReplayBundle(failedDest, scenarioPath, bin, adapter.Name(), s, facts); err != nil {
				fatal(err)
			}
			if err := copyTrialLog(failedDest, result.dir); err != nil {
				fatal(err)
			}
			failedBundles = append(failedBundles, failedDest)
		}
		if result.verdict == "PASS" {
			os.RemoveAll(result.dir)
		}
	}

	say("%d/%d PASS\n", n-failed, n)
	if len(tallies) > 0 {
		sayln(formatPropertySummary(tallies, calibration))
	}
	for _, p := range failedBundles {
		sayln("failed bundle:", p)
	}
	summary := map[string]any{
		"type":  "summary",
		"mode":  adapter.Name(),
		"seeds": n,
		"pass":  n - failed,
		"fail":  failed,
		"acks":  acks,
	}
	if props := propertySummaries(tallies, calibration); len(props) > 0 {
		summary["properties"] = props
	}
	if len(failedBundles) > 0 {
		summary["failed_bundles"] = failedBundles
	}
	emit(summary)
	for _, tally := range tallies {
		if _, skipped := tally.passed(calibration); skipped {
			fmt.Fprintf(os.Stderr, "SOMETIMES %s skipped (calibration, -kill=false) hits=%d min_hits=%d trials=%d\n", tally.Name, tally.Hits, tally.minHits(), tally.Trials)
		}
	}
	if unmet := unmetSometimes(tallies, calibration); len(unmet) > 0 {
		for _, u := range unmet {
			fmt.Fprintf(os.Stderr, "UNMET_SOMETIMES %s hits=%d min_hits=%d trials=%d\n", u.Name, u.Hits, u.minHits(), u.Trials)
		}
		return exitFail
	}

	if bundleRun.want != nil {
		printReplayReport(bundleRun.want, bundleRun.got, bundleRun.pinNode)
		if bundleRun.got == nil {
			return exitSetup
		}
		if err := replayMatches(bundleRun.want, *bundleRun.got, bundleRun.pinNode); err != nil {
			fmt.Fprintf(os.Stderr, "replay: %s\n", err)
			return exitFail
		}
		return exitPass
	}

	if failed > 0 {
		return exitFail
	}
	return exitPass
}

type adapterTrialResult struct {
	dir           string
	verdict       string
	phase         string
	killed        bool
	delay         time.Duration
	took          time.Duration
	exit          int
	status        string
	problems      []error
	acks          int
	topology      []map[string]any
	isolate       map[string]any
	pause         map[string]any
	check         map[string]any
	reason        string
	nemesis       []NemesisEvent
	nemesisRan    bool
	history       []history.OpRecord
	hasHistory    bool
	porcupineHTML []byte
	properties    []PropertyOutcome
	summary       string
}

// trialRecord is one -json trial line. reason sits next to verdict.
// Socket details stay under evidence.isolate.unknown_owners.
func trialRecord(mode string, seed int64, result *adapterTrialResult) map[string]any {
	ev := map[string]any{
		"delay_ms": ms(result.delay),
		"killed":   result.killed,
		"status":   result.status,
		"exit":     result.exit,
		"took_ms":  ms(result.took),
		"acks":     result.acks,
	}
	if len(result.topology) > 0 {
		ev["topology"] = result.topology
	}
	if result.isolate != nil {
		ev["isolate"] = result.isolate
	}
	if result.pause != nil {
		ev["pause"] = result.pause
	}
	if result.check != nil {
		ev["check"] = result.check
	}
	rec := map[string]any{
		"type":     "trial",
		"mode":     mode,
		"seed":     seed,
		"label":    result.phase,
		"verdict":  result.verdict,
		"dir":      result.dir,
		"dir_kept": result.verdict != "PASS",
		"evidence": ev,
	}
	if result.reason != "" {
		rec["reason"] = result.reason
	}
	if len(result.properties) > 0 {
		rec["properties"] = result.properties
	}
	return rec
}

// reapStarted stops a topology started by this trial, then kills and reaps cmd.
// WaitBeforeKill can fail after Start. The hold process (sleep for a topology,
// or the target itself) is not on the nemesis process list, so an early return
// has to signal it here or it keeps running.
func reapStarted(adapter Adapter, at AdapterTrial, cmd *exec.Cmd, done <-chan error) {
	if y, ok := adapter.(*YAMLAdapter); ok && at != nil {
		if rt, ok := at.Data()["topology"].(*topologyRuntime); ok {
			y.stopTopology(rt)
		}
	}
	reapCmd(cmd, done)
}

// reapCmd signals cmd and waits until the goroutine blocked in Cmd.Wait returns.
func reapCmd(cmd *exec.Cmd, done <-chan error) {
	if cmd != nil && cmd.Process != nil {
		_ = kill(cmd)
	}
	if done != nil {
		<-done
	}
}

func runAdapterTrial(adapter Adapter, seed int64, binaryPath string, doKill bool) (*adapterTrialResult, error) {
	dir, err := os.MkdirTemp("", fmt.Sprintf("fuss-%s-%d-", adapter.Name(), seed))
	if err != nil {
		return nil, err
	}

	result := &adapterTrialResult{dir: dir, phase: "not-killed"}

	// Initialize trial
	at, err := adapter.Init(seed, dir, binaryPath)
	if err != nil {
		return nil, fmt.Errorf("init: %w", err)
	}

	// Create log
	log, err := os.Create(filepath.Join(dir, "target.log"))
	if err != nil {
		return nil, err
	}
	defer log.Close()

	// Pick delay. YAML may set a window; otherwise 0-3000ms as before.
	// The same generator is the trial RNG. A nemesis schedule draws from it
	// and does not also draw a kill delay (KillWindow returns 0,0).
	rng := rand.New(rand.NewSource(seed))
	if bt, ok := at.(*BaseTrial); ok {
		bt.Data()["rng"] = rng
	}
	minMS, maxMS := 0, 3000
	if w, ok := adapter.(interface{ KillWindow() (int, int) }); ok {
		minMS, maxMS = w.KillWindow()
	}
	span := maxMS - minMS
	if span <= 0 {
		result.delay = time.Duration(minMS) * time.Millisecond
	} else {
		result.delay = time.Duration(minMS+rng.Intn(span)) * time.Millisecond
	}

	// Start target
	start := time.Now()
	cmd, err := adapter.Start(at, log)
	if err != nil {
		return nil, fmt.Errorf("start: %w", err)
	}

	// Wait in background
	done := make(chan error, 1)
	go func() { done <- cmd.Wait() }()
	reaped := false
	defer func() {
		if !reaped {
			reapStarted(adapter, at, cmd, done)
		}
	}()

	fileWaited := false
	if kw, ok := adapter.(KillWaiter); ok {
		waited, handled, werr := kw.WaitBeforeKill(at, seed)
		if werr != nil {
			return nil, fmt.Errorf("wait kill: %w", werr)
		}
		if handled {
			result.delay = waited
			fileWaited = true
		}
	}

	// Apply kill. A topology hold is fuss's own sleep. After a nemesis or
	// file wait, calibration still has to reach CheckNamed, so the sleep
	// is signalled without counting as a killed target.
	if doKill {
		if !fileWaited {
			time.Sleep(result.delay)
		}
		result.phase = determinePhase(at)
		if err := kill(cmd); err == nil {
			result.killed = true
		}
	} else if fileWaited {
		if hold, _ := at.Data()["topology_hold"].(bool); hold && cmd.Process != nil {
			_ = cmd.Process.Signal(syscall.SIGTERM)
		}
	}

	// Wait for completion
	<-done
	reaped = true
	result.took = time.Since(start)
	result.exit = cmd.ProcessState.ExitCode()
	result.killed = diedOfKill(cmd)

	// Get status
	st, _ := adapter.Status(at)
	if st != nil {
		result.status = st.String()
	} else {
		result.status = "unknown"
	}

	// Check
	if nc, ok := adapter.(NamedChecker); ok {
		cr := nc.CheckNamed(at, result.killed, result.phase)
		result.problems = cr.Problems
		result.acks = cr.Evidence
		result.summary = cr.Summary
		result.verdict = verdictFromCheck(cr)
		result.reason = cr.Reason
	} else {
		result.problems = adapter.Check(at, result.killed, result.phase)
		if len(result.problems) > 0 {
			result.verdict = "FAIL"
		} else {
			result.verdict = "PASS"
		}
	}
	if rt, ok := at.Data()["topology"].(*topologyRuntime); ok {
		result.topology = rt.evidence()
		result.isolate = rt.isolateEvidence()
		result.pause = rt.pauseEvidence()
		result.nemesis, result.nemesisRan = rt.nemesisEvents()
	}
	if result.nemesisRan {
		if err := procAudit(); err != nil {
			reapTrackedProcs()
			result.problems = append(result.problems, err)
			if result.verdict == "PASS" {
				result.verdict = "UNKNOWN"
				result.reason = "process_leftover"
			}
		}
	}
	if cv, ok := at.Data()["check_vals"].(map[string]any); ok && len(cv) > 0 {
		result.check = cv
	}
	if props, ok := at.Data()["properties"].([]PropertyOutcome); ok {
		result.properties = append([]PropertyOutcome(nil), props...)
	}
	if bt, ok := at.(*BaseTrial); ok {
		if log, ok := bt.Data()["history"].(*history.Log); ok && log != nil {
			result.history = log.Snapshot()
			result.hasHistory = true
		}
		if html, ok := bt.Data()["porcupine_html"].([]byte); ok && len(html) > 0 {
			result.porcupineHTML = append([]byte(nil), html...)
		}
	}

	return result, nil
}

func determinePhase(at AdapterTrial) string {
	rec := at.RecordContent()
	runID := at.RunID()

	if len(rec) == 0 {
		return "before-start"
	}
	if !strings.Contains(rec, "start") {
		return "before-start"
	}
	if !strings.Contains(rec, "middle") && !strings.Contains(rec, "end") {
		return "in-start"
	}
	if !strings.Contains(rec, "end") {
		return "in-middle"
	}
	if strings.Contains(rec, "end "+runID) || strings.Contains(rec, "end a "+runID) {
		return "after-end"
	}
	return "in-progress"
}

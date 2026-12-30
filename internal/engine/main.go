package engine

import (
	"context"
	"flag"
	"fmt"
	"math/rand"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"syscall"
	"time"

	"github.com/kriyanshii/fuss/history"
)

// stepTimeout is the default ready and op deadline when a YAML scenario
// does not set its own.
const stepTimeout = 13 * time.Second

// Exit codes.
const (
	exitPass          = 0
	exitFail          = 1
	exitSetup         = 2 // the environment, not Dagu, is broken
	exitControlBroken = 3 // Fuss cannot be trusted here; no seeds were run
	exitInconclusive  = 4 // -strict-exit: no correctness failure, at least one inconclusive trial
)

// strictExitModeError rejects -strict-exit outside a live sweep.
const strictExitModeError = "fuss: -strict-exit is only supported for live sweeps (not -replay-bundle, -shrink-bundle, or -self-check)"

// noKnownBugsModeError rejects -no-known-bugs outside a live sweep.
const noKnownBugsModeError = "fuss: -no-known-bugs is only supported for live sweeps (not -replay-bundle, -shrink-bundle, or -self-check)"

// BuildVersion is printed by -version. package main copies the GoReleaser
// ldflags value into it. Local builds and tests keep dev.
var BuildVersion = "dev"

// RootSubcommands names the root words in the unexpected-argument error.
// package main replaces this with cliSubcommands before Main runs. The
// default keeps engine tests aligned when that init has not run.
var RootSubcommands = []string{"init", "explain", "shrink", "faults", "matrix"}

// Main runs the fuss CLI. args are the arguments after the program name.
func Main(args []string) int {
	start := time.Now()
	defer func() {
		junitXMLPath = ""
		junitReplayName = ""
		resetStepSummary()
	}()
	code := mainCLI(args)
	finishStepSummary(code, time.Since(start))
	return code
}

func mainCLI(args []string) int {
	if len(args) > 0 && args[0] == "shrink" {
		return shrinkCommand(args[1:])
	}
	fs := flag.NewFlagSet("fuss", flag.ContinueOnError)
	fs.SetOutput(os.Stderr)
	showVersion := fs.Bool("version", false, "print the build version and exit")
	adapterName := fs.String("adapter", "", `target adapter: "fake" (YAML targets use -target-config)`)
	targetConfig := fs.String("target-config", "", "path to a YAML target config")
	saveBundle := fs.String("save-bundle", "", "after one seed, write a replay bundle (scenario, revision, checksum, ack, cut, read) to this directory")
	saveFailedBundle := fs.String("save-failed-bundle", "", "for each non-PASS seed, write a replay bundle under <dir>/seed-<seed>/")
	exportEDN := fs.String("export-edn", "", "after one seed, write a Jepsen history.edn for the trial")
	replayBundlePath := fs.String("replay-bundle", "", "replay a saved bundle and print the acknowledgement, applied partition, and read")
	repeat := fs.Int("repeat", 1, "replay attempts for -replay-bundle, or the final shrink verification count; values below 1 exit 2")
	replayMinMatches := fs.Int("replay-min-matches", 0, "minimum matching -replay-bundle attempts; 0 keeps the default INTERMITTENT exit 0")
	shrinkBundle := fs.String("shrink-bundle", "", "delta-debug a failure bundle down to the smallest nemesis schedule that still reproduces its verdict")
	shrinkOut := fs.String("shrink-out", "", "directory for the shrunk bundle (default: <shrink-bundle>-shrunk)")
	shrinkAttempts := fs.Int("shrink-attempts", 3, "replays of each candidate schedule before it is rejected")
	shrinkMinMatches := fs.Int("shrink-min-matches", 0, "minimum matching candidate attempts; 0 requires every attempt")

	seed := fs.Int64("seed", 1, "first seed; the same seed replays the same run")
	n := fs.Int("n", 1, "number of seeds to run, starting at -seed")
	jobs := fs.Int("jobs", 1, "maximum number of concurrent seed trials")
	autoShrink := fs.Bool("auto-shrink", false, "shrink the first YAML correctness failure in seed order")
	doKill := fs.Bool("kill", true, "kill the target after the seeded delay; false runs to completion for calibration")
	killAt := fs.String("kill-at", "delay", "accepted for older Dagu invocations; the built-in Dagu adapter has been removed")
	shape := fs.String("dag", "", "accepted for older Dagu invocations; the built-in Dagu adapter has been removed")
	jsonFlag := fs.Bool("json", false, "print one JSON line per trial, control and summary instead of human output")
	strictExit := fs.Bool("strict-exit", false, "exit 4 when every non-PASS trial is inconclusive; a correctness failure still exits 1")
	noKnownBugs := fs.Bool("no-known-bugs", false, "do not match known_bugs; a matching trial stays a correctness failure")
	junitXML := fs.String("junit-xml", "", "write a JUnit XML report to this path; stdout and -json stay unchanged")
	stepSummary := fs.String("step-summary", "", "append a Markdown run summary to this path; empty is a no-op; - writes to stderr")
	regressionsPath := fs.String("regressions", "", "run a pinned-seed regressions manifest after verifying lock_files SHA-256")
	target := fs.String("target", "", "path to the target binary to test; empty uses default from PATH")
	replay := fs.Int("replay", 1, "accepted for older Dagu invocations; the built-in Dagu adapter has been removed")
	queuedOffset := fs.Int("queued-offset", 0, "accepted for older Dagu invocations; the built-in Dagu adapter has been removed")
	selfCheck := fs.Bool("self-check", true, "with no target, run the zombie and stranded harness controls")
	control := fs.String("control", "", `"zombie" or "stranded": run that harness control and exit`)
	measure := fs.Int("measure", 0, "accepted for older Dagu invocations; the built-in Dagu adapter has been removed")
	_ = fs.Bool("measure-status", true, "accepted for older Dagu invocations; the built-in Dagu adapter has been removed")
	if err := fs.Parse(args); err != nil {
		return exitSetup
	}
	if fs.NArg() > 0 {
		fmt.Fprintf(os.Stderr, "fuss: unexpected argument %q (subcommands: %s)\n", fs.Arg(0), strings.Join(RootSubcommands, ", "))
		return exitSetup
	}
	if *repeat < 1 {
		fmt.Fprintln(os.Stderr, "fuss: -repeat must be at least 1")
		return exitSetup
	}
	junitXMLPath = *junitXML
	stepSummaryPath = *stepSummary
	junitReplayName = ""
	if *replayBundlePath != "" {
		junitReplayName = replayJUnitName(*replayBundlePath)
	}
	if visitedFlag(fs, "regressions") {
		var visited []string
		fs.Visit(func(f *flag.Flag) {
			visited = append(visited, f.Name)
		})
		if err := regressionsFlagConflict(visited); err != nil {
			fmt.Fprintf(os.Stderr, "fuss: %s\n", err)
			return exitSetup
		}
		if strings.TrimSpace(*regressionsPath) == "" {
			fmt.Fprintln(os.Stderr, "fuss: -regressions requires a manifest path")
			return exitSetup
		}
		return runRegressions(*regressionsPath, *jsonFlag, *strictExit)
	}
	if visitedFlag(fs, "repeat") && *replayBundlePath == "" && *shrinkBundle == "" {
		fmt.Fprintln(os.Stderr, "fuss: -repeat is only supported with -replay-bundle or -shrink-bundle")
		return exitSetup
	}
	if visitedFlag(fs, "replay-min-matches") && *replayBundlePath == "" {
		fmt.Fprintln(os.Stderr, "fuss: -replay-min-matches is only supported with -replay-bundle")
		return exitSetup
	}
	if *replayBundlePath != "" {
		if err := requiredReplayMinMatches(*replayMinMatches, *repeat); err != nil {
			fmt.Fprintf(os.Stderr, "fuss: -replay-min-matches %s\n", err)
			return exitSetup
		}
	}
	if *showVersion {
		fmt.Println(versionString())
		return exitPass
	}

	if *jobs < 1 || *n < 0 {
		fmt.Fprintln(os.Stderr, "fuss: -jobs must be at least 1 and -n must be nonnegative")
		return exitSetup
	}
	if *autoShrink && (*shrinkBundle != "" || *replayBundlePath != "" || *control != "" || (*targetConfig == "" && *adapterName == "")) {
		fmt.Fprintln(os.Stderr, "fuss: -auto-shrink requires a live YAML trial run")
		return exitSetup
	}
	if *autoShrink && *shrinkAttempts < 1 {
		fmt.Fprintln(os.Stderr, "fuss: -shrink-attempts must be at least 1")
		return exitSetup
	}
	if visitedFlag(fs, "shrink-min-matches") && *shrinkBundle == "" && !*autoShrink {
		fmt.Fprintln(os.Stderr, "fuss: -shrink-min-matches is only supported with -shrink-bundle or -auto-shrink")
		return exitSetup
	}
	if *shrinkBundle != "" || *autoShrink {
		if _, err := requiredShrinkMatches(*shrinkMinMatches, *shrinkAttempts); err != nil {
			fmt.Fprintf(os.Stderr, "fuss: -shrink-min-matches %s\n", err)
			return exitSetup
		}
	}
	if *junitXML != "" {
		if *shrinkBundle != "" || *control != "" || (*replayBundlePath == "" && *targetConfig == "" && *adapterName == "") {
			fmt.Fprintln(os.Stderr, "fuss: -junit-xml is only supported for live sweeps and -replay-bundle (not -shrink-bundle, -self-check, or -control)")
			return exitSetup
		}
		if err := checkJUnitPath(*junitXML); err != nil {
			fmt.Fprintf(os.Stderr, "fuss: %s\n", err)
			return exitSetup
		}
	}
	if *strictExit && *shrinkBundle != "" {
		fmt.Fprintln(os.Stderr, strictExitModeError)
		return exitSetup
	}
	// -repeat=1 keeps the historical rejection. A multi-attempt replay may
	// use -strict-exit so an inconclusive-only miss exits 4.
	if *strictExit && *replayBundlePath != "" && *repeat <= 1 {
		fmt.Fprintln(os.Stderr, strictExitModeError)
		return exitSetup
	}
	if *noKnownBugs && (*replayBundlePath != "" || *shrinkBundle != "") {
		fmt.Fprintln(os.Stderr, noKnownBugsModeError)
		return exitSetup
	}
	options := runOptions{jobs: *jobs, autoShrink: *autoShrink, shrinkAttempts: *shrinkAttempts, shrinkMinMatches: *shrinkMinMatches, strictExit: *strictExit, noKnownBugs: *noKnownBugs}

	if err := validateBundleFlags(*saveBundle, *saveFailedBundle, *replayBundlePath, *shrinkBundle, *n); err != nil {
		fatal(err)
	}
	if *shrinkBundle != "" {
		if *targetConfig != "" || *adapterName != "" {
			fatal(fmt.Errorf("-shrink-bundle loads the scenario from the bundle"))
		}
		verify := *shrinkAttempts
		if visitedFlag(fs, "repeat") {
			verify = *repeat
		}
		return shrinkSavedBundle(*shrinkBundle, *shrinkOut, *target, *shrinkAttempts, 0, *jsonFlag, verify, *shrinkMinMatches)
	}
	if *replayBundlePath != "" {
		if *targetConfig != "" || *adapterName != "" {
			fatal(fmt.Errorf("-replay-bundle loads the scenario from the bundle"))
		}
		noteStepScenario(*replayBundlePath, "replay", *strictExit && *repeat > 1, "", *replayBundlePath)
		return replaySavedBundle(*replayBundlePath, *target, *jsonFlag, *repeat, *strictExit, *replayMinMatches)
	}
	if *exportEDN != "" && *n != 1 {
		fatal(fmt.Errorf("-export-edn records one seed; -n must be 1"))
	}
	bundleRun = bundleCLI{saveDir: *saveBundle, failedDir: *saveFailedBundle}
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
		noteStepScenario(*targetConfig, "sweep", *strictExit, firstNonEmpty(*saveFailedBundle, *saveBundle), "")
		return runAdapter(adapter, *target, *seed, *n, *doKill, *control, options)
	}
	if *adapterName != "" {
		noteStepScenario(*adapterName, "sweep", *strictExit, firstNonEmpty(*saveFailedBundle, *saveBundle), "")
		return runWithAdapter(*adapterName, *target, *seed, *n, *doKill, *jsonFlag, *control, options)
	}

	if *shape != "" || *killAt != "delay" || *replay != 1 || *queuedOffset != 0 || *measure > 0 {
		fatal(fmt.Errorf("the built-in Dagu adapter was removed; use -target-config=examples/dagu/human.yaml"))
	}
	jsonOut = *jsonFlag
	names := []string{"zombie", "stranded"}
	switch *control {
	case "":
		if !*selfCheck {
			fatal(fmt.Errorf("no target: pass -target-config or -adapter"))
		}
		if *strictExit {
			fmt.Fprintln(os.Stderr, strictExitModeError)
			return exitSetup
		}
		if *noKnownBugs {
			fmt.Fprintln(os.Stderr, noKnownBugsModeError)
			return exitSetup
		}
	case "zombie", "stranded":
		names = []string{*control}
	default:
		fatal(fmt.Errorf("unknown -control %q", *control))
	}
	noteStepScenario("self-check", "sweep", false, "", "")
	return runHarnessControls(*seed, names)
}

func firstNonEmpty(values ...string) string {
	for _, v := range values {
		if v != "" {
			return v
		}
	}
	return ""
}

// shrinkCommand runs `fuss shrink <bundle-dir>`. Each schedule is replayed
// sequentially up to -attempts times, reusing the bundle seed.
func shrinkCommand(args []string) int {
	fs, out, attempts, maxSteps, repeat, minMatches, jsonFlag := newShrinkCommandFlags()
	if err := fs.Parse(reorderShrinkArgs(args)); err != nil {
		return exitSetup
	}
	repeatN := *attempts
	if visitedFlag(fs, "repeat") {
		if *repeat < 1 {
			fmt.Fprintln(os.Stderr, "fuss: -repeat must be at least 1")
			return exitSetup
		}
		repeatN = *repeat
	}
	if *attempts < 1 {
		fmt.Fprintln(os.Stderr, "fuss: -attempts must be at least 1")
		return exitSetup
	}
	if _, err := requiredShrinkMatches(*minMatches, *attempts); err != nil {
		fmt.Fprintf(os.Stderr, "fuss: -min-matches %s\n", err)
		return exitSetup
	}
	if fs.NArg() != 1 {
		fmt.Fprintln(os.Stderr, "fuss: usage: fuss shrink <bundle-dir> [-out dir] [-attempts N] [-max-steps N] [-repeat N] [-min-matches N]")
		return exitSetup
	}
	return shrinkSavedBundle(fs.Arg(0), *out, "", *attempts, *maxSteps, *jsonFlag, repeatN, *minMatches)
}

// newShrinkCommandFlags builds the fuss shrink flag set. -attempts defaults to 3.
// -repeat defaults to 0, which means "use -attempts" for the final verification.
func newShrinkCommandFlags() (fs *flag.FlagSet, out *string, attempts *int, maxSteps *int, repeat *int, minMatches *int, jsonFlag *bool) {
	fs = flag.NewFlagSet("fuss shrink", flag.ContinueOnError)
	fs.SetOutput(os.Stderr)
	out = fs.String("out", "", "directory for the shrunk bundle (default: <bundle-dir>-shrunk)")
	attempts = fs.Int("attempts", 3, "sequential replays of each schedule before it is rejected")
	maxSteps = fs.Int("max-steps", 0, "maximum candidate replays; 0 means no cap")
	repeat = fs.Int("repeat", 0, "final verification attempts on the minimal schedule; 0 uses -attempts")
	minMatches = fs.Int("min-matches", 0, "minimum matching candidate attempts; 0 requires every attempt")
	jsonFlag = fs.Bool("json", false, "print the shrink report as one JSON object")
	return fs, out, attempts, maxSteps, repeat, minMatches, jsonFlag
}

// reorderShrinkArgs lets flags follow the bundle directory. The standard
// flag parser stops at the first positional argument.
func reorderShrinkArgs(args []string) []string {
	var flags, pos []string
	for i := 0; i < len(args); i++ {
		a := args[i]
		if a == "--" {
			pos = append(pos, args[i+1:]...)
			break
		}
		if len(a) > 1 && strings.HasPrefix(a, "-") {
			flags = append(flags, a)
			name, _, hasValue := strings.Cut(strings.TrimLeft(a, "-"), "=")
			if (name == "out" || name == "max-steps" || name == "attempts" || name == "repeat" || name == "min-matches") && !hasValue {
				i++
				if i < len(args) {
					flags = append(flags, args[i])
				}
			}
			continue
		}
		pos = append(pos, a)
	}
	if len(pos) > 0 {
		return append(append(flags, "--"), pos...)
	}
	return flags
}

// runHarnessControls runs zombie and stranded checks on the built-in fake
// adapter. It does not look up dagu or any other target binary.
func runHarnessControls(seed int64, names []string) int {
	guardControlProcs()
	fa := NewFakeAdapter()
	bin, _, err := fa.ResolveBinary("")
	if err != nil {
		fatal(err)
	}
	return withTrialSignals(func(ctx context.Context) int {
		defer reapTrackedProcs()
		for _, name := range names {
			if ctx.Err() != nil {
				return exitFail
			}
			if err := runAdapterControl(ctx, fa, name, seed, bin); err != nil {
				if ctx.Err() != nil {
					return exitFail
				}
				say("control=%s seed=%d BROKEN: %v\n", name, seed, err)
				emit(map[string]any{"type": "control", "name": name, "seed": seed, "ok": false, "error": err.Error()})
				noteStepControlError(err.Error())
				sayln("CONTROL BROKEN: Fuss cannot be trusted here; no seeds run")
				return exitControlBroken
			}
			say("control=%s seed=%d OK\n", name, seed)
			emit(map[string]any{"type": "control", "name": name, "seed": seed, "ok": true})
		}
		return exitPass
	})
}

// validateBundleFlags rejects combinations that would write or replay
// more than one bundle shape. -save-bundle stays limited to a single seed.
func validateBundleFlags(save, failed, replay, shrink string, n int) error {
	if shrink != "" && (save != "" || failed != "" || replay != "") {
		return fmt.Errorf("-shrink-bundle cannot be combined with -save-bundle, -save-failed-bundle, or -replay-bundle")
	}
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

var exitProcess = os.Exit

func versionString() string {
	if BuildVersion == "" {
		return "dev"
	}
	return BuildVersion
}

func fatal(err error) {
	reapTrackedProcs()
	fmt.Fprintln(os.Stderr, "fuss:", err)
	exitProcess(exitSetup)
}

// runWithAdapter runs trials using the new adapter interface and returns a Fuss exit code.
func runWithAdapter(adapterName, targetFlag string, seed int64, n int, doKill, jsonFlag bool, control string, options runOptions) int {
	// Create the adapter
	var adapter Adapter
	var err error

	switch adapterName {
	case "fake":
		adapter = NewFakeAdapter()
	default:
		fatal(fmt.Errorf("unknown adapter %q; supported: fake (for YAML targets, pass -target-config=examples/<name>/<name>.yaml)", adapterName))
	}

	if err != nil {
		fatal(err)
	}
	jsonOut = jsonFlag
	return runAdapter(adapter, targetFlag, seed, n, doKill, control, options)
}

// runAdapter is the core adapter loop. Tests call it so exit codes can be checked
// without os.Exit. A control that misses a staged broken state returns 3.
type runOptions struct {
	jobs             int
	autoShrink       bool
	shrinkAttempts   int
	shrinkMinMatches int
	strictExit       bool
	noKnownBugs      bool
}

func runAdapter(adapter Adapter, targetFlag string, seed int64, n int, doKill bool, control string, opts ...runOptions) int {
	options := runOptions{jobs: 1}
	if len(opts) > 0 {
		options = opts[0]
	}
	if options.jobs < 1 {
		options.jobs = 1
	}
	if _, yaml := adapter.(*YAMLAdapter); options.autoShrink && !yaml {
		fmt.Fprintln(os.Stderr, "fuss: -auto-shrink needs a YAML target")
		return exitSetup
	}
	bin, source, err := adapter.ResolveBinary(targetFlag)
	if err != nil {
		fmt.Fprintln(os.Stderr, "fuss:", err)
		return exitSetup
	}
	fmt.Fprintf(os.Stderr, "fuss: %s = %s (from %s)\n", adapter.Name(), bin, source)

	if y, ok := adapter.(*YAMLAdapter); ok {
		if err := y.checkCrashFSSupport(); err != nil {
			fmt.Fprintln(os.Stderr, "fuss:", err)
			return exitSetup
		}
		if err := y.preflightWorkloadExecs(); err != nil {
			fmt.Fprintln(os.Stderr, "fuss:", err)
			return exitSetup
		}
	}

	scenarioPath := ""
	var tallies []propertyTally
	if y, ok := adapter.(*YAMLAdapter); ok {
		scenarioPath = y.path
		tallies = y.propertyTallies()
	}
	if control == "" {
		if bundleRun.saveDir != "" && scenarioPath == "" {
			fatal(fmt.Errorf("-save-bundle needs a YAML target"))
		}
		if bundleRun.failedDir != "" && scenarioPath == "" {
			fatal(fmt.Errorf("-save-failed-bundle needs a YAML target"))
		}
	}

	return withTrialSignals(func(ctx context.Context) int {
		defer reapTrackedProcs()
		// Run specific control if requested
		if control != "" {
			if err := runAdapterControl(ctx, adapter, control, seed, bin); err != nil {
				if ctx.Err() != nil {
					return exitFail
				}
				sayln("control="+control+" BROKEN:", err)
				emit(map[string]any{"type": "control", "name": control, "ok": false, "error": err.Error()})
				noteStepControlError(err.Error())
				return exitControlBroken
			}
			sayln("control=" + control + " OK")
			emit(map[string]any{"type": "control", "name": control, "ok": true})
			return exitPass
		}

		// Run all controls before seeds
		for _, ctlName := range adapter.Controls() {
			if ctx.Err() != nil {
				return exitFail
			}
			if err := runAdapterControl(ctx, adapter, ctlName, seed, bin); err != nil {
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
		return reportTrials(ctx, adapter, bin, scenarioPath, seed, n, doKill, tallies, options)
	})
}

func reportTrials(ctx context.Context, adapter Adapter, bin, scenarioPath string, seed int64, n int, doKill bool, tallies []propertyTally, options runOptions) int {
	calibration := !doKill
	passed := 0
	failed := 0
	correctness := 0
	inconclusive := 0
	known := 0
	acks := 0
	rules := liveKnownBugs(adapter, options.noKnownBugs, bundleRun.want != nil)
	var knownHits map[string]int
	if len(rules) > 0 {
		knownHits = make(map[string]int, len(rules))
		for _, rule := range rules {
			knownHits[rule.Name] = 0
		}
	}
	var failedBundles []string
	var shrinkSeed int64
	var shrinkResult *adapterTrialResult
	var junitCases []junitTrial
	trialsSeen := 0
	err := runTrials(ctx, adapter, bin, seed, n, options.jobs, doKill, func(s int64, result *adapterTrialResult) error {
		trialsSeen++
		class, matched := classifyKnown(result, rules)
		failedDest := failedBundleSeedDir(bundleRun.failedDir, s, result.verdict)
		noteBundle := failedDest
		if noteBundle == "" {
			noteBundle = bundleRun.saveDir
		}
		noteStepTrial(s, result, class, noteBundle)
		// correctnessFailure is ClassCorrectnessFail only. A matched trial is
		// ClassKnownFail, so -auto-shrink does not select it.
		if options.autoShrink && shrinkResult == nil && class == ClassCorrectnessFail && correctnessFailure(result) {
			shrinkSeed, shrinkResult = s, result
		}
		bundlePath := failedDest
		if bundlePath == "" {
			bundlePath = bundleRun.saveDir
		}
		jt := junitTrialFrom(s, result, bundlePath)
		if matched.Name != "" {
			jt.KnownBug = matched.Name
			jt.KnownBugIssue = matched.Issue
		}
		junitCases = append(junitCases, jt)
		var facts replayFacts
		if bundleRun.saveDir != "" || bundleRun.want != nil || exportEDNPath != "" || failedDest != "" {
			facts = collectReplayFacts(result, bin)
			facts.NoKill = !doKill
			if matched.Name != "" {
				facts.KnownBug = matched.Name
				facts.KnownBugIssue = matched.Issue
			}
			if bundleRun.want != nil {
				got := facts
				bundleRun.got = &got
			}
		}
		if exportEDNPath != "" {
			if err := writeEDNFile(exportEDNPath, facts); err != nil {
				return err
			}
		}
		acks += result.acks
		observeTrialProperties(&tallies, result.properties, trialsSeen)
		switch class {
		case ClassPass:
			passed++
		case ClassCorrectnessFail:
			correctness++
			failed++
		case ClassInconclusive:
			inconclusive++
			failed++
		case ClassKnownFail:
			known++
			if knownHits != nil {
				knownHits[matched.Name]++
			}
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
		record := map[string]any{
			"type":     "trial",
			"mode":     adapter.Name(),
			"seed":     s,
			"verdict":  result.verdict,
			"dir":      result.dir,
			"dir_kept": result.verdict != "PASS",
			"evidence": ev,
		}
		if result.phase != "" {
			record["label"] = result.phase
		}
		if len(result.commands) > 0 {
			record["commands"] = result.commands
		}
		if result.convergence != nil {
			record["convergence"] = result.convergence
		}
		if result.listAppend != nil {
			record["list_append"] = result.listAppend.json()
		}
		if strings.HasPrefix(result.reason, "bank_") {
			record["reason"] = result.reason
		}
		if matched.Name != "" {
			record["known_bug"] = matched.Name
			record["known_bug_issue"] = matched.Issue
		}
		emit(record)

		if bundleRun.saveDir != "" {
			if err := missingReplayAck(facts); err != nil {
				return err
			}
			if err := writeReplayBundle(bundleRun.saveDir, scenarioPath, bin, adapter.Name(), s, facts); err != nil {
				return err
			}
			// target.log is removed with the trial dir on PASS, so copy it first.
			if err := copyTrialLogs(bundleRun.saveDir, result.dir, facts.Topology); err != nil {
				return err
			}
		}
		if failedDest != "" {
			if err := missingReplayAck(facts); err != nil {
				return err
			}
			if err := writeReplayBundle(failedDest, scenarioPath, bin, adapter.Name(), s, facts); err != nil {
				return err
			}
			if err := copyTrialLogs(failedDest, result.dir, facts.Topology); err != nil {
				return err
			}
			failedBundles = append(failedBundles, failedDest)
		}
		if result.verdict == "PASS" && !result.unmountFailed {
			os.RemoveAll(result.dir)
		}
		return nil
	})
	if err != nil {
		if ctx.Err() == nil {
			fmt.Fprintln(os.Stderr, "fuss:", err)
		}
		return exitSetup
	}

	var minimized map[string]any
	if shrinkResult != nil {
		var err error
		minimized, err = autoShrinkTrial(ctx, adapter.(*YAMLAdapter), bin, shrinkSeed, shrinkResult, options.shrinkAttempts, options.shrinkMinMatches, doKill)
		if err != nil && ctx.Err() == nil {
			fmt.Fprintf(os.Stderr, "fuss: auto-shrink seed=%d: %v\n", shrinkSeed, err)
			minimized = map[string]any{"seed": shrinkSeed, "error": err.Error()}
		}
	}
	if ctx.Err() != nil {
		return exitFail
	}

	say("%d/%d PASS\n", passed, n)
	if len(tallies) > 0 {
		sayln(formatPropertySummary(tallies, calibration))
	}
	for _, p := range failedBundles {
		sayln("failed bundle:", p)
	}
	summary := map[string]any{
		"type":             "summary",
		"mode":             adapter.Name(),
		"seeds":            n,
		"pass":             passed,
		"fail":             failed,
		"correctness_fail": correctness,
		"inconclusive":     inconclusive,
		"acks":             acks,
	}
	if knownHits != nil {
		summary["known_fail"] = known
		summary["known_bug_hits"] = knownHits
	}
	if props := propertySummaries(tallies, calibration); len(props) > 0 {
		summary["properties"] = props
	}
	if len(failedBundles) > 0 {
		summary["failed_bundles"] = failedBundles
	}
	if minimized != nil {
		summary["auto_shrink"] = minimized
		if path, ok := minimized["bundle"].(string); ok {
			say("minimized bundle: %s\n", path)
			say("reproducer: %s\n", minimized["command"])
		}
	}
	emit(summary)
	if bundleRun.want != nil {
		report := os.Stdout
		if jsonOut {
			report = os.Stderr
		}
		printReplayReport(report, bundleRun.want, bundleRun.got, bundleRun.pinNode)
		if bundleRun.got == nil {
			return exitSetup
		}
		if err := replayMatches(bundleRun.want, *bundleRun.got, bundleRun.pinNode); err != nil {
			fmt.Fprintf(os.Stderr, "replay: %s\n", err)
			noteStepReplay(bundleRun.want.Verdict, bundleRun.got.Verdict, false)
			return finishJUnit(exitFail, adapter.Name(), scenarioPath, seed, n, junitCases, nil, err.Error())
		}
		noteStepReplay(bundleRun.want.Verdict, bundleRun.got.Verdict, true)
		return finishJUnit(exitPass, adapter.Name(), scenarioPath, seed, n, junitCases, nil, "")
	}

	for _, tally := range tallies {
		if _, skipped := tally.passed(calibration); skipped {
			fmt.Fprintf(os.Stderr, "SOMETIMES %s skipped (calibration, -kill=false) hits=%d min_hits=%d trials=%d\n", tally.Name, tally.Hits, tally.minHits(), tally.Trials)
		}
	}
	noteStepSometimes(tallies, calibration)
	unmet := unmetSometimes(tallies, calibration)
	if len(unmet) > 0 {
		for _, u := range unmet {
			fmt.Fprintf(os.Stderr, "UNMET_SOMETIMES %s hits=%d min_hits=%d trials=%d\n", u.Name, u.Hits, u.minHits(), u.Trials)
		}
	}
	code := trialExitCode(options.strictExit, failed, correctness, inconclusive, len(unmet) > 0)
	return finishJUnit(code, adapter.Name(), scenarioPath, seed, n, junitCases, unmet, "")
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
	topology      []TopologyNode
	roleBinaries  map[string]string
	isolate       map[string]any
	pause         map[string]any
	check         map[string]any
	reason        string
	nemesis       []NemesisEvent
	nemesisRan    bool
	startedReady  bool
	history       []history.OpRecord
	hasHistory    bool
	porcupineHTML []byte
	properties    []PropertyOutcome
	invariants    []InvariantResult
	commands      map[string]commandTally
	convergence   *ConvergenceReport
	listAppend    *ListAppendReport
	summary       string
	unmountFailed bool
}

type contextControlRunner interface {
	RunControlContext(ctx context.Context, name string, seed int64, binaryPath string) error
}

func runAdapterControl(ctx context.Context, adapter Adapter, name string, seed int64, binaryPath string) error {
	if ctx != nil && ctx.Err() != nil {
		return ctx.Err()
	}
	if r, ok := adapter.(contextControlRunner); ok {
		return r.RunControlContext(ctx, name, seed, binaryPath)
	}
	return adapter.RunControl(name, seed, binaryPath)
}

// reapCmd signals cmd and waits until the goroutine blocked in Cmd.Wait returns.
func reapCmd(cmd *exec.Cmd, done <-chan struct{}) {
	select {
	case <-done:
		return
	default:
	}
	if cmd != nil && cmd.Process != nil {
		_ = kill(cmd)
	}
	if done != nil {
		<-done
	}
}

func runAdapterTrial(adapter Adapter, seed int64, binaryPath string, doKill bool) (*adapterTrialResult, error) {
	return runAdapterTrialContext(context.Background(), adapter, seed, binaryPath, doKill)
}

func runAdapterTrialContext(ctx context.Context, adapter Adapter, seed int64, binaryPath string, doKill bool) (*adapterTrialResult, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	dir, err := os.MkdirTemp("", fmt.Sprintf("fuss-%s-%d-", adapter.Name(), seed))
	if err != nil {
		return nil, err
	}
	keepDir := false
	defer func() {
		if !keepDir {
			os.RemoveAll(dir)
		}
	}()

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
		bt.ctx = ctx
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

	start := time.Now()
	y, _ := adapter.(*YAMLAdapter)
	cmd, err := adapter.Start(at, log)
	rt, _ := at.Data()["topology"].(*topologyRuntime)
	if err != nil {
		// Preserve the directory if an unmount failed during startup cleanup.
		keepDir = rt != nil && rt.stopErr != nil
		return nil, fmt.Errorf("start: %w", err)
	}
	if rt != nil && y != nil {
		defer func() {
			if stopErr := y.stopTopology(rt); stopErr != nil {
				if ctx.Err() != nil {
					fmt.Fprintf(os.Stderr, "fuss: interrupt cleanup: %v\n", stopErr)
				}
				keepDir = true
			}
		}()
	}

	if bt, ok := at.(*BaseTrial); ok && bt.stopWorkload != nil {
		defer bt.stopWorkload()
	}
	if y != nil && y.listAppendEnabled() && !y.nemesisActive() {
		if bt, ok := at.(*BaseTrial); ok {
			rng, _ := bt.Data()["rng"].(*rand.Rand)
			if rng == nil {
				rng = rand.New(rand.NewSource(seed))
			}
			stopList, startErr := y.startListAppend(bt, deriveRand(rng))
			if startErr != nil {
				return nil, fmt.Errorf("list_append: %w", startErr)
			}
			defer stopList()
		}
	}

	done := make(chan struct{})
	if cmd.ProcessState != nil {
		close(done)
	} else {
		go func() {
			_ = waitTrialCommand(cmd)
			close(done)
		}()
	}
	reaped := false
	defer func() {
		if !reaped {
			reapCmd(cmd, done)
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
		if !fileWaited && !waitTrial(ctx, result.delay) {
			return nil, ctx.Err()
		}
		result.phase = determinePhase(adapter, at)
		select {
		case <-done:
		default:
			_ = kill(cmd)
		}
	} else if fileWaited {
		if hold, _ := at.Data()["topology_hold"].(bool); hold && cmd.Process != nil {
			_ = cmd.Process.Signal(syscall.SIGTERM)
		}
	}

	// Wait for completion.
	select {
	case <-ctx.Done():
		return nil, ctx.Err()
	case <-done:
		reaped = true
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	result.took = time.Since(start)
	result.exit = cmd.ProcessState.ExitCode()
	result.killed = diedOfKill(cmd)

	if bt, ok := at.(*BaseTrial); ok && bt.stopWorkload != nil {
		bt.stopWorkload()
	}
	if y != nil {
		if bt, ok := at.(*BaseTrial); ok {
			if y.listAppendEnabled() && !y.nemesisActive() {
				y.waitListAppendTxns(bt)
			}
			y.ensureListAppendStopped(bt)
		}
	}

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
	if rt != nil && y != nil {
		if err := y.stopTopology(rt); err != nil {
			result.unmountFailed = true
			result.problems = append(result.problems, err)
			if result.verdict == "PASS" {
				result.verdict = "UNKNOWN"
				result.reason = "crashfs_unmount"
			}
		}
		result.topology = rt.evidence()
		if len(rt.RoleBinaries) > 0 {
			result.roleBinaries = make(map[string]string, len(rt.RoleBinaries))
			for k, v := range rt.RoleBinaries {
				result.roleBinaries[k] = v
			}
		}
		result.isolate = rt.isolateEvidence()
		result.pause = rt.pauseEvidence()
		result.startedReady = rt.AllReady
		result.nemesis, result.nemesisRan = rt.nemesisEvents()
		result.commands = tallyRunCommands(result.nemesis)
		if result.nemesisRan {
			if err := rt.auditProcs(); err != nil {
				rt.reapProcs()
				result.problems = append(result.problems, err)
				if result.verdict == "PASS" {
					result.verdict = "UNKNOWN"
					result.reason = "process_leftover"
				}
			}
		}
	}
	if err := ctx.Err(); err != nil {
		keepDir = result.unmountFailed
		return nil, err
	}
	if cv, ok := at.Data()["check_vals"].(map[string]any); ok && len(cv) > 0 {
		result.check = cv
	}
	if props, ok := at.Data()["properties"].([]PropertyOutcome); ok {
		result.properties = append([]PropertyOutcome(nil), props...)
	}
	if inv, ok := at.Data()["invariants"].([]InvariantResult); ok {
		result.invariants = append([]InvariantResult(nil), inv...)
	}
	if conv, ok := at.Data()["convergence"].(ConvergenceReport); ok {
		copied := conv
		result.convergence = &copied
	}
	if la, ok := at.Data()["list_append"].(ListAppendReport); ok {
		copied := la
		result.listAppend = &copied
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

	keepDir = true
	return result, nil
}

func determinePhase(adapter Adapter, at AdapterTrial) string {
	// The start/middle/end record scan is the fake adapter's progress log.
	// YAML targets record acknowledgements instead, so they must not inherit
	// the fake "before-start" fallback.
	if adapter != nil && adapter.Name() == "fake" {
		return fakeRecordPhase(at)
	}
	return yamlAckPhase(adapter, at)
}

func fakeRecordPhase(at AdapterTrial) string {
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

func yamlAckPhase(adapter Adapter, at AdapterTrial) string {
	rec := at.RecordContent()
	if strings.Contains(rec, "ack ") {
		return "post-ack"
	}
	if yamlAckRecordApplies(adapter) {
		return "pre-ack"
	}
	return ""
}

func yamlAckRecordApplies(adapter Adapter) bool {
	y, ok := adapter.(*YAMLAdapter)
	if !ok || y == nil {
		return false
	}
	if y.cfg.Workload.WaitFirstAck {
		return true
	}
	if strings.TrimSpace(y.cfg.Workload.Ack.Record) != "" {
		return true
	}
	if strings.TrimSpace(y.cfg.Check.ForEach) == "ack" {
		return true
	}
	// The default HTTP PUT loop writes "ack ${key}" even when ack.record is omitted.
	return strings.TrimSpace(y.cfg.Workload.HTTP.URL) != ""
}

// correctnessFailure is the auto-shrink predicate. It uses ClassifyTrial so
// auto-shrink, JUnit, the summary counts, and -strict-exit agree.
// ClassKnownFail is not ClassCorrectnessFail, so a matched known bug is
// not selected.
func correctnessFailure(result *adapterTrialResult) bool {
	return ClassifyTrial(factsFromResult(result)) == ClassCorrectnessFail
}

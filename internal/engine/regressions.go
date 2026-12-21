package engine

import (
	"context"
	"encoding/json"
	"flag"
	"fmt"
	"os"
	"strings"

	"github.com/kriyanshii/fuss/internal/regressions"
	"github.com/kriyanshii/fuss/internal/summary"
)

const controlBrokenNoSeeds = "CONTROL BROKEN: Fuss cannot be trusted; no seeds run"

var regressionsAllowedFlags = map[string]struct{}{
	"regressions":  {},
	"json":         {},
	"step-summary": {},
	"strict-exit":  {},
}

type regressionsJSON struct {
	Mode          string                 `json:"mode"`
	Manifest      string                 `json:"manifest"`
	ExitCode      int                    `json:"exit_code"`
	LocksVerified bool                   `json:"locks_verified"`
	ControlError  string                 `json:"control_error,omitempty"`
	Entries       []regressionsJSONEntry `json:"entries"`
}

type regressionsJSONEntry struct {
	ID               string `json:"id"`
	Scenario         string `json:"scenario"`
	Seed             int64  `json:"seed"`
	ExpectedVerdict  string `json:"expected_verdict"`
	ActualVerdict    string `json:"actual_verdict"`
	ExpectedLabel    string `json:"expected_label"`
	ActualLabel      string `json:"actual_label"`
	Matched          bool   `json:"matched"`
	UnmetSometimes   bool   `json:"unmet_sometimes"`
	FaultActionFired int    `json:"fault_action_fired"`
	DroppedDirOps    int    `json:"dropped_dir_ops"`
	Detail           string `json:"detail"`
}

func visitedFlag(fs *flag.FlagSet, name string) bool {
	found := false
	fs.Visit(func(f *flag.Flag) {
		if f.Name == name {
			found = true
		}
	})
	return found
}

func regressionsFlagConflict(visited []string) error {
	var refused []string
	for _, name := range visited {
		if _, ok := regressionsAllowedFlags[name]; !ok {
			refused = append(refused, "-"+name)
		}
	}
	if len(refused) == 0 {
		return nil
	}
	return fmt.Errorf("-regressions cannot be combined with %s", strings.Join(refused, ", "))
}

func runRegressions(manifestPath string, jsonFlag, strictExit bool) int {
	jsonOut = jsonFlag
	manifest, err := regressions.Load(manifestPath)
	if err != nil {
		fmt.Fprintf(os.Stderr, "fuss: %v\n", err)
		return exitSetup
	}
	noteStepScenario(manifest.Path, "regressions", strictExit, "", "")

	mismatches, err := regressions.VerifyLocks(manifest)
	if err != nil {
		fmt.Fprintf(os.Stderr, "fuss: %v\n", err)
		return exitSetup
	}
	if len(mismatches) > 0 {
		var detail strings.Builder
		tampers := make([]summary.TamperFile, 0, len(mismatches))
		for _, mismatch := range mismatches {
			fmt.Fprintf(os.Stderr, "%s: sha256 mismatch: expected %s actual %s\n", mismatch.Path, mismatch.Expected, mismatch.Actual)
			if detail.Len() > 0 {
				detail.WriteString("; ")
			}
			fmt.Fprintf(&detail, "%s expected %s actual %s", mismatch.Path, mismatch.Expected, mismatch.Actual)
			tampers = append(tampers, summary.TamperFile{
				Path:     mismatch.Path,
				Expected: mismatch.Expected,
				Actual:   mismatch.Actual,
			})
		}
		fmt.Fprintln(os.Stderr, controlBrokenNoSeeds)
		noteStepRegressions(false, detail.String(), tampers, nil)
		emitRegressionsJSON(jsonFlag, regressionsJSON{
			Mode:          "regressions",
			Manifest:      manifest.Path,
			ExitCode:      exitControlBroken,
			LocksVerified: false,
			ControlError:  detail.String(),
			Entries:       []regressionsJSONEntry{},
		})
		return exitControlBroken
	}

	guardControlProcs()
	return withTrialSignals(func(ctx context.Context) int {
		defer reapTrackedProcs()
		if code, controlErr := runRegressionControls(ctx, manifest); code != exitPass {
			if code == exitSetup || code == exitFail {
				return code
			}
			if controlErr != "" {
				fmt.Fprintln(os.Stderr, controlBrokenNoSeeds)
				fmt.Fprintf(os.Stderr, "control BROKEN: %s\n", controlErr)
				noteStepControlError(controlErr)
			}
			noteStepRegressions(true, controlErr, nil, nil)
			emitRegressionsJSON(jsonFlag, regressionsJSON{
				Mode:          "regressions",
				Manifest:      manifest.Path,
				ExitCode:      code,
				LocksVerified: true,
				ControlError:  controlErr,
				Entries:       []regressionsJSONEntry{},
			})
			return code
		}
		return runRegressionEntries(ctx, manifest, jsonFlag, strictExit)
	})
}

type loadedRegressionScenario struct {
	adapter *YAMLAdapter
	bin     string
	seed    int64
}

func runRegressionControls(ctx context.Context, manifest *regressions.Manifest) (int, string) {
	seen := make(map[string]loadedRegressionScenario)
	var order []string
	for _, entry := range manifest.Entries {
		if _, ok := seen[entry.ResolvedScenario]; ok {
			continue
		}
		adapter, bin, err := loadRegressionScenario(entry.ResolvedScenario)
		if err != nil {
			fmt.Fprintf(os.Stderr, "fuss: %v\n", err)
			return exitSetup, ""
		}
		seen[entry.ResolvedScenario] = loadedRegressionScenario{adapter: adapter, bin: bin, seed: entry.Seed}
		order = append(order, entry.ResolvedScenario)
	}
	for _, path := range order {
		loaded := seen[path]
		for _, name := range loaded.adapter.Controls() {
			if ctx.Err() != nil {
				return exitFail, ""
			}
			if err := runAdapterControl(ctx, loaded.adapter, name, loaded.seed, loaded.bin); err != nil {
				if ctx.Err() != nil {
					return exitFail, ""
				}
				return exitControlBroken, fmt.Sprintf("%s: %v", name, err)
			}
			sayln("control=" + name + " OK")
		}
	}
	return exitPass, ""
}

func loadRegressionScenario(path string) (*YAMLAdapter, string, error) {
	adapter, err := LoadYAMLTarget(path)
	if err != nil {
		return nil, "", err
	}
	if err := adapter.checkCrashFSSupport(); err != nil {
		return nil, "", err
	}
	if err := adapter.preflightWorkloadExecs(); err != nil {
		return nil, "", err
	}
	bin, _, err := adapter.ResolveBinary("")
	if err != nil {
		return nil, "", err
	}
	return adapter, bin, nil
}

func runRegressionEntries(ctx context.Context, manifest *regressions.Manifest, jsonFlag, strictExit bool) int {
	jsonEntries := make([]regressionsJSONEntry, 0, len(manifest.Entries))
	summaryEntries := make([]summary.RegressionEntry, 0, len(manifest.Entries))
	matchedCount := 0
	faults := 0
	dropTotal := 0
	sawDrops := false
	correctnessMismatch := false
	inconclusiveMismatch := false
	unmetPass := false

	for _, entry := range manifest.Entries {
		if ctx.Err() != nil {
			return exitFail
		}
		adapter, bin, err := loadRegressionScenario(entry.ResolvedScenario)
		if err != nil {
			fmt.Fprintf(os.Stderr, "fuss: %v\n", err)
			return exitSetup
		}
		result, err := runAdapterTrialContext(ctx, adapter, entry.Seed, bin, true)
		if err != nil {
			if ctx.Err() != nil {
				return exitFail
			}
			fmt.Fprintf(os.Stderr, "fuss: %v\n", err)
			return exitSetup
		}
		if result == nil {
			fmt.Fprintln(os.Stderr, "fuss: trial produced no result")
			return exitSetup
		}
		fired := countFiredFaults(result.nemesis)
		drops := trialDroppedDirOps(result.nemesis)
		unmet := trialUnmetSometimes(adapter, result)
		class := ClassifyTrial(factsFromResult(result))
		matched, status := matchRegressionEntry(entry, result, unmet)
		detail := trialDetail(result)
		if unmet && entry.ExpectedVerdict == "PASS" {
			if detail != "" {
				detail += "; "
			}
			detail += "UNMET_SOMETIMES"
		}
		if matched {
			matchedCount++
		} else if entry.ExpectedVerdict == "PASS" && unmet && result.verdict == entry.ExpectedVerdict && (entry.ExpectedLabel == "" || result.phase == entry.ExpectedLabel) {
			unmetPass = true
		} else if class == ClassInconclusive && !expectedVerdictInconclusive(entry.ExpectedVerdict) {
			inconclusiveMismatch = true
		} else {
			correctnessMismatch = true
		}

		faults += fired
		dropValue := 0
		if drops != nil {
			sawDrops = true
			dropTotal += *drops
			dropValue = *drops
		}
		jsonEntries = append(jsonEntries, regressionsJSONEntry{
			ID:               entry.ID,
			Scenario:         entry.ResolvedScenario,
			Seed:             entry.Seed,
			ExpectedVerdict:  entry.ExpectedVerdict,
			ActualVerdict:    result.verdict,
			ExpectedLabel:    entry.ExpectedLabel,
			ActualLabel:      result.phase,
			Matched:          matched,
			UnmetSometimes:   unmet,
			FaultActionFired: fired,
			DroppedDirOps:    dropValue,
			Detail:           detail,
		})
		summaryEntries = append(summaryEntries, summary.RegressionEntry{
			ID:               entry.ID,
			Scenario:         entry.ResolvedScenario,
			Seed:             entry.Seed,
			ExpectedVerdict:  entry.ExpectedVerdict,
			ActualVerdict:    result.verdict,
			ExpectedLabel:    entry.ExpectedLabel,
			ActualLabel:      result.phase,
			Status:           status,
			Matched:          matched,
			FaultActionFired: fired,
			DroppedDirOps:    drops,
			Detail:           detail,
		})
		say("id=%s seed=%d expected=%s actual=%s matched=%v\n", entry.ID, entry.Seed, entry.ExpectedVerdict, result.verdict, matched)
		if result.dir != "" && !result.unmountFailed {
			_ = os.RemoveAll(result.dir)
		}
	}

	code := exitPass
	switch {
	case correctnessMismatch || unmetPass:
		code = exitFail
	case inconclusiveMismatch && strictExit:
		code = exitInconclusive
	case inconclusiveMismatch:
		code = exitFail
	}

	var dropsPtr *int
	if sawDrops {
		dropsPtr = &dropTotal
	}
	noteStepRegressions(true, "", nil, &regressionStepResult{
		matched: matchedCount,
		total:   len(manifest.Entries),
		faults:  faults,
		drops:   dropsPtr,
		entries: summaryEntries,
	})
	emitRegressionsJSON(jsonFlag, regressionsJSON{
		Mode:          "regressions",
		Manifest:      manifest.Path,
		ExitCode:      code,
		LocksVerified: true,
		Entries:       jsonEntries,
	})
	return code
}

func matchRegressionEntry(entry regressions.Entry, result *adapterTrialResult, unmet bool) (bool, string) {
	if result.verdict != entry.ExpectedVerdict {
		return false, "MISMATCH"
	}
	if entry.ExpectedLabel != "" && result.phase != entry.ExpectedLabel {
		return false, "MISMATCH"
	}
	if entry.ExpectedVerdict == "PASS" && unmet {
		return false, "UNMET_SOMETIMES"
	}
	return true, "MATCH"
}

func expectedVerdictInconclusive(verdict string) bool {
	return ClassifyTrial(TrialFacts{Verdict: verdict}) == ClassInconclusive
}

func trialUnmetSometimes(adapter *YAMLAdapter, result *adapterTrialResult) bool {
	if adapter == nil || result == nil {
		return false
	}
	tallies := adapter.propertyTallies()
	observeTrialProperties(&tallies, result.properties, 1)
	return len(unmetSometimes(tallies, false)) > 0
}

func emitRegressionsJSON(enabled bool, report regressionsJSON) {
	if !enabled {
		return
	}
	if report.Entries == nil {
		report.Entries = []regressionsJSONEntry{}
	}
	if err := json.NewEncoder(os.Stdout).Encode(report); err != nil {
		fmt.Fprintf(os.Stderr, "fuss: %v\n", err)
	}
}

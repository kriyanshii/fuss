package engine

import (
	"context"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"time"

	"github.com/kriyanshii/fuss/internal/crashfs"
	"gopkg.in/yaml.v3"
)

// TrialOutcome is the explore classification of one sweep trial.
type TrialOutcome string

const (
	OutcomePass       TrialOutcome = "pass"
	OutcomeViolation  TrialOutcome = "violation"
	OutcomeInfraError TrialOutcome = "infra_error"
)

// ExploreStatus is the final explore result written to summary.json.
type ExploreStatus string

const (
	ExploreClean        ExploreStatus = "clean"
	ExploreReproducible ExploreStatus = "reproducible"
	ExploreFlaky        ExploreStatus = "flaky"
	ExploreError        ExploreStatus = "error"
)

const (
	exploreExitClean        = 0
	exploreExitReproducible = 1
	exploreExitFlaky        = 2
	exploreExitError        = 3
)

// YAMLScenarioConfig is the loaded scenario. It aliases the engine YAML type
// so explore templates can clone cluster, workload, and check unchanged.
type YAMLScenarioConfig = yamlTarget

// ExploreOptions controls one explore sweep.
type ExploreOptions struct {
	Budget      time.Duration
	MaxTrials   int
	BaseSeed    int64
	Templates   []string // empty or ["auto"] selects all applicable templates
	CorruptGlob string
	Repeat      int
	NoShrink    bool
	OutDir      string
	KeepPassing bool
	Now         func() time.Time // defaults to time.Now; injected in unit tests
	Scenario    string
}

// TrialRequest is one sweep trial after template cloning.
type TrialRequest struct {
	Index        int
	Template     string
	Seed         int64
	Config       *YAMLScenarioConfig // cloned config with synthesized nemesis.actions
	OutDir       string
	ScenarioPath string // original scenario path used to resolve relative helpers
}

// TrialResult is the runner's report for one sweep trial.
type TrialResult struct {
	Outcome     TrialOutcome
	Verdict     string // e.g., "PASS", "NONLINEARIZABLE", "LOST_WRITE"
	ArtifactDir string
	ActionCount int
	Err         error
}

// ShrinkResult is the runner's report after ddmin.
type ShrinkResult struct {
	ArtifactDir     string
	OriginalActions int
	ShrunkActions   int
	Reduced         bool
	Err             error
}

// ReplayResult counts how often the saved verdict reproduced.
type ReplayResult struct {
	Runs       int
	Reproduced int
	Verdicts   []string
	Err        error
}

// ExploreRunner isolates process execution so explore.go is unit-testable.
type ExploreRunner interface {
	RunTrial(ctx context.Context, req TrialRequest) TrialResult
	Shrink(ctx context.Context, artifactDir string, outDir string) ShrinkResult
	Replay(ctx context.Context, artifactDir string, repeat int, outDir string) ReplayResult
}

// ExploreTrialRecord is one sweep trial in summary.json.
type ExploreTrialRecord struct {
	Index       int          `json:"index"`
	Template    string       `json:"template"`
	Seed        int64        `json:"seed"`
	Outcome     TrialOutcome `json:"outcome"`
	Verdict     string       `json:"verdict,omitempty"`
	ArtifactDir string       `json:"artifact_dir,omitempty"`
}

// ExploreSummary is the atomic <out>/summary.json document.
type ExploreSummary struct {
	Status              ExploreStatus        `json:"status"`
	ExitCode            int                  `json:"exit_code"`
	Scenario            string               `json:"scenario"`
	BaseSeed            int64                `json:"base_seed"`
	TrialsRun           int                  `json:"trials_run"`
	WinningTemplate     string               `json:"winning_template,omitempty"`
	WinningSeed         int64                `json:"winning_seed,omitempty"`
	Verdict             string               `json:"verdict,omitempty"`
	FailingDir          string               `json:"failing_dir,omitempty"`
	ShrunkDir           string               `json:"shrunk_dir,omitempty"`
	ActionsBeforeShrink int                  `json:"actions_before_shrink,omitempty"`
	ActionsAfterShrink  int                  `json:"actions_after_shrink,omitempty"`
	ShrinkError         string               `json:"shrink_error,omitempty"`
	ReplayRuns          int                  `json:"replay_runs,omitempty"`
	ReplayReproduced    int                  `json:"replay_reproduced,omitempty"`
	ExplainCmd          string               `json:"explain_cmd,omitempty"`
	Error               string               `json:"error,omitempty"`
	Trials              []ExploreTrialRecord `json:"trials"`
}

var exploreTemplateOrder = []string{
	"base",
	"kill_node",
	"pause_node",
	"power_cut",
	"disk_error_enospc",
	"slow_disk",
	"corrupt_read",
	"cut_link",
	"partition_and_kill",
	"kill_corrupt_bitflip",
	"kill_corrupt_truncate",
}

// Explore loads the scenario, sweeps templates, then shrinks and replays the
// first violation. The runner owns process execution.
func Explore(ctx context.Context, scenarioPath string, opts ExploreOptions, runner ExploreRunner) (ExploreSummary, error) {
	if runner == nil {
		return errorSummary(opts, scenarioPath, "explore runner is missing"), fmt.Errorf("explore runner is missing")
	}
	if opts.Now == nil {
		opts.Now = time.Now
	}
	if err := validateExploreOptions(opts); err != nil {
		return errorSummary(opts, scenarioPath, err.Error()), err
	}
	cfg, err := loadExploreScenario(scenarioPath)
	if err != nil {
		return errorSummary(opts, scenarioPath, err.Error()), err
	}
	templates, err := BuildExploreTemplates(cfg, opts.Templates, opts.CorruptGlob)
	if err != nil {
		return errorSummary(opts, scenarioPath, err.Error()), err
	}
	outDir := filepath.Clean(opts.OutDir)
	if outDir == "" || outDir == "." {
		return errorSummary(opts, scenarioPath, "explore output directory is required"), fmt.Errorf("explore output directory is required")
	}
	if err := os.MkdirAll(outDir, 0o755); err != nil {
		return errorSummary(opts, scenarioPath, err.Error()), err
	}

	summary := ExploreSummary{
		Status:   ExploreClean,
		ExitCode: exploreExitClean,
		Scenario: scenarioPath,
		BaseSeed: opts.BaseSeed,
		Trials:   []ExploreTrialRecord{},
	}

	start := opts.Now()
	var failing TrialResult
	var winning TrialRequest
	found := false

	for i := 0; ; i++ {
		if ctx.Err() != nil {
			summary.Status = ExploreError
			summary.ExitCode = exploreExitError
			summary.Error = ctx.Err().Error()
			summary.TrialsRun = i
			_ = writeExploreSummary(outDir, summary)
			return summary, ctx.Err()
		}
		if opts.MaxTrials > 0 && i >= opts.MaxTrials {
			break
		}
		if opts.Budget > 0 && opts.Now().Sub(start) >= opts.Budget {
			break
		}

		template := templates[i%len(templates)]
		seed := opts.BaseSeed + int64(i)
		cloned, err := cloneExploreConfig(cfg, template, opts.CorruptGlob)
		if err != nil {
			summary.Status = ExploreError
			summary.ExitCode = exploreExitError
			summary.Error = err.Error()
			summary.TrialsRun = i
			_ = writeExploreSummary(outDir, summary)
			return summary, err
		}
		trialDir := filepath.Join(outDir, fmt.Sprintf("trial-%d", i))
		req := TrialRequest{
			Index:        i,
			Template:     template,
			Seed:         seed,
			Config:       cloned,
			OutDir:       trialDir,
			ScenarioPath: scenarioPath,
		}
		result := runner.RunTrial(ctx, req)
		if result.ArtifactDir == "" {
			result.ArtifactDir = trialDir
		}
		rec := ExploreTrialRecord{
			Index:       i,
			Template:    template,
			Seed:        seed,
			Outcome:     result.Outcome,
			Verdict:     result.Verdict,
			ArtifactDir: result.ArtifactDir,
		}
		summary.Trials = append(summary.Trials, rec)
		summary.TrialsRun = i + 1

		switch result.Outcome {
		case OutcomePass:
			if !opts.KeepPassing {
				_ = os.RemoveAll(result.ArtifactDir)
				summary.Trials[len(summary.Trials)-1].ArtifactDir = ""
			}
		case OutcomeInfraError:
			summary.Status = ExploreError
			summary.ExitCode = exploreExitError
			if result.Err != nil {
				summary.Error = result.Err.Error()
			} else {
				summary.Error = "setup or infrastructure failure"
			}
			_ = writeExploreSummary(outDir, summary)
			if result.Err != nil {
				return summary, result.Err
			}
			return summary, fmt.Errorf("%s", summary.Error)
		case OutcomeViolation:
			failing = result
			winning = req
			found = true
		default:
			summary.Status = ExploreError
			summary.ExitCode = exploreExitError
			summary.Error = fmt.Sprintf("unknown trial outcome %q", result.Outcome)
			_ = writeExploreSummary(outDir, summary)
			return summary, fmt.Errorf("%s", summary.Error)
		}
		if found {
			break
		}
	}

	if !found {
		if err := writeExploreSummary(outDir, summary); err != nil {
			return summary, err
		}
		return summary, nil
	}

	failingDir := filepath.Join(outDir, "failing")
	if err := replaceDir(failing.ArtifactDir, failingDir); err != nil {
		summary.Status = ExploreError
		summary.ExitCode = exploreExitError
		summary.Error = err.Error()
		_ = writeExploreSummary(outDir, summary)
		return summary, err
	}
	summary.WinningTemplate = winning.Template
	summary.WinningSeed = winning.Seed
	summary.Verdict = failing.Verdict
	summary.FailingDir = failingDir
	summary.ActionsBeforeShrink = failing.ActionCount

	replayTarget := failingDir
	if !opts.NoShrink {
		shrunkDir := filepath.Join(outDir, "shrunk")
		shrunk := runner.Shrink(ctx, failingDir, shrunkDir)
		if shrunk.Err != nil || shrunk.ArtifactDir == "" {
			if shrunk.Err != nil {
				summary.ShrinkError = shrunk.Err.Error()
			} else {
				summary.ShrinkError = "shrink produced no artifact"
			}
			replayTarget = failingDir
		} else {
			summary.ShrunkDir = shrunk.ArtifactDir
			summary.ActionsBeforeShrink = shrunk.OriginalActions
			summary.ActionsAfterShrink = shrunk.ShrunkActions
			replayTarget = shrunk.ArtifactDir
		}
	}

	explainDir := replayTarget
	summary.ExplainCmd = "fuss explain " + explainDir

	if opts.Repeat == 0 {
		summary.Status = ExploreReproducible
		summary.ExitCode = exploreExitReproducible
		if err := writeExploreSummary(outDir, summary); err != nil {
			return summary, err
		}
		return summary, nil
	}

	replayDir := filepath.Join(outDir, "replay")
	replayed := runner.Replay(ctx, replayTarget, opts.Repeat, replayDir)
	summary.ReplayRuns = replayed.Runs
	if summary.ReplayRuns == 0 {
		summary.ReplayRuns = opts.Repeat
	}
	summary.ReplayReproduced = replayed.Reproduced
	if replayed.Err != nil {
		summary.Status = ExploreError
		summary.ExitCode = exploreExitError
		summary.Error = replayed.Err.Error()
		_ = writeExploreSummary(outDir, summary)
		return summary, replayed.Err
	}
	if replayed.Reproduced >= 1 {
		summary.Status = ExploreReproducible
		summary.ExitCode = exploreExitReproducible
	} else {
		summary.Status = ExploreFlaky
		summary.ExitCode = exploreExitFlaky
	}
	if err := writeExploreSummary(outDir, summary); err != nil {
		return summary, err
	}
	return summary, nil
}

func validateExploreOptions(opts ExploreOptions) error {
	if opts.Budget < 0 {
		return fmt.Errorf("--budget must be >= 0")
	}
	if opts.MaxTrials < 0 {
		return fmt.Errorf("--max-trials must be >= 0")
	}
	if opts.Budget <= 0 && opts.MaxTrials <= 0 {
		return fmt.Errorf("at least one of --budget or --max-trials must be positive")
	}
	if opts.Repeat < 0 {
		return fmt.Errorf("--repeat must be >= 0")
	}
	return nil
}

func loadExploreScenario(path string) (*YAMLScenarioConfig, error) {
	adapter, err := LoadYAMLTarget(path)
	if err != nil {
		return nil, err
	}
	cfg := adapter.cfg
	return &cfg, nil
}

// CheckExploreTemplates loads the scenario and rejects illegal --templates
// before any live control or trial starts.
func CheckExploreTemplates(scenarioPath string, templates []string, corruptGlob string) error {
	cfg, err := loadExploreScenario(scenarioPath)
	if err != nil {
		return err
	}
	_, err = BuildExploreTemplates(cfg, templates, corruptGlob)
	return err
}

func cloneExploreConfig(base *YAMLScenarioConfig, template, corruptGlob string) (*YAMLScenarioConfig, error) {
	cloned, err := deepCloneScenario(base)
	if err != nil {
		return nil, err
	}
	actions, err := synthesizeExploreActions(cloned, template, corruptGlob)
	if err != nil {
		return nil, err
	}
	cloned.Nemesis.Actions = actions
	if len(actions) > 0 {
		if strings.TrimSpace(cloned.Nemesis.Duration) == "" {
			cloned.Nemesis.Duration = "10s"
		}
		if strings.TrimSpace(cloned.Nemesis.Interval) == "" {
			cloned.Nemesis.Interval = "2s"
		}
	}
	return cloned, nil
}

func deepCloneScenario(cfg *YAMLScenarioConfig) (*YAMLScenarioConfig, error) {
	body, err := yaml.Marshal(cfg)
	if err != nil {
		return nil, err
	}
	var cloned YAMLScenarioConfig
	if err := yaml.Unmarshal(body, &cloned); err != nil {
		return nil, err
	}
	if len(cloned.Topology.Roles) > 0 && cloned.Topology.Nodes == 0 {
		cloned.Topology.Nodes = roleTopologyNodeCount(cloned.Topology.Roles)
	}
	return &cloned, nil
}

func roleTopologyNodeCount(roles []yamlTopoRole) int {
	n := 0
	for _, role := range roles {
		count := 1
		if role.Count != nil && *role.Count > 0 {
			count = *role.Count
		}
		n += count
	}
	return n
}

// BuildExploreTemplates returns the applicable templates in fixed order.
// templates empty or ["auto"] selects every template legal for cfg.
func BuildExploreTemplates(cfg *YAMLScenarioConfig, templates []string, corruptGlob string) ([]string, error) {
	if cfg == nil {
		return nil, fmt.Errorf("scenario is missing")
	}
	applicable := applicableExploreTemplates(cfg, corruptGlob)
	if len(applicable) == 0 {
		return nil, fmt.Errorf("no explore templates apply to this scenario")
	}
	if templatesAuto(templates) {
		return applicable, nil
	}
	allowed := map[string]bool{}
	for _, name := range applicable {
		allowed[name] = true
	}
	want := map[string]bool{}
	for _, raw := range templates {
		name := strings.TrimSpace(raw)
		if name == "" {
			continue
		}
		if !knownExploreTemplate(name) {
			return nil, fmt.Errorf("unknown explore template %q", name)
		}
		if !allowed[name] && !(name == "slow_disk" && cfg.Topology.CrashFS) {
			return nil, fmt.Errorf("explore template %q is illegal for this cluster", name)
		}
		want[name] = true
	}
	if len(want) == 0 {
		return nil, fmt.Errorf("no explore templates selected")
	}
	var out []string
	for _, name := range exploreTemplateOrder {
		if want[name] {
			out = append(out, name)
		}
	}
	return out, nil
}

func templatesAuto(templates []string) bool {
	if len(templates) == 0 {
		return true
	}
	if len(templates) == 1 && (strings.TrimSpace(templates[0]) == "" || strings.TrimSpace(templates[0]) == "auto") {
		return true
	}
	return false
}

func knownExploreTemplate(name string) bool {
	for _, known := range exploreTemplateOrder {
		if known == name {
			return true
		}
	}
	return false
}

func applicableExploreTemplates(cfg *YAMLScenarioConfig, corruptGlob string) []string {
	n := exploreNodeCount(cfg)
	var out []string
	if len(cfg.Nemesis.Actions) > 0 {
		out = append(out, "base")
	}
	if n >= 1 {
		out = append(out, "kill_node", "pause_node")
	}
	if cfg.Topology.CrashFS {
		out = append(out, "power_cut")
	}
	if n >= 1 && cfg.Topology.CrashFS {
		out = append(out, "disk_error_enospc")
	}
	if n >= 1 && cfg.Topology.CrashFS && cfg.Topology.CrashFSIOMode == string(crashfs.IOModeDirect) {
		out = append(out, "corrupt_read")
	}
	if n >= 2 {
		out = append(out, "cut_link", "partition_and_kill")
	}
	if n >= 3 && strings.TrimSpace(corruptGlob) != "" {
		out = append(out, "kill_corrupt_bitflip", "kill_corrupt_truncate")
	}
	return out
}

func exploreNodeCount(cfg *YAMLScenarioConfig) int {
	if cfg == nil {
		return 0
	}
	if n := len(cfg.Topology.clusterIndices()); n > 0 {
		return n
	}
	return cfg.Topology.Nodes
}

func synthesizeExploreActions(cfg *YAMLScenarioConfig, template, corruptGlob string) ([]yamlNemesisAction, error) {
	leader := "random"
	if strings.TrimSpace(cfg.Nemesis.NodeFile) != "" {
		leader = "leader"
	}
	switch template {
	case "base":
		return append([]yamlNemesisAction(nil), cfg.Nemesis.Actions...), nil
	case "kill_node":
		return []yamlNemesisAction{
			{Type: "kill_node", Target: "random", RestartDelay: "2s", Weight: 1},
			{Type: "kill_node", Target: leader, RestartDelay: "2s", Weight: 1},
		}, nil
	case "pause_node":
		return []yamlNemesisAction{
			{Type: "pause_node", Target: "random", Scope: "single", PauseDuration: "2s", Weight: 1},
			{Type: "pause_node", Target: leader, Scope: "single", PauseDuration: "2s", Weight: 1},
		}, nil
	case "power_cut":
		return []yamlNemesisAction{
			{Type: "power_cut", Target: "random", Scope: "single", RestartDelay: "2s", Weight: 1},
		}, nil
	case "disk_error_enospc":
		return []yamlNemesisAction{{
			Type:     "disk_error",
			Target:   "random",
			Error:    "enospc",
			Ops:      []string{"write", "fsync"},
			Duration: "4s",
			Weight:   1,
		}}, nil
	case "slow_disk":
		return []yamlNemesisAction{{
			Type:     "slow_disk",
			Target:   "random",
			Ops:      []string{"write", "fsync"},
			Latency:  "50ms",
			Duration: "4s",
			Weight:   1,
		}}, nil
	case "corrupt_read":
		bits := 1
		prob := 1.0
		return []yamlNemesisAction{{
			Type:        "corrupt_read",
			Target:      "random",
			Duration:    "4s",
			Mode:        "flip",
			Bits:        &bits,
			Probability: &prob,
			Weight:      1,
		}}, nil
	case "cut_link":
		return isolateReplicaCuts(cfg), nil
	case "partition_and_kill":
		actions := isolateReplicaCuts(cfg)
		actions = append(actions, yamlNemesisAction{Type: "kill_node", Target: "0", RestartDelay: "2s", Weight: 1})
		return actions, nil
	case "kill_corrupt_bitflip":
		return []yamlNemesisAction{{
			Type:         "kill_node",
			Target:       "0",
			RestartDelay: "2s",
			Weight:       1,
			Corrupt:      &yamlCorruptSpec{Mode: "bitflip", Glob: strings.TrimSpace(corruptGlob)},
		}}, nil
	case "kill_corrupt_truncate":
		return []yamlNemesisAction{{
			Type:         "kill_node",
			Target:       "0",
			RestartDelay: "2s",
			Weight:       1,
			Corrupt:      &yamlCorruptSpec{Mode: "truncate", Glob: strings.TrimSpace(corruptGlob)},
		}}, nil
	default:
		return nil, fmt.Errorf("unknown explore template %q", template)
	}
}

func isolateReplicaCuts(cfg *YAMLScenarioConfig) []yamlNemesisAction {
	n := exploreNodeCount(cfg)
	var actions []yamlNemesisAction
	for i := 1; i < n; i++ {
		actions = append(actions, yamlNemesisAction{
			Type:      "cut_link",
			From:      "0",
			To:        fmt.Sprintf("%d", i),
			Mode:      "blackhole",
			Direction: "both",
			Weight:    1,
		})
	}
	actions = append(actions, yamlNemesisAction{Type: "heal_all", Weight: 1})
	return actions
}

func writeExploreSummary(dir string, summary ExploreSummary) error {
	if summary.Trials == nil {
		summary.Trials = []ExploreTrialRecord{}
	}
	body, err := json.MarshalIndent(summary, "", "  ")
	if err != nil {
		return err
	}
	body = append(body, '\n')
	tmp, err := os.CreateTemp(dir, "summary-*.json")
	if err != nil {
		return err
	}
	tmpName := tmp.Name()
	ok := false
	defer func() {
		if !ok {
			_ = os.Remove(tmpName)
		}
	}()
	if _, err := tmp.Write(body); err != nil {
		_ = tmp.Close()
		return err
	}
	if err := tmp.Close(); err != nil {
		return err
	}
	if err := os.Rename(tmpName, filepath.Join(dir, "summary.json")); err != nil {
		return err
	}
	ok = true
	return nil
}

func replaceDir(src, dst string) error {
	src = filepath.Clean(src)
	dst = filepath.Clean(dst)
	if src == dst {
		return nil
	}
	if err := os.RemoveAll(dst); err != nil {
		return err
	}
	if err := os.Rename(src, dst); err == nil {
		return nil
	}
	if err := copyDir(src, dst); err != nil {
		return err
	}
	return os.RemoveAll(src)
}

func copyDir(src, dst string) error {
	return filepath.Walk(src, func(path string, info os.FileInfo, err error) error {
		if err != nil {
			return err
		}
		rel, err := filepath.Rel(src, path)
		if err != nil {
			return err
		}
		target := filepath.Join(dst, rel)
		if info.IsDir() {
			return os.MkdirAll(target, 0o755)
		}
		body, err := os.ReadFile(path)
		if err != nil {
			return err
		}
		if err := os.MkdirAll(filepath.Dir(target), 0o755); err != nil {
			return err
		}
		return os.WriteFile(target, body, info.Mode())
	})
}

func errorSummary(opts ExploreOptions, scenario, msg string) ExploreSummary {
	return ExploreSummary{
		Status:   ExploreError,
		ExitCode: exploreExitError,
		Scenario: scenario,
		BaseSeed: opts.BaseSeed,
		Error:    msg,
		Trials:   []ExploreTrialRecord{},
	}
}

package engine

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"strings"

	"gopkg.in/yaml.v3"
)

// LiveExploreRunner executes real YAML trials, shrink, and replay.
type LiveExploreRunner struct {
	TargetFlag string
}

func (r LiveExploreRunner) RunTrial(ctx context.Context, req TrialRequest) TrialResult {
	if req.Config == nil {
		return TrialResult{Outcome: OutcomeInfraError, Err: fmt.Errorf("trial config is missing")}
	}
	if err := os.MkdirAll(req.OutDir, 0o755); err != nil {
		return TrialResult{Outcome: OutcomeInfraError, Err: err}
	}
	scenarioPath := filepath.Join(req.OutDir, "scenario.yaml")
	canonicalizeExploreConfig(req.Config, req.ScenarioPath)
	body, err := yaml.Marshal(req.Config)
	if err != nil {
		return TrialResult{Outcome: OutcomeInfraError, ArtifactDir: req.OutDir, Err: err}
	}
	if err := os.WriteFile(scenarioPath, body, 0o644); err != nil {
		return TrialResult{Outcome: OutcomeInfraError, ArtifactDir: req.OutDir, Err: err}
	}
	adapter, err := LoadYAMLTarget(scenarioPath)
	if err != nil {
		return TrialResult{Outcome: OutcomeInfraError, ArtifactDir: req.OutDir, Err: err}
	}
	if err := adapter.checkCrashFSSupport(); err != nil {
		return TrialResult{Outcome: OutcomeInfraError, ArtifactDir: req.OutDir, Err: err}
	}
	if err := adapter.preflightWorkloadExecs(); err != nil {
		return TrialResult{Outcome: OutcomeInfraError, ArtifactDir: req.OutDir, Err: err}
	}
	bin, _, err := adapter.ResolveBinary(r.TargetFlag)
	if err != nil {
		return TrialResult{Outcome: OutcomeInfraError, ArtifactDir: req.OutDir, Err: err}
	}
	result, err := runAdapterTrialContext(ctx, adapter, req.Seed, bin, true)
	if err != nil {
		return TrialResult{Outcome: OutcomeInfraError, ArtifactDir: req.OutDir, Err: err}
	}
	facts := collectReplayFacts(result, bin)
	if err := writeReplayBundle(req.OutDir, scenarioPath, bin, adapter.Name(), req.Seed, facts); err != nil {
		if !result.unmountFailed {
			_ = os.RemoveAll(result.dir)
		}
		return TrialResult{Outcome: OutcomeInfraError, ArtifactDir: req.OutDir, Verdict: result.verdict, Err: err}
	}
	if err := copyTrialLogs(req.OutDir, result.dir, facts.Topology); err != nil {
		if !result.unmountFailed {
			_ = os.RemoveAll(result.dir)
		}
		return TrialResult{Outcome: OutcomeInfraError, ArtifactDir: req.OutDir, Verdict: result.verdict, Err: err}
	}
	if !result.unmountFailed {
		_ = os.RemoveAll(result.dir)
	}
	outcome := OutcomeViolation
	if result.verdict == "PASS" {
		outcome = OutcomePass
	}
	return TrialResult{
		Outcome:     outcome,
		Verdict:     result.verdict,
		ArtifactDir: req.OutDir,
		ActionCount: len(shrinkableFaults(result.nemesis)),
	}
}

func (r LiveExploreRunner) Shrink(ctx context.Context, artifactDir string, outDir string) ShrinkResult {
	artifactDir = filepath.Clean(artifactDir)
	outDir = filepath.Clean(outDir)
	b, err := openReplayBundle(artifactDir)
	if err != nil {
		return ShrinkResult{Err: err}
	}
	scenario := filepath.Join(artifactDir, "scenario.yaml")
	adapter, err := LoadYAMLTarget(scenario)
	if err != nil {
		return ShrinkResult{Err: err}
	}
	events, err := loadNemesisEvents(artifactDir)
	if err != nil {
		return ShrinkResult{Err: err}
	}
	bin, _, err := adapter.ResolveBinary(r.TargetFlag)
	if err != nil {
		return ShrinkResult{Err: err}
	}
	faults := shrinkableFaults(events)
	in := shrinkInput{
		out:          outDir,
		scenarioPath: scenario,
		binaryPath:   bin,
		targetName:   b.Target.Name,
		seed:         b.Seed,
		verdict:      b.Verdict,
		faults:       faults,
		noKill:       b.NoKill,
		ctx:          ctx,
	}
	if in.targetName == "" {
		in.targetName = adapter.Name()
	}
	rep, err := executeShrink(in, 3, func(events []NemesisEvent, call shrinkCall) (string, shrinkObservation, error) {
		verdict, obs, err := adapter.runShrinkTrial(ctx, call.Seed, bin, !b.NoKill, events)
		if b.CheckReason != "" && obs.facts.CheckReason != b.CheckReason {
			verdict = ""
		}
		return verdict, obs, err
	})
	if err != nil {
		return ShrinkResult{OriginalActions: len(faults), Err: err}
	}
	return ShrinkResult{
		ArtifactDir:     rep.out,
		OriginalActions: rep.before,
		ShrunkActions:   rep.after,
		Reduced:         rep.after < rep.before,
	}
}

func (r LiveExploreRunner) Replay(ctx context.Context, artifactDir string, repeat int, outDir string) ReplayResult {
	if repeat <= 0 {
		return ReplayResult{}
	}
	artifactDir = filepath.Clean(artifactDir)
	b, err := openReplayBundle(artifactDir)
	if err != nil {
		return ReplayResult{Err: err}
	}
	scenario := filepath.Join(artifactDir, "scenario.yaml")
	adapter, err := LoadYAMLTarget(scenario)
	if err != nil {
		return ReplayResult{Err: err}
	}
	if adapter.nemesisActive() {
		events, err := loadNemesisEvents(artifactDir)
		if err != nil {
			return ReplayResult{Err: err}
		}
		adapter.replaySchedule = &events
	}
	if err := adapter.checkCrashFSSupport(); err != nil {
		return ReplayResult{Err: err}
	}
	if err := adapter.preflightWorkloadExecs(); err != nil {
		return ReplayResult{Err: err}
	}
	bin, _, err := adapter.ResolveBinary(r.TargetFlag)
	if err != nil {
		return ReplayResult{Err: err}
	}
	if err := os.MkdirAll(outDir, 0o755); err != nil {
		return ReplayResult{Err: err}
	}
	pinNode := adapter.isolatePinsNode()
	hits := 0
	verdicts := make([]string, 0, repeat)
	for attempt := 1; attempt <= repeat; attempt++ {
		if ctx.Err() != nil {
			return ReplayResult{Runs: attempt - 1, Reproduced: hits, Verdicts: verdicts, Err: ctx.Err()}
		}
		if adapter.replaySchedule != nil {
			cp := append([]NemesisEvent(nil), (*adapter.replaySchedule)...)
			adapter.replaySchedule = &cp
		}
		result, err := runAdapterTrialContext(ctx, adapter, b.Seed, bin, !b.NoKill)
		if err != nil {
			return ReplayResult{Runs: attempt - 1, Reproduced: hits, Verdicts: verdicts, Err: err}
		}
		facts := collectReplayFacts(result, bin)
		if !result.unmountFailed {
			_ = os.RemoveAll(result.dir)
		}
		verdicts = append(verdicts, result.verdict)
		if replayMatches(b, facts, pinNode) == nil {
			hits++
		}
	}
	return ReplayResult{Runs: repeat, Reproduced: hits, Verdicts: verdicts}
}

// canonicalizeExploreConfig rewrites relative helper, binary, worker, and
// script paths to absolute paths resolved from the original scenario file.
func canonicalizeExploreConfig(cfg *YAMLScenarioConfig, scenarioPath string) {
	if cfg == nil {
		return
	}
	cfg.Binary.Default = canonicalizeHelperPath(cfg.Binary.Default, scenarioPath)
	for i, extra := range cfg.Binary.Extra {
		cfg.Binary.Extra[i] = canonicalizeHelperPath(extra, scenarioPath)
	}
	cfg.Topology.Start = canonicalizeHelperArgv(cfg.Topology.Start, scenarioPath)
	cfg.Topology.Ready.Command = canonicalizeHelperArgv(cfg.Topology.Ready.Command, scenarioPath)
	for i := range cfg.Topology.Roles {
		cfg.Topology.Roles[i].Binary = canonicalizeHelperPath(cfg.Topology.Roles[i].Binary, scenarioPath)
		cfg.Topology.Roles[i].Start = canonicalizeHelperArgv(cfg.Topology.Roles[i].Start, scenarioPath)
		cfg.Topology.Roles[i].Ready.Command = canonicalizeHelperArgv(cfg.Topology.Roles[i].Ready.Command, scenarioPath)
	}
	cfg.Workload.Cmd = canonicalizeHelperArgv(cfg.Workload.Cmd, scenarioPath)
	cfg.Workload.Exec.Command = canonicalizeHelperArgv(cfg.Workload.Exec.Command, scenarioPath)
	cfg.Workload.Exec.Put = canonicalizeHelperArgv(cfg.Workload.Exec.Put, scenarioPath)
	cfg.Workload.Exec.Get = canonicalizeHelperArgv(cfg.Workload.Exec.Get, scenarioPath)
	cfg.Workload.Exec.Cas = canonicalizeHelperArgv(cfg.Workload.Exec.Cas, scenarioPath)
	cfg.Workload.Exec.TransferCmd = canonicalizeHelperArgv(cfg.Workload.Exec.TransferCmd, scenarioPath)
	cfg.Workload.Exec.ReadAllCmd = canonicalizeHelperArgv(cfg.Workload.Exec.ReadAllCmd, scenarioPath)
	cfg.Check.Command.Command = canonicalizeHelperArgv(cfg.Check.Command.Command, scenarioPath)
	if cfg.Check.Convergence != nil {
		cfg.Check.Convergence.Cmd = canonicalizeHelperArgv(cfg.Check.Convergence.Cmd, scenarioPath)
	}
	for i := range cfg.Nemesis.Actions {
		cfg.Nemesis.Actions[i].Cmd = canonicalizeHelperArgv(cfg.Nemesis.Actions[i].Cmd, scenarioPath)
		cfg.Nemesis.Actions[i].HealCmd = canonicalizeHelperArgv(cfg.Nemesis.Actions[i].HealCmd, scenarioPath)
	}
	for i := range cfg.Steps {
		cfg.Steps[i].Command = canonicalizeHelperArgv(cfg.Steps[i].Command, scenarioPath)
	}
	for name, ctl := range cfg.Controls {
		ctl.PlantDir = canonicalizeHelperPath(ctl.PlantDir, scenarioPath)
		cfg.Controls[name] = ctl
	}
}

func canonicalizeHelperArgv(args []string, scenarioPath string) []string {
	if len(args) == 0 {
		return args
	}
	out := append([]string(nil), args...)
	for i := range out {
		out[i] = canonicalizeHelperPath(out[i], scenarioPath)
	}
	return out
}

func canonicalizeHelperPath(arg, scenarioPath string) string {
	if arg == "" || strings.Contains(arg, "{{") || strings.Contains(arg, "${") {
		return arg
	}
	resolved := anchorYAMLRelative(arg, scenarioPath)
	if filepath.IsAbs(resolved) {
		return resolved
	}
	return arg
}

// PrepareLiveExplore resolves the scenario binary and runs scenario controls.
func PrepareLiveExplore(ctx context.Context, scenarioPath, targetFlag string) error {
	adapter, err := LoadYAMLTarget(scenarioPath)
	if err != nil {
		return err
	}
	if err := adapter.checkCrashFSSupport(); err != nil {
		return err
	}
	if err := adapter.preflightWorkloadExecs(); err != nil {
		return err
	}
	bin, _, err := adapter.ResolveBinary(targetFlag)
	if err != nil {
		return err
	}
	for _, name := range adapter.Controls() {
		if err := runAdapterControl(ctx, adapter, name, 1, bin); err != nil {
			return fmt.Errorf("control %s: %w", name, err)
		}
	}
	return nil
}

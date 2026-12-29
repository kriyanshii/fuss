package engine

import (
	"context"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

func TestBuildExploreTemplatesByClusterCapabilities(t *testing.T) {
	one := loadExploreFixture(t, "name: one\ntopology: {nodes: 1}\n")
	got, err := BuildExploreTemplates(one, nil, "")
	if err != nil {
		t.Fatal(err)
	}
	assertTemplateSet(t, got, []string{"kill_node", "pause_node"})

	crash := loadExploreFixture(t, "name: crash\ntopology: {nodes: 1, crash_fs: true}\n")
	got, err = BuildExploreTemplates(crash, []string{"auto"}, "")
	if err != nil {
		t.Fatal(err)
	}
	assertTemplateSet(t, got, []string{"kill_node", "pause_node", "power_cut", "disk_error_enospc"})

	three := loadExploreFixture(t, "name: three\ntopology: {nodes: 3}\nnemesis: {duration: 1s, interval: 1s, actions: [{type: heal_all}]}\n")
	got, err = BuildExploreTemplates(three, nil, "")
	if err != nil {
		t.Fatal(err)
	}
	assertTemplateSet(t, got, []string{"base", "kill_node", "pause_node", "cut_link", "partition_and_kill"})

	got, err = BuildExploreTemplates(three, nil, "*.blk")
	if err != nil {
		t.Fatal(err)
	}
	assertTemplateSet(t, got, []string{"base", "kill_node", "pause_node", "cut_link", "partition_and_kill", "kill_corrupt_bitflip", "kill_corrupt_truncate"})

	if _, err := BuildExploreTemplates(one, []string{"cut_link"}, ""); err == nil {
		t.Fatal("cut_link on a 1-node target should fail")
	}
	if _, err := BuildExploreTemplates(one, []string{"power_cut"}, ""); err == nil {
		t.Fatal("power_cut without crashfs should fail")
	}
	if _, err := BuildExploreTemplates(three, []string{"kill_corrupt_bitflip"}, ""); err == nil {
		t.Fatal("kill_corrupt_bitflip without --corrupt-glob should fail")
	}
	two := loadExploreFixture(t, "name: two\ntopology: {nodes: 2}\n")
	if _, err := BuildExploreTemplates(two, []string{"kill_corrupt_truncate"}, "*.blk"); err == nil {
		t.Fatal("kill_corrupt_truncate on fewer than 3 nodes should fail")
	}

	threeCrash := loadExploreFixture(t, "name: three-crash\ntopology: {nodes: 3, crash_fs: true}\nnemesis: {duration: 1s, interval: 1s, actions: [{type: heal_all}]}\n")
	got, err = BuildExploreTemplates(threeCrash, nil, "")
	if err != nil {
		t.Fatal(err)
	}
	assertTemplateSet(t, got, []string{"base", "kill_node", "pause_node", "power_cut", "disk_error_enospc", "cut_link", "partition_and_kill"})

	got, err = BuildExploreTemplates(threeCrash, []string{"disk_error_enospc"}, "")
	if err != nil {
		t.Fatal(err)
	}
	assertTemplateSet(t, got, []string{"disk_error_enospc"})

	twoCrash := loadExploreFixture(t, "name: two-crash\ntopology: {nodes: 2, crash_fs: true}\n")
	got, err = BuildExploreTemplates(twoCrash, nil, "")
	if err != nil {
		t.Fatal(err)
	}
	assertTemplateSet(t, got, []string{"kill_node", "pause_node", "power_cut", "disk_error_enospc", "cut_link", "partition_and_kill"})

	for _, cfg := range []*YAMLScenarioConfig{one, two, three} {
		got, err = BuildExploreTemplates(cfg, nil, "")
		if err != nil {
			t.Fatal(err)
		}
		for _, name := range got {
			if name == "disk_error_enospc" {
				t.Fatalf("disk_error_enospc included for unsupported scenario %q: %v", cfg.Name, got)
			}
		}
	}

	unsupported := []struct {
		name string
		cfg  *YAMLScenarioConfig
	}{
		{"1-node", one},
		{"2-node", two},
		{"3-node without crashfs", three},
	}
	for _, tc := range unsupported {
		_, err := BuildExploreTemplates(tc.cfg, []string{"disk_error_enospc"}, "")
		if err == nil {
			t.Fatalf("explicit disk_error_enospc on %s should fail", tc.name)
		}
		if !strings.Contains(err.Error(), "disk_error_enospc") || !strings.Contains(err.Error(), "illegal") {
			t.Fatalf("explicit disk_error_enospc on %s: %v", tc.name, err)
		}
	}
}

func TestCheckExploreTemplatesDiskErrorEnospcFailsBeforeControls(t *testing.T) {
	unsupported := []string{
		writeExploreScenario(t, "name: one\ntopology: {nodes: 1}\n"),
		writeExploreScenario(t, "name: two\ntopology: {nodes: 2}\n"),
		writeExploreScenario(t, "name: three\ntopology: {nodes: 3}\n"),
	}
	for _, path := range unsupported {
		err := CheckExploreTemplates(path, []string{"disk_error_enospc"}, "")
		if err == nil {
			t.Fatalf("%s: explicit disk_error_enospc should fail", path)
		}
		if !strings.Contains(err.Error(), "disk_error_enospc") || !strings.Contains(err.Error(), "illegal") {
			t.Fatalf("%s: %v", path, err)
		}
	}
	ok := writeExploreScenario(t, "name: three-crash\ntopology: {nodes: 3, crash_fs: true}\n")
	if err := CheckExploreTemplates(ok, []string{"disk_error_enospc"}, ""); err != nil {
		t.Fatal(err)
	}
	oneCrash := writeExploreScenario(t, "name: one-crash\ntopology: {nodes: 1, crash_fs: true}\n")
	if err := CheckExploreTemplates(oneCrash, []string{"disk_error_enospc"}, ""); err != nil {
		t.Fatal(err)
	}
	if err := CheckExploreTemplates(oneCrash, []string{"slow_disk"}, ""); err != nil {
		t.Fatal(err)
	}
	auto, err := BuildExploreTemplates(loadExploreFixture(t, "name: one-crash\ntopology: {nodes: 1, crash_fs: true}\n"), nil, "")
	if err != nil {
		t.Fatal(err)
	}
	for _, name := range auto {
		if name == "slow_disk" {
			t.Fatalf("slow_disk must stay opt-in, got %v", auto)
		}
	}
}

func TestExploreAllPassHitsMaxTrialsAndCleansArtifacts(t *testing.T) {
	scenario := writeExploreScenario(t, "name: pass\ntopology: {nodes: 1}\n")
	out := t.TempDir()
	runner := &fakeExploreRunner{pass: true}
	opts := ExploreOptions{MaxTrials: 3, BaseSeed: 1, OutDir: out, Repeat: 10, Now: frozenNow()}
	summary, err := Explore(context.Background(), scenario, opts, runner)
	if err != nil {
		t.Fatal(err)
	}
	if summary.Status != ExploreClean || summary.ExitCode != 0 || summary.TrialsRun != 3 {
		t.Fatalf("summary = %+v", summary)
	}
	if runner.shrinkCalls != 0 || runner.replayCalls != 0 {
		t.Fatalf("shrink=%d replay=%d, want 0", runner.shrinkCalls, runner.replayCalls)
	}
	for i := 0; i < 3; i++ {
		if _, err := os.Stat(filepath.Join(out, fmt.Sprintf("trial-%d", i))); !os.IsNotExist(err) {
			t.Fatalf("passing trial-%d was kept", i)
		}
	}
	readSummaryFile(t, out)

	keepOut := t.TempDir()
	keepRunner := &fakeExploreRunner{pass: true}
	keepOpts := opts
	keepOpts.OutDir = keepOut
	keepOpts.KeepPassing = true
	if _, err := Explore(context.Background(), scenario, keepOpts, keepRunner); err != nil {
		t.Fatal(err)
	}
	for i := 0; i < 3; i++ {
		if _, err := os.Stat(filepath.Join(keepOut, fmt.Sprintf("trial-%d", i))); err != nil {
			t.Fatalf("KeepPassing trial-%d: %v", i, err)
		}
	}
}

func TestExploreBudgetCapStopsSweepDeterministically(t *testing.T) {
	scenario := writeExploreScenario(t, "name: budget\ntopology: {nodes: 1}\n")
	clock := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	now := func() time.Time { return clock }
	runner := &fakeExploreRunner{
		pass: true,
		afterRun: func() {
			clock = clock.Add(2 * time.Minute)
		},
	}
	summary, err := Explore(context.Background(), scenario, ExploreOptions{
		Budget:    5 * time.Minute,
		MaxTrials: 20,
		BaseSeed:  1,
		OutDir:    t.TempDir(),
		Now:       now,
	}, runner)
	if err != nil {
		t.Fatal(err)
	}
	if summary.Status != ExploreClean || summary.ExitCode != 0 || summary.TrialsRun != 3 {
		t.Fatalf("summary = %+v, want 3 clean trials", summary)
	}
}

func TestExploreStopsOnFirstFailureShrinksBeforeReplay(t *testing.T) {
	scenario := writeExploreScenario(t, "name: fail\ntopology: {nodes: 3}\nnemesis: {duration: 1s, interval: 1s, actions: [{type: heal_all}]}\n")
	out := t.TempDir()
	runner := &fakeExploreRunner{failAt: 2, shrinkOK: true, reproduced: 4}
	summary, err := Explore(context.Background(), scenario, ExploreOptions{
		MaxTrials: 10,
		BaseSeed:  1,
		OutDir:    out,
		Repeat:    10,
		Now:       frozenNow(),
	}, runner)
	if err != nil {
		t.Fatal(err)
	}
	failing := filepath.Join(out, "failing")
	shrunk := filepath.Join(out, "shrunk")
	want := []string{"run:0", "run:1", "run:2", "shrink:" + failing, "replay:" + shrunk + ":10"}
	if strings.Join(runner.calls, ",") != strings.Join(want, ",") {
		t.Fatalf("calls = %v, want %v", runner.calls, want)
	}
	if summary.Status != ExploreReproducible || summary.ExitCode != 1 {
		t.Fatalf("summary = %+v", summary)
	}
	if summary.WinningSeed != 3 {
		t.Fatalf("winning seed = %d, want 3", summary.WinningSeed)
	}
}

func TestExploreFlakyViolationReturnsExitCode2(t *testing.T) {
	scenario := writeExploreScenario(t, "name: flaky\ntopology: {nodes: 1}\n")
	out := t.TempDir()
	runner := &fakeExploreRunner{failAt: 0, shrinkOK: true, reproduced: 0}
	summary, err := Explore(context.Background(), scenario, ExploreOptions{
		MaxTrials: 5,
		BaseSeed:  1,
		OutDir:    out,
		Repeat:    10,
		Now:       frozenNow(),
	}, runner)
	if err != nil {
		t.Fatal(err)
	}
	if summary.Status != ExploreFlaky || summary.ExitCode != 2 {
		t.Fatalf("summary = %+v", summary)
	}
	if _, err := os.Stat(filepath.Join(out, "shrunk")); err != nil {
		t.Fatalf("shrunk artifact: %v", err)
	}
}

func TestExploreInfraErrorAbortsWithoutShrinking(t *testing.T) {
	scenario := writeExploreScenario(t, "name: infra\ntopology: {nodes: 1}\n")
	runner := &fakeExploreRunner{infra: true, infraAt: 0}
	summary, err := Explore(context.Background(), scenario, ExploreOptions{
		MaxTrials: 5,
		BaseSeed:  1,
		OutDir:    t.TempDir(),
		Repeat:    10,
		Now:       frozenNow(),
	}, runner)
	if err == nil {
		t.Fatal("expected infra error")
	}
	if summary.Status != ExploreError || summary.ExitCode != 3 {
		t.Fatalf("summary = %+v", summary)
	}
	if runner.shrinkCalls != 0 || runner.replayCalls != 0 {
		t.Fatalf("shrink=%d replay=%d, want 0", runner.shrinkCalls, runner.replayCalls)
	}
}

func TestExploreNoShrinkAndShrinkFallback(t *testing.T) {
	scenario := writeExploreScenario(t, "name: fallback\ntopology: {nodes: 1}\n")

	out := t.TempDir()
	runner := &fakeExploreRunner{failAt: 0, shrinkOK: true, reproduced: 1}
	summary, err := Explore(context.Background(), scenario, ExploreOptions{
		MaxTrials: 2,
		BaseSeed:  1,
		OutDir:    out,
		Repeat:    10,
		NoShrink:  true,
		Now:       frozenNow(),
	}, runner)
	if err != nil {
		t.Fatal(err)
	}
	failing := filepath.Join(out, "failing")
	if runner.replayDir != failing {
		t.Fatalf("NoShrink replay dir = %q, want %q", runner.replayDir, failing)
	}
	if runner.shrinkCalls != 0 {
		t.Fatalf("NoShrink shrink calls = %d", runner.shrinkCalls)
	}
	if summary.ExitCode != 1 {
		t.Fatalf("exit = %d", summary.ExitCode)
	}

	out2 := t.TempDir()
	runner2 := &fakeExploreRunner{failAt: 0, shrinkErr: fmt.Errorf("shrink failed"), reproduced: 1}
	summary, err = Explore(context.Background(), scenario, ExploreOptions{
		MaxTrials: 2,
		BaseSeed:  1,
		OutDir:    out2,
		Repeat:    10,
		Now:       frozenNow(),
	}, runner2)
	if err != nil {
		t.Fatal(err)
	}
	failing2 := filepath.Join(out2, "failing")
	if runner2.replayDir != failing2 {
		t.Fatalf("fallback replay dir = %q, want %q", runner2.replayDir, failing2)
	}
	if summary.ShrinkError == "" {
		t.Fatal("expected shrink_error in summary")
	}
}

func TestExploreZeroRepeatSkipsReplay(t *testing.T) {
	scenario := writeExploreScenario(t, "name: zero\ntopology: {nodes: 1}\n")
	runner := &fakeExploreRunner{failAt: 0, shrinkOK: true}
	summary, err := Explore(context.Background(), scenario, ExploreOptions{
		MaxTrials: 2,
		BaseSeed:  1,
		OutDir:    t.TempDir(),
		Repeat:    0,
		Now:       frozenNow(),
	}, runner)
	if err != nil {
		t.Fatal(err)
	}
	if runner.replayCalls != 0 {
		t.Fatalf("replay calls = %d", runner.replayCalls)
	}
	if summary.Status != ExploreReproducible || summary.ExitCode != 1 {
		t.Fatalf("summary = %+v", summary)
	}
}

func TestExploreDeterministicScheduleOrder(t *testing.T) {
	scenario := writeExploreScenario(t, "name: order\ntopology: {nodes: 3}\nnemesis: {duration: 1s, interval: 1s, actions: [{type: heal_all}]}\n")
	run := func() []string {
		runner := &fakeExploreRunner{pass: true}
		_, err := Explore(context.Background(), scenario, ExploreOptions{
			MaxTrials: 8,
			BaseSeed:  7,
			OutDir:    t.TempDir(),
			Now:       frozenNow(),
		}, runner)
		if err != nil {
			t.Fatal(err)
		}
		return runner.schedule
	}
	a, b := run(), run()
	if strings.Join(a, ",") != strings.Join(b, ",") {
		t.Fatalf("schedules differ: %v vs %v", a, b)
	}
	if len(a) != 8 {
		t.Fatalf("schedule len = %d", len(a))
	}
}

type fakeExploreRunner struct {
	pass        bool
	failAt      int
	infra       bool
	infraAt     int
	shrinkOK    bool
	shrinkErr   error
	reproduced  int
	afterRun    func()
	calls       []string
	schedule    []string
	shrinkCalls int
	replayCalls int
	replayDir   string
}

func (f *fakeExploreRunner) RunTrial(_ context.Context, req TrialRequest) TrialResult {
	f.calls = append(f.calls, fmt.Sprintf("run:%d", req.Index))
	f.schedule = append(f.schedule, fmt.Sprintf("%s:%d", req.Template, req.Seed))
	if err := os.MkdirAll(req.OutDir, 0o755); err != nil {
		return TrialResult{Outcome: OutcomeInfraError, Err: err}
	}
	_ = os.WriteFile(filepath.Join(req.OutDir, "marker"), []byte(req.Template), 0o644)
	if f.afterRun != nil {
		f.afterRun()
	}
	if f.infra && f.infraAt == req.Index {
		return TrialResult{Outcome: OutcomeInfraError, ArtifactDir: req.OutDir, Err: fmt.Errorf("missing binary")}
	}
	if !f.pass && req.Index == f.failAt {
		return TrialResult{Outcome: OutcomeViolation, Verdict: "NONLINEARIZABLE", ArtifactDir: req.OutDir, ActionCount: 3}
	}
	return TrialResult{Outcome: OutcomePass, Verdict: "PASS", ArtifactDir: req.OutDir}
}

func (f *fakeExploreRunner) Shrink(_ context.Context, artifactDir string, outDir string) ShrinkResult {
	f.shrinkCalls++
	f.calls = append(f.calls, "shrink:"+artifactDir)
	if f.shrinkErr != nil {
		return ShrinkResult{Err: f.shrinkErr}
	}
	if err := os.MkdirAll(outDir, 0o755); err != nil {
		return ShrinkResult{Err: err}
	}
	_ = os.WriteFile(filepath.Join(outDir, "marker"), []byte("shrunk"), 0o644)
	return ShrinkResult{ArtifactDir: outDir, OriginalActions: 3, ShrunkActions: 1, Reduced: true}
}

func (f *fakeExploreRunner) Replay(_ context.Context, artifactDir string, repeat int, _ string) ReplayResult {
	f.replayCalls++
	f.replayDir = artifactDir
	f.calls = append(f.calls, fmt.Sprintf("replay:%s:%d", artifactDir, repeat))
	return ReplayResult{Runs: repeat, Reproduced: f.reproduced, Verdicts: []string{"NONLINEARIZABLE"}}
}

func loadExploreFixture(t *testing.T, body string) *YAMLScenarioConfig {
	t.Helper()
	cfg, err := loadExploreScenario(writeExploreScenario(t, body))
	if err != nil {
		t.Fatal(err)
	}
	return cfg
}

func writeExploreScenario(t *testing.T, body string) string {
	t.Helper()
	path := filepath.Join(t.TempDir(), "scenario.yaml")
	if err := os.WriteFile(path, []byte(body), 0o644); err != nil {
		t.Fatal(err)
	}
	return path
}

func frozenNow() func() time.Time {
	now := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	return func() time.Time { return now }
}

func readSummaryFile(t *testing.T, dir string) ExploreSummary {
	t.Helper()
	body, err := os.ReadFile(filepath.Join(dir, "summary.json"))
	if err != nil {
		t.Fatal(err)
	}
	var summary ExploreSummary
	if err := json.Unmarshal(body, &summary); err != nil {
		t.Fatal(err)
	}
	return summary
}

func assertTemplateSet(t *testing.T, got, want []string) {
	t.Helper()
	if strings.Join(got, ",") != strings.Join(want, ",") {
		t.Fatalf("templates = %v, want %v", got, want)
	}
}

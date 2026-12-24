package main

import (
	"context"
	"os"
	"path/filepath"
	"testing"

	"github.com/kriyanshii/fuss/internal/engine"
)

func TestExploreCLIFlagValidationAndExitCodes(t *testing.T) {
	if code := runExploreWith([]string{"--budget", "0", "--max-trials", "0", "scenario.yaml"}, &cliFakeRunner{}); code != 3 {
		t.Fatalf("budget 0 max-trials 0: exit %d, want 3", code)
	}
	if code := runExploreWith([]string{"--repeat", "-1", "scenario.yaml"}, &cliFakeRunner{}); code != 3 {
		t.Fatalf("negative repeat: exit %d, want 3", code)
	}
	if code := runExploreWith([]string{}, &cliFakeRunner{}); code != 3 {
		t.Fatalf("missing scenario: exit %d, want 3", code)
	}

	scenario := writeCLIScenario(t)
	cases := []struct {
		name   string
		runner *cliFakeRunner
		want   int
	}{
		{"clean", &cliFakeRunner{}, 0},
		{"reproducible", &cliFakeRunner{fail: true, reproduced: 2}, 1},
		{"flaky", &cliFakeRunner{fail: true, reproduced: 0}, 2},
		{"error", &cliFakeRunner{infra: true}, 3},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			out := t.TempDir()
			code := runExploreWith([]string{"--max-trials", "2", "--out", out, "--repeat", "3", scenario}, tc.runner)
			if code != tc.want {
				t.Fatalf("exit %d, want %d", code, tc.want)
			}
		})
	}
}

type cliFakeRunner struct {
	fail       bool
	infra      bool
	reproduced int
}

func (f *cliFakeRunner) RunTrial(_ context.Context, req engine.TrialRequest) engine.TrialResult {
	_ = os.MkdirAll(req.OutDir, 0o755)
	if f.infra {
		return engine.TrialResult{Outcome: engine.OutcomeInfraError, ArtifactDir: req.OutDir, Err: os.ErrNotExist}
	}
	if f.fail {
		return engine.TrialResult{Outcome: engine.OutcomeViolation, Verdict: "NONLINEARIZABLE", ArtifactDir: req.OutDir, ActionCount: 2}
	}
	return engine.TrialResult{Outcome: engine.OutcomePass, Verdict: "PASS", ArtifactDir: req.OutDir}
}

func (f *cliFakeRunner) Shrink(_ context.Context, _ string, outDir string) engine.ShrinkResult {
	_ = os.MkdirAll(outDir, 0o755)
	return engine.ShrinkResult{ArtifactDir: outDir, OriginalActions: 2, ShrunkActions: 1, Reduced: true}
}

func (f *cliFakeRunner) Replay(_ context.Context, _ string, repeat int, _ string) engine.ReplayResult {
	return engine.ReplayResult{Runs: repeat, Reproduced: f.reproduced}
}

func writeCLIScenario(t *testing.T) string {
	t.Helper()
	path := filepath.Join(t.TempDir(), "scenario.yaml")
	if err := os.WriteFile(path, []byte("name: cli\ntopology: {nodes: 1}\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	return path
}

package main

import (
	"bytes"
	"context"
	"io"
	"os"
	"path/filepath"
	"strings"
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

func TestExploreCLIInvalidTemplatesSkipControls(t *testing.T) {
	path := filepath.Join(t.TempDir(), "scenario.yaml")
	body := `
name: ctl
binary:
  default: definitely-missing-fuss-explore-bin
topology:
  nodes: 1
controls:
  lost:
    plant_record: "x\n"
    expect_verdict: FAIL
`
	if err := os.WriteFile(path, []byte(body), 0o644); err != nil {
		t.Fatal(err)
	}
	stderr := captureStderr(t, func() {
		code := runExploreWith([]string{"--templates", "cut_link", "--max-trials", "1", "--out", t.TempDir(), path}, nil)
		if code != 3 {
			t.Fatalf("exit %d, want 3", code)
		}
	})
	if !strings.Contains(stderr, "cut_link") {
		t.Fatalf("stderr %q, want illegal template", stderr)
	}
	if strings.Contains(stderr, "definitely-missing-fuss-explore-bin") || strings.Contains(stderr, "control ") {
		t.Fatalf("controls ran before template validation: %q", stderr)
	}
}

func captureStderr(t *testing.T, fn func()) string {
	t.Helper()
	r, w, err := os.Pipe()
	if err != nil {
		t.Fatal(err)
	}
	old := os.Stderr
	os.Stderr = w
	defer func() { os.Stderr = old }()
	fn()
	if err := w.Close(); err != nil {
		t.Fatal(err)
	}
	var buf bytes.Buffer
	if _, err := io.Copy(&buf, r); err != nil {
		t.Fatal(err)
	}
	if err := r.Close(); err != nil {
		t.Fatal(err)
	}
	return buf.String()
}

func writeCLIScenario(t *testing.T) string {
	t.Helper()
	path := filepath.Join(t.TempDir(), "scenario.yaml")
	if err := os.WriteFile(path, []byte("name: cli\ntopology: {nodes: 1}\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	return path
}

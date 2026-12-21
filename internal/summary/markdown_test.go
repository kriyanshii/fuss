package summary

import (
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func TestRenderMarkdownGoldens(t *testing.T) {
	drops := 0
	cases := []struct {
		name   string
		report Report
	}{
		{
			name: "exit0_clean",
			report: Report{
				Scenario: "toykv-fsync.yaml", Mode: "sweep", ExitCode: 0,
				DurationMs: 1200, PassCount: 2,
				Trials: []TrialSummary{
					{Seed: 1, Verdict: "PASS", Label: "after_kill", Class: "pass", FaultActionFired: 1},
					{Seed: 2, Verdict: "PASS", Label: "after_kill", Class: "pass", FaultActionFired: 1},
				},
			},
		},
		{
			name: "exit0_zero_fault_warning",
			report: Report{
				Scenario: "idle.yaml", Mode: "sweep", ExitCode: 0,
				DurationMs: 400, PassCount: 1,
				Trials: []TrialSummary{
					{Seed: 1, Verdict: "PASS", Label: "no_fault", Class: "pass", FaultActionFired: 0, DroppedDirOps: &drops},
				},
			},
		},
		{
			name: "exit1_fail_and_unmet",
			report: Report{
				Scenario: "dkron-leader-pause.yaml", Mode: "sweep", ExitCode: 1,
				DurationMs: 252000, PassCount: 3, FailCount: 2,
				BundleDir: "bundles/sweep-a",
				Trials: []TrialSummary{
					{Seed: 1, Verdict: "LOST WRITE", Label: "after_kill", Detail: "acked key missing", Class: "fail", FaultActionFired: 3, BundlePath: "bundles/sweep-a/seed-1"},
					{Seed: 2, Verdict: "PASS", Label: "after_kill", Class: "pass", FaultActionFired: 3},
					{Seed: 3, Verdict: "NONLINEARIZABLE", Label: "after_heal", Detail: "stale read", Class: "fail", FaultActionFired: 3, BundlePath: "bundles/sweep-a/seed-3"},
					{Seed: 4, Verdict: "PASS", Label: "after_kill", Class: "pass", FaultActionFired: 3},
					{Seed: 5, Verdict: "PASS", Label: "after_kill", Class: "pass", FaultActionFired: 3},
				},
				Sometimes: []SometimesStat{
					{Name: "leader_failover_and_fault_overlap", Hits: 4, TotalTrials: 5, MinRequired: 1, Met: true},
					{Name: "follower_rejoin_during_partition", Hits: 0, TotalTrials: 5, MinRequired: 1, Met: false},
				},
			},
		},
		{
			name: "exit1_unmet_sometimes_only",
			report: Report{
				Scenario: "coverage.yaml", Mode: "sweep", ExitCode: 1,
				PassCount: 2,
				Trials: []TrialSummary{
					{Seed: 1, Verdict: "PASS", Class: "pass", FaultActionFired: 1},
					{Seed: 2, Verdict: "PASS", Class: "pass", FaultActionFired: 1},
				},
				Sometimes: []SometimesStat{
					{Name: "fault_during_inflight", Hits: 0, TotalTrials: 2, MinRequired: 1, Met: false},
				},
			},
		},
		{
			name: "exit3_control_broken",
			report: Report{
				Scenario: "toykv.yaml", Mode: "sweep", ExitCode: 3,
				ControlError: "broken-state self-check did not trigger LOST WRITE",
			},
		},
		{
			name: "exit4_inconclusive",
			report: Report{
				Scenario: "invariants.yaml", Mode: "sweep", ExitCode: 4, StrictExit: true,
				PassCount: 0, IncCount: 1,
				Trials: []TrialSummary{
					{Seed: 1, Verdict: "UNKNOWN", Label: "harness", Detail: "invariants_invalid_jsonl", Class: "inconclusive"},
				},
			},
		},
		{
			name: "replay_match",
			report: Report{
				Scenario: "bundles/seed-1", Mode: "replay", ExitCode: 0,
				ReplayBundle: "bundles/seed-1", SavedVerdict: "LOST WRITE", ReplayVerdict: "LOST WRITE", ReplayMatch: true,
			},
		},
		{
			name: "replay_mismatch",
			report: Report{
				Scenario: "bundles/seed-1", Mode: "replay", ExitCode: 1,
				ReplayBundle: "bundles/seed-1", SavedVerdict: "LOST WRITE", ReplayVerdict: "PASS", ReplayMatch: false,
			},
		},
		{
			name: "replay_repro_flaky",
			report: Report{
				Scenario: "bundles/seed-1", Mode: "replay", ExitCode: 0,
				ReplayBundle: "bundles/seed-1", SavedVerdict: "LOST WRITE", ReplayVerdict: "LOST WRITE", ReplayMatch: true,
				ReproHits: 2, ReproAttempts: 3, ReproRate: "2/3",
			},
		},
		{
			name: "replay_repro_deterministic",
			report: Report{
				Scenario: "bundles/seed-1", Mode: "replay", ExitCode: 0,
				ReplayBundle: "bundles/seed-1", SavedVerdict: "LOST WRITE", ReplayVerdict: "LOST WRITE", ReplayMatch: true,
				ReproHits: 3, ReproAttempts: 3, ReproRate: "3/3",
			},
		},
		{
			name: "regressions_pass",
			report: Report{
				Mode: "regressions", Manifest: "regressions.yaml", ExitCode: 0,
				LocksVerified: true, MatchedCount: 2, TotalCount: 2,
				Entries: []RegressionEntry{
					{ID: "pass-1", Scenario: "pass.yaml", Seed: 1, ExpectedVerdict: "PASS", ActualVerdict: "PASS", Status: "MATCH", Matched: true},
					{ID: "lost-1", Scenario: "lost.yaml", Seed: 1, ExpectedVerdict: "LOST WRITE", ActualVerdict: "LOST WRITE", Status: "MATCH", Matched: true},
				},
			},
		},
		{
			name: "regressions_fail",
			report: Report{
				Mode: "regressions", Manifest: "regressions.yaml", ExitCode: 1,
				LocksVerified: true, MatchedCount: 0, TotalCount: 1, FaultsFired: 1,
				Entries: []RegressionEntry{
					{ID: "lost-as-pass", Scenario: "lost.yaml", Seed: 1, ExpectedVerdict: "PASS", ActualVerdict: "LOST WRITE", Status: "MISMATCH", FaultActionFired: 1, Detail: "acked key missing"},
				},
			},
		},
		{
			name: "regressions_tamper",
			report: Report{
				Mode: "regressions", Manifest: "regressions.yaml", ExitCode: 3,
				Tampered: []TamperFile{{
					Path: "pass.yaml", Expected: "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",
					Actual: "bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb",
				}},
			},
		},
		{
			name: "regressions_inconclusive",
			report: Report{
				Mode: "regressions", Manifest: "regressions.yaml", ExitCode: 4, StrictExit: true,
				LocksVerified: true, MatchedCount: 0, TotalCount: 1,
				Entries: []RegressionEntry{
					{ID: "incon-1", Scenario: "incon.yaml", Seed: 1, ExpectedVerdict: "PASS", ActualVerdict: "UNAVAILABLE", Status: "MISMATCH", Detail: "eventually_available"},
				},
			},
		},
		{
			name: "truncate_over_10_failing_seeds",
			report: Report{
				Scenario: "many.yaml", Mode: "sweep", ExitCode: 1, FailCount: 12,
				Trials: failingTrials(12),
			},
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			got := RenderMarkdown(tc.report)
			path := filepath.Join("testdata", tc.name+".golden")
			want, err := os.ReadFile(path)
			if err != nil {
				t.Fatal(err)
			}
			if got != string(want) {
				t.Fatalf("markdown mismatch\nGOT:\n%s\nWANT:\n%s", got, want)
			}
		})
	}
}

func TestReplayMarkdownKeepsSpecialBundlePath(t *testing.T) {
	got := RenderMarkdown(Report{
		Scenario: "bundle", Mode: "replay", ExitCode: 0,
		ReplayBundle: "bundles/a|b`c", SavedVerdict: "PASS", ReplayVerdict: "PASS", ReplayMatch: true,
	})
	if !strings.Contains(got, "| Saved verdict | Replayed verdict | Match | Exit |\n") {
		t.Fatalf("missing replay table header:\n%s", got)
	}
	if !strings.Contains(got, "| `PASS` | `PASS` | `match` | `0` |\n") {
		t.Fatalf("broken replay table row:\n%s", got)
	}
	if strings.Contains(got, "| Command |") || strings.Contains(got, "|---|---|---|---:|---|") {
		t.Fatalf("replay table still has a command column:\n%s", got)
	}
	wantCmd := "fuss -replay-bundle 'bundles/a|b`c' -json"
	if !strings.Contains(got, "```bash\n"+wantCmd+"\n```\n") {
		t.Fatalf("missing verbatim replay command:\n%s", got)
	}
}

func TestReplayMarkdownFenceSurvivesTripleBackticks(t *testing.T) {
	got := RenderMarkdown(Report{
		Scenario: "bundle", Mode: "replay", ExitCode: 1,
		ReplayBundle: "bundles/a```b", SavedVerdict: "LOST WRITE", ReplayVerdict: "PASS", ReplayMatch: false,
	})
	wantCmd := "fuss -replay-bundle 'bundles/a```b' -json"
	if !strings.Contains(got, "~~~~bash\n"+wantCmd+"\n~~~~\n") {
		t.Fatalf("triple-backtick path did not use a tilde fence:\n%s", got)
	}
}

func TestCapMarkdownClosesOpenFenceAndDetails(t *testing.T) {
	var b strings.Builder
	b.WriteString("<details>\n<summary>Copy-paste replay commands</summary>\n\n```bash\n")
	for b.Len() < maxMarkdownBytes+4096 {
		b.WriteString("./fuss -replay-bundle 'bundles/seed-1' -json\n")
	}
	out := capMarkdown(b.String())
	if len(out) > maxMarkdownBytes {
		t.Fatalf("len=%d exceeds 64 KiB", len(out))
	}
	if countBacktickFenceLines(out)%2 != 0 {
		t.Fatalf("odd fence count in truncated markdown:\n%s", out[len(out)-80:])
	}
	if strings.Count(out, "<details>") != strings.Count(out, "</details>") {
		t.Fatalf("unbalanced details tags:\n%s", out[len(out)-80:])
	}
	if !strings.Contains(out, "truncated at 64 KiB") {
		t.Fatalf("missing truncation notice")
	}
}

func TestRenderMarkdownEscapesTableCells(t *testing.T) {
	got := RenderMarkdown(Report{
		Scenario: "x.yaml", Mode: "sweep", ExitCode: 1, FailCount: 1,
		Trials: []TrialSummary{{
			Seed: 1, Verdict: "FAIL", Label: "a|b", Detail: "line1\nline2 `tick`", Class: "fail",
		}},
	})
	if strings.Contains(got, "a|b") || strings.Contains(got, "line1\nline2") {
		t.Fatalf("unescaped cell:\n%s", got)
	}
	if !strings.Contains(got, `a\|b`) || !strings.Contains(got, "line1 line2 'tick'") {
		t.Fatalf("missing escaped cell:\n%s", got)
	}
}

func TestWriteMarkdownAppendAndNoop(t *testing.T) {
	if err := WriteMarkdown("", "ignored"); err != nil {
		t.Fatal(err)
	}
	path := filepath.Join(t.TempDir(), "summary.md")
	if err := WriteMarkdown(path, "one"); err != nil {
		t.Fatal(err)
	}
	if err := WriteMarkdown(path, "two"); err != nil {
		t.Fatal(err)
	}
	body, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(string(body), "one") || !strings.Contains(string(body), "two") {
		t.Fatalf("append body = %q", body)
	}
	if string(body) != "one\n\ntwo\n" {
		t.Fatalf("append separation = %q", body)
	}
}

func failingTrials(n int) []TrialSummary {
	out := make([]TrialSummary, n)
	for i := 0; i < n; i++ {
		out[i] = TrialSummary{Seed: int64(i + 1), Verdict: "LOST WRITE", Label: "after_kill", Class: "fail", FaultActionFired: 1}
	}
	return out
}

package engine

import (
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

func TestClassifyTrialMatrixAndJUnitParity(t *testing.T) {
	cases := []struct {
		name  string
		facts TrialFacts
		want  TrialClass
	}{
		{name: "PASS", facts: TrialFacts{Verdict: "PASS"}, want: ClassPass},
		{name: "NONLINEARIZABLE", facts: TrialFacts{Verdict: "NONLINEARIZABLE", Reason: "nonlinearizable"}, want: ClassCorrectnessFail},
		{name: "set/LOST WRITE", facts: TrialFacts{Verdict: "LOST WRITE", Reason: "lost_write"}, want: ClassCorrectnessFail},
		{name: "bank_conservation", facts: TrialFacts{Verdict: "FAIL", Reason: "bank_conservation"}, want: ClassCorrectnessFail},
		{name: "bank_negative", facts: TrialFacts{Verdict: "FAIL", Reason: "bank_negative"}, want: ClassCorrectnessFail},
		{name: "bank_agreement", facts: TrialFacts{Verdict: "FAIL", Reason: "bank_agreement"}, want: ClassCorrectnessFail},
		{name: "bank_no_transfers", facts: TrialFacts{Verdict: "FAIL", Reason: "bank_no_transfers"}, want: ClassInconclusive},
		{name: "no_acknowledged_writes", facts: TrialFacts{Verdict: "FAIL", Reason: "no_acknowledged_writes"}, want: ClassInconclusive},
		{
			name:  "pre-fault all_nodes_ready",
			facts: TrialFacts{Verdict: "FAIL", Reason: "all_nodes_ready"},
			want:  ClassInconclusive,
		},
		{
			name: "post-fault all_nodes_ready",
			facts: TrialFacts{
				Verdict: "FAIL", Reason: "all_nodes_ready",
				StartedReady: true, FaultsRan: true,
			},
			want: ClassCorrectnessFail,
		},
		{
			name: "post-fault eventually_available",
			facts: TrialFacts{
				Verdict: "UNAVAILABLE", Reason: "eventually_available",
				StartedReady: true, FaultsRan: true,
			},
			want: ClassCorrectnessFail,
		},
		{
			name:  "pre-fault startup timeout",
			facts: TrialFacts{Verdict: "UNKNOWN", Reason: "nodes_not_ready"},
			want:  ClassInconclusive,
		},
		{
			name: "startup timeout even if a later fault was recorded",
			facts: TrialFacts{
				Verdict: "UNKNOWN", Reason: "nodes_not_ready",
				FaultsRan: true,
			},
			want: ClassInconclusive,
		},
		{name: "UNAVAILABLE", facts: TrialFacts{Verdict: "UNAVAILABLE", Reason: "eventually_available"}, want: ClassInconclusive},
		{
			name: "eventually_available without a fault",
			facts: TrialFacts{
				Verdict: "UNAVAILABLE", Reason: "eventually_available",
				StartedReady: true,
			},
			want: ClassInconclusive,
		},
		{name: "UNKNOWN", facts: TrialFacts{Verdict: "UNKNOWN"}, want: ClassInconclusive},
		{name: "porcupine_timeout", facts: TrialFacts{Verdict: "UNKNOWN", Reason: "porcupine_timeout"}, want: ClassInconclusive},
		{name: "porcupine_timeout verdict", facts: TrialFacts{Verdict: "porcupine_timeout"}, want: ClassInconclusive},
		{name: "empty history", facts: TrialFacts{Verdict: "UNKNOWN", Reason: "empty_history"}, want: ClassInconclusive},
		{name: "bank_read_back", facts: TrialFacts{Verdict: "UNKNOWN", Reason: "bank_read_back"}, want: ClassInconclusive},
		{name: "harness abort", facts: TrialFacts{}, want: ClassInconclusive},
		{name: "REPLICA DIVERGENCE", facts: TrialFacts{Verdict: "REPLICA DIVERGENCE", Reason: "replica_divergence"}, want: ClassCorrectnessFail},
		{name: "CONVERGENCE TIMEOUT inconclusive", facts: TrialFacts{Verdict: "CONVERGENCE TIMEOUT", Reason: "convergence_timeout"}, want: ClassInconclusive},
		{name: "CONVERGENCE TIMEOUT fail", facts: TrialFacts{Verdict: "CONVERGENCE TIMEOUT", Reason: "convergence_timeout_fail"}, want: ClassCorrectnessFail},
		{name: "ISOLATION VIOLATION", facts: TrialFacts{Verdict: "ISOLATION VIOLATION", Reason: "isolation_violation"}, want: ClassCorrectnessFail},
		{name: "ISOLATION UNKNOWN", facts: TrialFacts{Verdict: "ISOLATION UNKNOWN", Reason: "isolation_unknown"}, want: ClassInconclusive},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			got := ClassifyTrial(tc.facts)
			if got != tc.want {
				t.Fatalf("ClassifyTrial = %v, want %v", got, tc.want)
			}
			data, err := buildJUnit(junitReport{
				Target: "classify",
				Mode:   "live",
				Trials: 1,
				Cases: []junitTrial{{
					Seed:         1,
					Elapsed:      time.Millisecond,
					Verdict:      tc.facts.Verdict,
					Reason:       tc.facts.Reason,
					StartedReady: tc.facts.StartedReady,
					FaultsRan:    tc.facts.FaultsRan,
				}},
			})
			if err != nil {
				t.Fatal(err)
			}
			doc := parseJUnit(t, data)
			if len(doc.Suite.Cases) != 1 {
				t.Fatalf("cases %d", len(doc.Suite.Cases))
			}
			c := doc.Suite.Cases[0]
			switch got {
			case ClassPass:
				if c.Failure != nil || c.Error != nil || doc.Failures != 0 || doc.Errors != 0 {
					t.Fatalf("PASS rendered as %+v fail=%d err=%d", c, doc.Failures, doc.Errors)
				}
			case ClassCorrectnessFail:
				if c.Failure == nil || c.Error != nil || doc.Failures != 1 || doc.Errors != 0 {
					t.Fatalf("correctness rendered as %+v fail=%d err=%d", c, doc.Failures, doc.Errors)
				}
			case ClassInconclusive:
				if c.Error == nil || c.Failure != nil || doc.Errors != 1 || doc.Failures != 0 {
					t.Fatalf("inconclusive rendered as %+v fail=%d err=%d", c, doc.Failures, doc.Errors)
				}
			default:
				t.Fatalf("unknown class %v", got)
			}
		})
	}
}

func TestJUnitTrialFromCopiesFaultSignal(t *testing.T) {
	ready := junitTrialFrom(3, &adapterTrialResult{
		verdict:      "UNAVAILABLE",
		reason:       "eventually_available",
		startedReady: true,
		nemesisRan:   true,
		nemesis:      []NemesisEvent{{Action: "kill_node"}},
	}, "")
	if !ready.StartedReady || !ready.FaultsRan || ClassifyTrial(trialFacts(ready)) != ClassCorrectnessFail {
		t.Fatalf("post-fault trial = %+v", ready)
	}
	healed := junitTrialFrom(7, &adapterTrialResult{
		verdict:      "UNAVAILABLE",
		reason:       "eventually_available",
		startedReady: true,
		nemesisRan:   true,
		nemesis:      []NemesisEvent{{Action: "heal_all"}},
	}, "")
	if healed.FaultsRan || ClassifyTrial(trialFacts(healed)) != ClassInconclusive {
		t.Fatalf("heal-only trial = %+v", healed)
	}
	startup := junitTrialFrom(1, &adapterTrialResult{
		verdict: "UNKNOWN",
		reason:  "nodes_not_ready",
	}, "")
	if ClassifyTrial(trialFacts(startup)) != ClassInconclusive {
		t.Fatalf("startup trial = %+v", startup)
	}
}

func TestTrialExitCodeMatrix(t *testing.T) {
	cases := []struct {
		name                               string
		strict                             bool
		nonPass, correctness, inconclusive int
		unmet                              bool
		want                               int
	}{
		{name: "all pass default", nonPass: 0, want: exitPass},
		{name: "all pass strict", strict: true, want: exitPass},
		{name: "inconclusive only default", nonPass: 1, inconclusive: 1, want: exitFail},
		{name: "inconclusive only strict", strict: true, nonPass: 1, inconclusive: 1, want: exitInconclusive},
		{name: "correctness only default", nonPass: 1, correctness: 1, want: exitFail},
		{name: "correctness only strict", strict: true, nonPass: 1, correctness: 1, want: exitFail},
		{name: "mixed default", nonPass: 2, correctness: 1, inconclusive: 1, want: exitFail},
		{name: "mixed strict", strict: true, nonPass: 2, correctness: 1, inconclusive: 1, want: exitFail},
		{name: "unmet sometimes default", unmet: true, want: exitFail},
		{name: "unmet sometimes strict", strict: true, unmet: true, want: exitFail},
		{name: "unmet outranks inconclusive", strict: true, nonPass: 1, inconclusive: 1, unmet: true, want: exitFail},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			got := trialExitCode(tc.strict, tc.nonPass, tc.correctness, tc.inconclusive, tc.unmet)
			if got != tc.want {
				t.Fatalf("exit %d, want %d", got, tc.want)
			}
		})
	}
}

const strictMixedScenario = `
name: strict-mixed
binary: {default: /bin/sh}
args: ["-c", "true"]
start: {wait_exit: true}
kill:
  at: delay
  delay: {min_ms: 0, max_ms: 1}
check:
  command:
    command: ["/bin/sh", "-c", "printf 'seed=%s' \"${seed}\""]
    as: seed_out
  rules:
    - if: {seed_out_contains: "seed=3"}
      verdict: NONLINEARIZABLE
    - if: {seed_out_contains: "seed=7"}
      verdict: UNAVAILABLE
    - else: PASS
`

func TestStrictExitLiveMatrix(t *testing.T) {
	t.Setenv("TMPDIR", t.TempDir())
	pass := writeJUnitScenario(t, "pass", junitScenario("strict-pass", "PASS", false))
	incon := writeJUnitScenario(t, "incon", junitScenario("strict-incon", "UNAVAILABLE", false))
	bug := writeJUnitScenario(t, "bug", junitScenario("strict-bug", "NONLINEARIZABLE", false))
	mixed := writeYAML(t, strictMixedScenario)
	sometimes := writeJUnitScenario(t, "sometimes", junitScenario("strict-sometimes", "PASS", true))

	cases := []struct {
		name                      string
		args                      []string
		off, on                   int
		seeds, pass, fail         float64
		correctness, inconclusive float64
	}{
		{name: "all pass", args: []string{"-target-config", pass, "-n", "1", "-seed", "1", "-json"}, off: exitPass, on: exitPass, seeds: 1, pass: 1},
		{name: "inconclusive only", args: []string{"-target-config", incon, "-n", "1", "-seed", "1", "-json"}, off: exitFail, on: exitInconclusive, seeds: 1, fail: 1, inconclusive: 1},
		{name: "correctness only", args: []string{"-target-config", bug, "-n", "1", "-seed", "1", "-json"}, off: exitFail, on: exitFail, seeds: 1, fail: 1, correctness: 1},
		{name: "mixed", args: []string{"-target-config", mixed, "-n", "5", "-seed", "3", "-json"}, off: exitFail, on: exitFail, seeds: 5, pass: 3, fail: 2, correctness: 1, inconclusive: 1},
		{name: "unmet sometimes", args: []string{"-target-config", sometimes, "-n", "1", "-seed", "1", "-json"}, off: exitFail, on: exitFail, seeds: 1, pass: 1},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			for _, mode := range []struct {
				name  string
				extra []string
				want  int
			}{
				{name: "default", want: tc.off},
				{name: "strict", extra: []string{"-strict-exit"}, want: tc.on},
			} {
				t.Run(mode.name, func(t *testing.T) {
					code, stdout, stderr := callCLI(t, append(append([]string{}, tc.args...), mode.extra...)...)
					if code != mode.want {
						t.Fatalf("exit %d, want %d\nstdout:\n%s\nstderr:\n%s", code, mode.want, stdout, stderr)
					}
					assertSummaryClassCounts(t, stdout, tc.seeds, tc.pass, tc.fail, tc.correctness, tc.inconclusive)
					if tc.name == "mixed" {
						assertMixedVerdicts(t, stdout)
					}
				})
			}
		})
	}
}

func assertSummaryClassCounts(t *testing.T, stdout string, seeds, pass, fail, correctness, inconclusive float64) {
	t.Helper()
	var line string
	for _, raw := range strings.Split(stdout, "\n") {
		raw = strings.TrimSpace(raw)
		if strings.Contains(raw, `"type":"summary"`) {
			line = raw
		}
	}
	if line == "" || !strings.Contains(line, `"correctness_fail"`) || !strings.Contains(line, `"inconclusive"`) {
		t.Fatalf("summary line = %q", line)
	}
	summary := summaryObject(t, stdout)
	for _, key := range []string{"type", "mode", "seeds", "pass", "fail", "acks", "correctness_fail", "inconclusive"} {
		if _, ok := summary[key]; !ok {
			t.Fatalf("summary missing %s: %v", key, summary)
		}
	}
	if summary["type"] != "summary" || summary["mode"] == "" {
		t.Fatalf("summary identity %+v", summary)
	}
	if _, ok := summary["acks"].(float64); !ok {
		t.Fatalf("acks %#v", summary["acks"])
	}
	got := []float64{
		summary["seeds"].(float64),
		summary["pass"].(float64),
		summary["fail"].(float64),
		summary["correctness_fail"].(float64),
		summary["inconclusive"].(float64),
	}
	want := []float64{seeds, pass, fail, correctness, inconclusive}
	for i := range want {
		if got[i] != want[i] {
			t.Fatalf("counts seeds/pass/fail/correctness_fail/inconclusive = %v, want %v\n%s", got, want, line)
		}
	}
	if got[2] != got[3]+got[4] {
		t.Fatalf("fail %v != correctness_fail %v + inconclusive %v", got[2], got[3], got[4])
	}
}

func assertMixedVerdicts(t *testing.T, stdout string) {
	t.Helper()
	sawBug, sawIncon := false, false
	for _, raw := range strings.Split(stdout, "\n") {
		raw = strings.TrimSpace(raw)
		if !strings.Contains(raw, `"type":"trial"`) {
			continue
		}
		switch {
		case strings.Contains(raw, `"seed":3`) && strings.Contains(raw, `"verdict":"NONLINEARIZABLE"`):
			sawBug = true
		case strings.Contains(raw, `"seed":7`) && strings.Contains(raw, `"verdict":"UNAVAILABLE"`):
			sawIncon = true
		}
	}
	if !sawBug || !sawIncon {
		t.Fatalf("mixed verdicts missing\n%s", stdout)
	}
}

func TestStrictExitRejectsReplayAndSelfCheck(t *testing.T) {
	for _, tc := range []struct {
		name string
		args []string
	}{
		{name: "replay-bundle", args: []string{"-strict-exit", "-replay-bundle", t.TempDir()}},
		{name: "shrink-bundle", args: []string{"-strict-exit", "-shrink-bundle", t.TempDir()}},
		{name: "self-check", args: []string{"-strict-exit", "-self-check"}},
		{name: "default self-check", args: []string{"-strict-exit"}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			code, stdout, stderr := callCLI(t, tc.args...)
			if code != exitSetup || stderr == "" || !strings.Contains(stderr, strictExitModeError) {
				t.Fatalf("exit=%d stdout=%q stderr=%q", code, stdout, stderr)
			}
			if stdout != "" {
				t.Fatalf("stdout = %q", stdout)
			}
		})
	}
}

func TestNemesisFaultsRanIgnoresNoOps(t *testing.T) {
	exitCode := 1
	for _, ev := range []NemesisEvent{
		{Action: "kill_node", Details: "error=boom"},
		{Action: "cut_link", Details: "no peer links"},
		{Action: "power_cut", Targets: []string{"node_0"}, Details: "cut_incomplete=true dropped_files=0 nodes_cut=0"},
		{Action: "run_command", Phase: "inject", ExitCode: &exitCode},
		{Action: "heal_all"},
	} {
		if nemesisFaultsRan([]NemesisEvent{ev}, true) {
			t.Fatalf("%+v counted as a fired fault", ev)
		}
		got := ClassifyTrial(TrialFacts{
			Verdict:      "UNAVAILABLE",
			Reason:       "eventually_available",
			StartedReady: true,
			FaultsRan:    nemesisFaultsRan([]NemesisEvent{ev}, true),
		})
		if got != ClassInconclusive {
			t.Fatalf("%+v classified as %v", ev, got)
		}
	}
	fired := NemesisEvent{Action: "kill_node", Targets: []string{"node_0"}}
	if !nemesisFaultsRan([]NemesisEvent{fired}, true) {
		t.Fatal("kill_node did not count as a fired fault")
	}
}

func TestPowerCutZeroDropFiresOnlyWhenCompleted(t *testing.T) {
	cases := []struct {
		details string
		fired   bool
	}{
		{"dropped_files=0 dropped_dir_ops=0 nodes_cut=1", true},
		{"dropped_files=0 dropped_dir_ops=0 nodes_cut=0", false},
		{"dropped_files=0", false},
		{"dropped_files=0 nodes_cut=1 cut_incomplete=true", false},
		{"dropped_files=0 nodes_cut=1 error=restart failed", false},
		{"dropped_files=2 nodes_cut=1 error=partial", true},
		{"fenced_ops_dropped=3 dropped_files=0 nodes_cut=0", false},
	}
	for _, tc := range cases {
		ev := NemesisEvent{Action: "power_cut", Targets: []string{"node_0"}, Details: tc.details}
		if nemesisActionFired(ev) != tc.fired || nemesisFaultsRan([]NemesisEvent{ev}, true) != tc.fired {
			t.Fatalf("%s fired=%v want %v", tc.details, nemesisActionFired(ev), tc.fired)
		}
		got := ClassifyTrial(TrialFacts{
			Verdict:      "UNAVAILABLE",
			Reason:       "eventually_available",
			StartedReady: true,
			FaultsRan:    nemesisFaultsRan([]NemesisEvent{ev}, true),
		})
		want := ClassInconclusive
		if tc.fired {
			want = ClassCorrectnessFail
		}
		if got != want {
			t.Fatalf("%s classified %v, want %v", tc.details, got, want)
		}
	}
}

const strictReverseScenario = `
name: strict-reverse
binary: {default: /bin/sh}
args: ["-c", "true"]
start: {wait_exit: true}
kill:
  at: delay
  delay: {min_ms: 0, max_ms: 1}
check:
  command:
    command: ["/bin/sh", "-c", "printf 'seed=%s' \"${seed}\""]
    as: seed_out
  rules:
    - if: {seed_out_contains: "seed=1"}
      verdict: UNAVAILABLE
    - if: {seed_out_contains: "seed=2"}
      verdict: NONLINEARIZABLE
    - else: PASS
`

func TestStrictExitReverseOrderWithJobs(t *testing.T) {
	t.Setenv("TMPDIR", t.TempDir())
	scenario := writeYAML(t, strictReverseScenario)
	code, stdout, stderr := callCLI(t, "-target-config", scenario, "-n", "2", "-seed", "1", "-jobs", "2", "-strict-exit", "-json")
	if code != exitFail {
		t.Fatalf("exit %d\nstdout:\n%s\nstderr:\n%s", code, stdout, stderr)
	}
	assertSummaryClassCounts(t, stdout, 2, 0, 2, 1, 1)
	sawIncon, sawBug := false, false
	for _, raw := range strings.Split(stdout, "\n") {
		raw = strings.TrimSpace(raw)
		switch {
		case strings.Contains(raw, `"seed":1`) && strings.Contains(raw, `"verdict":"UNAVAILABLE"`):
			sawIncon = true
		case strings.Contains(raw, `"seed":2`) && strings.Contains(raw, `"verdict":"NONLINEARIZABLE"`):
			sawBug = true
		}
	}
	if !sawIncon || !sawBug {
		t.Fatalf("reverse verdicts missing\n%s", stdout)
	}
}

func TestStrictExitJUnitMatchesSummary(t *testing.T) {
	t.Setenv("TMPDIR", t.TempDir())
	scenario := writeYAML(t, strictReverseScenario)
	xmlPath := filepath.Join(t.TempDir(), "report.xml")
	code, stdout, stderr := callCLI(t, "-target-config", scenario, "-n", "2", "-seed", "1", "-strict-exit", "-json", "-junit-xml", xmlPath)
	if code != exitFail {
		t.Fatalf("exit %d\nstdout:\n%s\nstderr:\n%s", code, stdout, stderr)
	}
	summary := summaryObject(t, stdout)
	doc := parseJUnit(t, readTestFile(t, xmlPath))
	if float64(doc.Failures) != summary["correctness_fail"] || float64(doc.Errors) != summary["inconclusive"] {
		t.Fatalf("junit failures=%d errors=%d summary=%v", doc.Failures, doc.Errors, summary)
	}
	if doc.Failures != 1 || doc.Errors != 1 {
		t.Fatalf("junit failures=%d errors=%d", doc.Failures, doc.Errors)
	}

	missing := filepath.Join(t.TempDir(), "no-such-parent", "report.xml")
	code, stdout, stderr = callCLI(t, "-strict-exit", "-target-config", scenario, "-n", "1", "-junit-xml", missing)
	if code != exitSetup || !strings.Contains(stderr, "-junit-xml") || !strings.Contains(stderr, "cannot write") {
		t.Fatalf("exit=%d stdout=%q stderr=%q", code, stdout, stderr)
	}
	if stdout != "" {
		t.Fatalf("unwritable junit stdout = %q", stdout)
	}
	if _, err := os.Stat(missing); !os.IsNotExist(err) {
		t.Fatalf("report exists: %v", err)
	}
}

func TestStrictExitRejectsReplayAndShrinkJSON(t *testing.T) {
	for _, tc := range []struct {
		name string
		flag string
	}{
		{name: "replay-bundle", flag: "-replay-bundle"},
		{name: "shrink-bundle", flag: "-shrink-bundle"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			code, stdout, stderr := callCLI(t, "-strict-exit", "-json", tc.flag, t.TempDir())
			if code != exitSetup || !strings.Contains(stderr, strictExitModeError) {
				t.Fatalf("exit=%d stdout=%q stderr=%q", code, stdout, stderr)
			}
			if stdout != "" {
				t.Fatalf("stdout = %q", stdout)
			}
		})
	}
}

const prefaultStartupScenario = `
name: prefault-startup
binary: {default: /bin/sh}
topology:
  nodes: 1
  start: ["/bin/sleep", "30"]
  ready:
    command: ["/bin/sh", "-c", "exit 1"]
    contains: READY
    timeout: 80ms
  stop_grace: 20ms
kill:
  at: delay
  delay: {min_ms: 0, max_ms: 1}
properties:
  eventually:
    - all_nodes_ready: true
`

func TestStrictExitPrefaultStartup(t *testing.T) {
	t.Setenv("TMPDIR", t.TempDir())
	scenario := writeYAML(t, prefaultStartupScenario)
	xmlPath := filepath.Join(t.TempDir(), "report.xml")
	code, stdout, stderr := callCLI(t, "-target-config", scenario, "-target", "/bin/sh", "-n", "1", "-seed", "1", "-json")
	if code != exitFail {
		t.Fatalf("default exit %d\nstdout:\n%s\nstderr:\n%s", code, stdout, stderr)
	}
	code, stdout, stderr = callCLI(t, "-target-config", scenario, "-target", "/bin/sh", "-n", "1", "-seed", "1", "-strict-exit", "-json", "-junit-xml", xmlPath)
	if code != exitInconclusive {
		t.Fatalf("strict exit %d\nstdout:\n%s\nstderr:\n%s", code, stdout, stderr)
	}
	assertSummaryClassCounts(t, stdout, 1, 0, 1, 0, 1)
	if !strings.Contains(stdout, `"verdict":"UNKNOWN"`) {
		t.Fatalf("trial line missing UNKNOWN\n%s", stdout)
	}
	doc := parseJUnit(t, readTestFile(t, xmlPath))
	if doc.Failures != 0 || doc.Errors != 1 || len(doc.Suite.Cases) != 1 {
		t.Fatalf("junit failures=%d errors=%d cases=%d", doc.Failures, doc.Errors, len(doc.Suite.Cases))
	}
	c := doc.Suite.Cases[0]
	if c.Error == nil || c.Failure != nil || c.Error.Type != "nodes_not_ready" {
		t.Fatalf("junit case %+v", c)
	}
}

func TestStrictExitAllowsControl(t *testing.T) {
	code, stdout, stderr := callCLI(t, "-strict-exit", "-control=stranded", "-json", "-seed=9")
	if code != exitPass {
		t.Fatalf("exit %d\nstdout:\n%s\nstderr:\n%s", code, stdout, stderr)
	}
	if !strings.Contains(stdout, `"type":"control"`) || !strings.Contains(stdout, `"ok":true`) {
		t.Fatalf("control output %q stderr %q", stdout, stderr)
	}
}

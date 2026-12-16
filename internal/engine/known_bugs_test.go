package engine

import (
	"bytes"
	"encoding/json"
	"encoding/xml"
	"os"
	"path/filepath"
	"regexp"
	"strconv"
	"strings"
	"testing"
)

func TestKnownBugsYAMLValidation(t *testing.T) {
	const head = "name: known\n"
	valid := head + `
known_bugs:
  - name: liftbridge-empty-state-panic
    issue: https://github.com/liftbridge-io/liftbridge/issues/569
    verdict: FAIL
    property: all_nodes_ready
    reason_regex: "all_nodes_ready"
    log_regex: "panic: failed to start Raft node: nats: invalid subject"
`
	y, err := LoadYAMLTarget(writeYAML(t, valid))
	if err != nil {
		t.Fatal(err)
	}
	if len(y.knownBugs) != 1 || y.knownBugs[0].Name != "liftbridge-empty-state-panic" || y.knownBugs[0].Reason == nil || y.knownBugs[0].Log == nil {
		t.Fatalf("rules %+v", y.knownBugs)
	}
	custom := head + `
check:
  miss_verdict: MISSING_ROW
  rules:
    - else: STRANDED
properties:
  always:
    - name: custom_prop
      rules:
        - else: CUSTOM_FAIL
  eventually:
    - name: custom_ready
      all_nodes_ready: true
topology:
  nodes: 1
  start: ["/bin/true"]
known_bugs:
  - name: stranded-task
    issue: "#570"
    verdict: STRANDED
    property: custom_prop
    log_regex: "queue item"
  - name: miss-row-bug
    issue: "#571"
    verdict: MISSING_ROW
    property: custom_ready
    reason_regex: "missing"
  - name: always-rule-bug
    issue: "#572"
    verdict: CUSTOM_FAIL
    property: nonlinearizable
    reason_regex: "custom"
`
	if _, err := LoadYAMLTarget(writeYAML(t, custom)); err != nil {
		t.Fatal(err)
	}

	for _, tc := range []struct{ name, body, want string }{
		{"missing name", head + "known_bugs:\n  - issue: https://example.com/1\n    reason_regex: x\n", "name is required"},
		{"missing issue", head + "known_bugs:\n  - name: bug\n    reason_regex: x\n", "issue is required"},
		{"issue with space", head + "known_bugs:\n  - name: bug\n    issue: \"a b\"\n    reason_regex: x\n", "issue is required"},
		{"duplicate name", head + "known_bugs:\n  - name: bug\n    issue: https://example.com/1\n    reason_regex: a\n  - name: bug\n    issue: https://example.com/2\n    log_regex: b\n", "duplicate name"},
		{"trimmed duplicate name", head + "known_bugs:\n  - name: bug\n    issue: https://example.com/1\n    reason_regex: a\n  - name: \" bug \"\n    issue: https://example.com/2\n    log_regex: b\n", "duplicate name"},
		{"verdict and property only", head + "known_bugs:\n  - name: bug\n    issue: https://example.com/1\n    verdict: FAIL\n    property: all_nodes_ready\n", "reason_regex or log_regex is required"},
		{"invalid reason regex", head + "known_bugs:\n  - name: bug\n    issue: https://example.com/1\n    reason_regex: \"[\"\n", "reason_regex"},
		{"invalid log regex", head + "known_bugs:\n  - name: bug\n    issue: https://example.com/1\n    log_regex: \"[\"\n", "log_regex"},
		{"blank reason regex", head + "known_bugs:\n  - name: bug\n    issue: https://example.com/1\n    reason_regex: \"  \"\n    log_regex: x\n", "reason_regex is empty"},
		{"blank log regex", head + "known_bugs:\n  - name: bug\n    issue: https://example.com/1\n    reason_regex: x\n    log_regex: \"  \"\n", "log_regex is empty"},
		{"unknown field", head + "known_bugs:\n  - name: bug\n    issue: https://example.com/1\n    reason_regex: x\n    nope: 1\n", "nope"},
		{"pass verdict", head + "known_bugs:\n  - name: bug\n    issue: https://example.com/1\n    verdict: PASS\n    reason_regex: x\n", "not a known verdict"},
		{"pass verdict declared by rule", head + "check:\n  rules:\n    - else: PASS\nknown_bugs:\n  - name: bug\n    issue: https://example.com/1\n    verdict: PASS\n    reason_regex: x\n", "not a known verdict"},
		{"unknown verdict", head + "known_bugs:\n  - name: bug\n    issue: https://example.com/1\n    verdict: UNKNOWN\n    reason_regex: x\n", "not a known verdict"},
		{"unknown verdict declared by rule", head + "check:\n  rules:\n    - else: UNKNOWN\nknown_bugs:\n  - name: bug\n    issue: https://example.com/1\n    verdict: UNKNOWN\n    reason_regex: x\n", "not a known verdict"},
		{"porcupine_timeout verdict", head + "known_bugs:\n  - name: bug\n    issue: https://example.com/1\n    verdict: porcupine_timeout\n    reason_regex: x\n", "not a known verdict"},
		{"typo verdict", head + "known_bugs:\n  - name: bug\n    issue: https://example.com/1\n    verdict: NONLINEAR\n    reason_regex: x\n", "not a known verdict"},
		{"undeclared custom verdict", head + "known_bugs:\n  - name: bug\n    issue: https://example.com/1\n    verdict: STRANDED\n    reason_regex: x\n", "not a known verdict"},
		{"blank verdict", head + "known_bugs:\n  - name: bug\n    issue: https://example.com/1\n    verdict: \"  \"\n    reason_regex: x\n", "verdict is empty"},
		{"typo property", head + "known_bugs:\n  - name: bug\n    issue: https://example.com/1\n    property: all_node_ready\n    reason_regex: x\n", "not a known property"},
		{"undeclared custom property", head + "known_bugs:\n  - name: bug\n    issue: https://example.com/1\n    property: custom_prop\n    reason_regex: x\n", "not a known property"},
		{"blank property", head + "known_bugs:\n  - name: bug\n    issue: https://example.com/1\n    property: \"  \"\n    reason_regex: x\n", "property is empty"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			_, err := LoadYAMLTarget(writeYAML(t, tc.body))
			if err == nil || !strings.Contains(err.Error(), tc.want) {
				t.Fatalf("LoadYAMLTarget error = %v, want %q", err, tc.want)
			}
			code, stdout, stderr := callCLI(t, "-target-config", writeYAML(t, tc.body), "-json")
			if code != exitSetup || stdout != "" || !strings.Contains(stderr, tc.want) {
				t.Fatalf("exit=%d stdout=%q stderr=%q", code, stdout, stderr)
			}
		})
	}
}

func TestKnownBugMatching(t *testing.T) {
	dir := t.TempDir()
	long := bytes.Repeat([]byte("A"), knownBugLogLineMax+8)
	body := append(append(long, '\n'), []byte("panic: failed to start Raft node: nats: invalid subject\n")...)
	if err := os.WriteFile(filepath.Join(dir, "node_0.log"), body, 0o644); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(dir, "target.log"), []byte("panic: only-in-target\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(dir, "node_foo.log"), []byte("panic: not-a-node-log\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	coord := filepath.Join(dir, "coordinator")
	if err := os.Mkdir(coord, 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(coord, "coordinator.log"), []byte("coordinator: ready\n"), 0o644); err != nil {
		t.Fatal(err)
	}

	panicRe := regexp.MustCompile("panic: failed to start Raft node: nats: invalid subject")
	fired := []NemesisEvent{{Action: "kill_node", Targets: []string{"node_0"}}}
	result := &adapterTrialResult{
		dir:          dir,
		verdict:      "FAIL",
		reason:       "all_nodes_ready",
		summary:      "all_nodes_ready: 1/1 nodes not ready\n",
		check:        map[string]any{"out": "all_nodes_ready marker"},
		startedReady: true,
		nemesisRan:   true,
		nemesis:      fired,
	}
	rules := []knownBug{{
		Name: "liftbridge-empty-state-panic", Issue: "https://github.com/liftbridge-io/liftbridge/issues/569",
		Verdict: "FAIL", Property: "all_nodes_ready",
		Reason: regexp.MustCompile("all_nodes_ready"), Log: panicRe,
	}}
	class, match := classifyKnown(result, rules)
	if class != ClassKnownFail || match.Name != rules[0].Name || match.Issue != rules[0].Issue {
		t.Fatalf("class %v match %+v", class, match)
	}
	if !correctnessFailure(result) {
		t.Fatal("raw trial is a correctness failure before known-bug matching")
	}
	if class == ClassCorrectnessFail {
		t.Fatal("known fail would be selected by -auto-shrink")
	}

	buried := &adapterTrialResult{
		dir: dir, verdict: "FAIL", reason: "all_nodes_ready", summary: "all_nodes_ready\n",
		startedReady: true, nemesisRan: true, nemesis: fired,
	}
	onlyLong := []knownBug{{Name: "buried", Issue: "https://example.com/1", Log: regexp.MustCompile("AAAA")}}
	if class, _ := classifyKnown(buried, onlyLong); class != ClassCorrectnessFail {
		t.Fatalf("oversized line matched, class %v", class)
	}

	reasonOnly := []knownBug{{Name: "by-reason", Issue: "https://example.com/2", Reason: regexp.MustCompile("all_nodes_ready marker")}}
	if class, match := classifyKnown(result, reasonOnly); class != ClassKnownFail || match.Name != "by-reason" {
		t.Fatalf("reason class %v %+v", class, match)
	}

	coordRule := []knownBug{{Name: "coord", Issue: "https://example.com/3", Log: regexp.MustCompile("coordinator: ready")}}
	if class, match := classifyKnown(buried, coordRule); class != ClassKnownFail || match.Name != "coord" {
		t.Fatalf("coordinator class %v %+v", class, match)
	}

	targetOnly := []knownBug{{Name: "target", Issue: "https://example.com/4", Log: regexp.MustCompile("only-in-target")}}
	if class, _ := classifyKnown(buried, targetOnly); class != ClassCorrectnessFail {
		t.Fatalf("target.log matched, class %v", class)
	}

	novel := &adapterTrialResult{verdict: "NONLINEARIZABLE", reason: "nonlinearizable", summary: "NONLINEARIZABLE key=k\n"}
	if class, match := classifyKnown(novel, rules); class != ClassCorrectnessFail || match.Name != "" {
		t.Fatalf("novel class %v %+v", class, match)
	}

	incon := &adapterTrialResult{verdict: "UNAVAILABLE", reason: "eventually_available", summary: "all_nodes_ready\n", dir: dir}
	if class, match := classifyKnown(incon, rules); class != ClassInconclusive || match.Name != "" {
		t.Fatalf("inconclusive class %v %+v", class, match)
	}
	pass := &adapterTrialResult{verdict: "PASS", summary: "all_nodes_ready\n", dir: dir}
	if class, _ := classifyKnown(pass, rules); class != ClassPass {
		t.Fatalf("pass class %v", class)
	}

	first := []knownBug{
		{Name: "first", Issue: "https://example.com/5", Reason: regexp.MustCompile("all_nodes_ready")},
		{Name: "second", Issue: "https://example.com/6", Reason: regexp.MustCompile("all_nodes_ready"), Log: panicRe},
	}
	if _, match := classifyKnown(result, first); match.Name != "first" {
		t.Fatalf("winner %q", match.Name)
	}
	partial := []knownBug{{
		Name: "partial", Issue: "https://example.com/7", Verdict: "FAIL", Property: "bank_conservation",
		Reason: regexp.MustCompile("all_nodes_ready"),
	}}
	if class, _ := classifyKnown(result, partial); class != ClassCorrectnessFail {
		t.Fatalf("partial constraint matched, class %v", class)
	}
}

func knownShell(body string) string {
	return `
name: known-bug
binary: {default: /bin/sh}
args: ["-c", "true"]
start: {wait_exit: true}
kill:
  at: delay
  delay: {min_ms: 0, max_ms: 1}
` + body
}

func TestKnownBugSweeps(t *testing.T) {
	t.Setenv("TMPDIR", t.TempDir())
	passKnown := writeYAML(t, knownShell(`
check:
  command:
    command: ["/bin/sh", "-c", "printf 'seed=%s' \"${seed}\""]
    as: out
  rules:
    - if: {out_contains: "seed=2"}
      verdict: FAIL
    - else: PASS
known_bugs:
  - name: seed-fail
    issue: https://example.com/issues/1
    verdict: FAIL
    reason_regex: "seed=2"
`))
	code, stdout, stderr := callCLI(t, "-target-config", passKnown, "-n", "2", "-seed", "1", "-json")
	if code != exitPass {
		t.Fatalf("pass+known exit %d\nstdout:\n%s\nstderr:\n%s", code, stdout, stderr)
	}
	assertKnownSummary(t, stdout, 2, 1, 0, 0, 0, 1)
	if !strings.Contains(stdout, `"seed":2`) || !strings.Contains(stdout, `"known_bug":"seed-fail"`) || !strings.Contains(stdout, `"known_bug_issue":"https://example.com/issues/1"`) {
		t.Fatalf("trial metadata missing\n%s", stdout)
	}

	code, stdout, stderr = callCLI(t, "-no-known-bugs", "-target-config", passKnown, "-n", "2", "-seed", "1", "-json")
	if code != exitFail {
		t.Fatalf("no-known-bugs exit %d\nstdout:\n%s\nstderr:\n%s", code, stdout, stderr)
	}
	assertSummaryClassCounts(t, stdout, 2, 1, 1, 1, 0)
	if strings.Contains(stdout, "known_fail") || strings.Contains(stdout, "known_bug") {
		t.Fatalf("disabled matching changed JSON\n%s", stdout)
	}

	mixedIncon := writeYAML(t, knownShell(`
check:
  command:
    command: ["/bin/sh", "-c", "printf 'seed=%s' \"${seed}\""]
    as: out
  rules:
    - if: {out_contains: "seed=1"}
      verdict: FAIL
    - if: {out_contains: "seed=2"}
      verdict: UNAVAILABLE
    - else: PASS
known_bugs:
  - name: swallow
    issue: https://example.com/issues/9
    reason_regex: "seed="
`))
	for _, mode := range []struct {
		name  string
		extra []string
		want  int
	}{
		{name: "default", want: exitFail},
		{name: "strict", extra: []string{"-strict-exit"}, want: exitInconclusive},
	} {
		t.Run("known+inconclusive/"+mode.name, func(t *testing.T) {
			args := append([]string{"-target-config", mixedIncon, "-n", "2", "-seed", "1", "-json"}, mode.extra...)
			code, stdout, stderr := callCLI(t, args...)
			if code != mode.want {
				t.Fatalf("exit %d\nstdout:\n%s\nstderr:\n%s", code, stdout, stderr)
			}
			assertKnownSummary(t, stdout, 2, 0, 1, 0, 1, 1)
			if strings.Contains(trialLine(t, stdout, 2), "known_bug") {
				t.Fatalf("inconclusive trial was matched\n%s", stdout)
			}
		})
	}

	novel := writeYAML(t, knownShell(`
check:
  command:
    command: ["/bin/sh", "-c", "printf 'seed=%s' \"${seed}\""]
    as: out
  rules:
    - if: {out_contains: "seed=1"}
      verdict: FAIL
    - if: {out_contains: "seed=2"}
      verdict: NONLINEARIZABLE
    - else: PASS
known_bugs:
  - name: seed-fail
    issue: https://example.com/issues/1
    verdict: FAIL
    reason_regex: "seed=1"
`))
	for _, strict := range []bool{false, true} {
		args := []string{"-target-config", novel, "-n", "2", "-seed", "1", "-json"}
		if strict {
			args = append(args, "-strict-exit")
		}
		code, stdout, stderr := callCLI(t, args...)
		if code != exitFail {
			t.Fatalf("strict=%v exit %d\nstdout:\n%s\nstderr:\n%s", strict, code, stdout, stderr)
		}
		assertKnownSummary(t, stdout, 2, 0, 1, 1, 0, 1)
		if !strings.Contains(trialLine(t, stdout, 2), `"verdict":"NONLINEARIZABLE"`) || strings.Contains(trialLine(t, stdout, 2), "known_bug") {
			t.Fatalf("novel trial\n%s", stdout)
		}
	}
}

func TestKnownBugLogRegexAndBundle(t *testing.T) {
	t.Setenv("TMPDIR", t.TempDir())
	scenario := writeYAML(t, knownShell(`
check:
  command:
    command:
      - /bin/sh
      - -c
      - |
        printf '%s\n' 'panic: failed to start Raft node: nats: invalid subject' > "${dir}/node_0.log"
  rules:
    - else: FAIL
known_bugs:
  - name: liftbridge-empty-state-panic
    issue: https://github.com/liftbridge-io/liftbridge/issues/569
    verdict: FAIL
    log_regex: "panic: failed to start Raft node: nats: invalid subject"
`))
	bundles := t.TempDir()
	xmlPath := filepath.Join(t.TempDir(), "report.xml")
	code, stdout, stderr := callCLI(t, "-target-config", scenario, "-n", "1", "-seed", "1", "-json", "-auto-shrink", "-save-failed-bundle", bundles, "-junit-xml", xmlPath)
	if code != exitPass {
		t.Fatalf("exit %d\nstdout:\n%s\nstderr:\n%s", code, stdout, stderr)
	}
	summary := summaryObject(t, stdout)
	assertKnownSummary(t, stdout, 1, 0, 0, 0, 0, 1)
	if _, ok := summary["auto_shrink"]; ok {
		t.Fatalf("known fail was auto-shrunk: %v", summary["auto_shrink"])
	}
	body, err := os.ReadFile(filepath.Join(bundles, "seed-1", "bundle.json"))
	if err != nil {
		t.Fatal(err)
	}
	var meta map[string]any
	if err := json.Unmarshal(body, &meta); err != nil {
		t.Fatal(err)
	}
	if meta["known_bug"] != "liftbridge-empty-state-panic" || meta["known_bug_issue"] != "https://github.com/liftbridge-io/liftbridge/issues/569" {
		t.Fatalf("bundle metadata %+v", meta)
	}
	doc := parseKnownJUnit(t, readTestFile(t, xmlPath))
	if doc.Skipped != 1 || doc.Suite.Skipped != 1 || doc.Failures != 0 || doc.Errors != 0 {
		t.Fatalf("junit root=%+v suite skip=%d fail=%d err=%d", doc.parsedCounts(), doc.Suite.Skipped, doc.Failures, doc.Errors)
	}
	if float64(doc.Skipped) != summary["known_fail"] {
		t.Fatalf("skipped %d known_fail %v", doc.Skipped, summary["known_fail"])
	}
	c := doc.Suite.Cases[0]
	if c.Skipped == nil || c.Failure != nil || c.Error != nil {
		t.Fatalf("case %+v", c)
	}
	if c.Skipped.Message != "known bug: liftbridge-empty-state-panic (https://github.com/liftbridge-io/liftbridge/issues/569)" {
		t.Fatalf("skipped message %q", c.Skipped.Message)
	}
}

func TestNoKnownBugsOmitsSummaryKeys(t *testing.T) {
	t.Setenv("TMPDIR", t.TempDir())
	scenario := writeJUnitScenario(t, "plain", junitScenario("plain-pass", "PASS", false))
	xmlPath := filepath.Join(t.TempDir(), "report.xml")
	code, stdout, stderr := callCLI(t, "-target-config", scenario, "-n", "1", "-seed", "1", "-json", "-junit-xml", xmlPath)
	if code != exitPass {
		t.Fatalf("exit %d\nstdout:\n%s\nstderr:\n%s", code, stdout, stderr)
	}
	if strings.Contains(stdout, "known_fail") || strings.Contains(stdout, "known_bug") {
		t.Fatalf("plain summary changed\n%s", stdout)
	}
	body := readTestFile(t, xmlPath)
	if bytes.Contains(body, []byte("<skipped")) || !bytes.Contains(body, []byte(`skipped="0"`)) {
		t.Fatalf("plain junit\n%s", body)
	}
	if bytes.Contains(bytes.Split(body, []byte("<testsuite "))[0], []byte("skipped=")) {
		t.Fatalf("root gained skipped=\n%s", body)
	}
}

func TestNoKnownBugsRejectsNonSweep(t *testing.T) {
	for _, tc := range []struct {
		name string
		args []string
	}{
		{name: "replay-bundle", args: []string{"-no-known-bugs", "-json", "-replay-bundle", t.TempDir()}},
		{name: "shrink-bundle", args: []string{"-no-known-bugs", "-json", "-shrink-bundle", t.TempDir()}},
		{name: "self-check", args: []string{"-no-known-bugs", "-json", "-self-check"}},
		{name: "default self-check", args: []string{"-no-known-bugs", "-json"}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			code, stdout, stderr := callCLI(t, tc.args...)
			if code != exitSetup || stdout != "" || !strings.Contains(stderr, noKnownBugsModeError) {
				t.Fatalf("exit=%d stdout=%q stderr=%q", code, stdout, stderr)
			}
		})
	}
}

func TestKnownBugControlCheckIsolation(t *testing.T) {
	t.Setenv("TMPDIR", t.TempDir())
	scenario := writeYAML(t, knownShell(`
check:
  command:
    command: ["/bin/sh", "-c", "printf 'seed=%s' \"${seed}\""]
    as: out
  rules:
    - else: FAIL
controls:
  planted:
    expect_verdict: "LOST WRITE"
known_bugs:
  - name: mask-fail
    issue: https://example.com/issues/99
    verdict: FAIL
    reason_regex: "seed="
`))
	for _, tc := range []struct {
		name string
		args []string
	}{
		{name: "pre-seed control default", args: []string{"-target-config", scenario, "-n", "1", "-seed", "1", "-json"}},
		{name: "pre-seed control strict", args: []string{"-target-config", scenario, "-n", "1", "-seed", "1", "-strict-exit", "-json"}},
		{name: "explicit -control", args: []string{"-target-config", scenario, "-control", "planted", "-json"}},
		{name: "explicit -control strict", args: []string{"-target-config", scenario, "-control", "planted", "-strict-exit", "-json"}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			code, stdout, stderr := callCLI(t, tc.args...)
			if code != exitControlBroken {
				t.Fatalf("exit=%d want %d\nstdout:\n%s\nstderr:\n%s", code, exitControlBroken, stdout, stderr)
			}
			if !strings.Contains(stdout, `"type":"control"`) || !strings.Contains(stdout, `"ok":false`) {
				t.Fatalf("control failure missing in stdout:\n%s", stdout)
			}
			if strings.Contains(stdout, `"type":"trial"`) || strings.Contains(stdout, "known_bug") {
				t.Fatalf("control check was masked or trials ran:\n%s", stdout)
			}
		})
	}
}

func TestKnownBugLiveLogRegexWithoutSaveBundle(t *testing.T) {
	t.Setenv("TMPDIR", t.TempDir())
	scenario := writeYAML(t, knownShell(`
check:
  command:
    command:
      - /bin/sh
      - -c
      - |
        printf '%s\n' 'panic: failed to start Raft node: nats: invalid subject' > "${dir}/node_0.log"
  rules:
    - else: FAIL
known_bugs:
  - name: liftbridge-empty-state-panic
    issue: https://github.com/liftbridge-io/liftbridge/issues/569
    verdict: FAIL
    log_regex: "panic: failed to start Raft node: nats: invalid subject"
`))
	// Intentionally omit -save-failed-bundle and -save-bundle: log_regex must scan
	// node_0.log before workdir cleanup.
	code, stdout, stderr := callCLI(t, "-target-config", scenario, "-n", "1", "-seed", "1", "-json")
	if code != exitPass {
		t.Fatalf("exit=%d want %d\nstdout:\n%s\nstderr:\n%s", code, exitPass, stdout, stderr)
	}
	assertKnownSummary(t, stdout, 1, 0, 0, 0, 0, 1)
	line := trialLine(t, stdout, 1)
	if !strings.Contains(line, `"known_bug":"liftbridge-empty-state-panic"`) ||
		!strings.Contains(line, `"known_bug_issue":"https://github.com/liftbridge-io/liftbridge/issues/569"`) {
		t.Fatalf("trial missing known_bug metadata:\n%s", line)
	}
}

func TestKnownBugUnmetSometimesStillFails(t *testing.T) {
	t.Setenv("TMPDIR", t.TempDir())
	scenario := writeYAML(t, knownShell(`
check:
  command:
    command: ["/bin/sh", "-c", "printf 'seed=%s' \"${seed}\""]
    as: out
  rules:
    - else: FAIL
properties:
  sometimes:
    - name: saw_info
      info_ops_observed: {}
      min_hits: 1
known_bugs:
  - name: known-only
    issue: https://example.com/issues/10
    verdict: FAIL
    reason_regex: "seed="
`))
	for _, strict := range []bool{false, true} {
		args := []string{"-target-config", scenario, "-n", "1", "-seed", "1", "-json"}
		if strict {
			args = append(args, "-strict-exit")
		}
		code, stdout, stderr := callCLI(t, args...)
		if code != exitFail {
			t.Fatalf("strict=%v exit=%d want %d\nstdout:\n%s\nstderr:\n%s", strict, code, exitFail, stdout, stderr)
		}
		assertKnownSummary(t, stdout, 1, 0, 0, 0, 0, 1)
	}
}

func TestKnownBugParallelJobsAggregation(t *testing.T) {
	t.Setenv("TMPDIR", t.TempDir())
	scenario := writeYAML(t, knownShell(`
check:
  command:
    command: ["/bin/sh", "-c", "printf 'seed=%s' \"${seed}\""]
    as: out
  rules:
    - if: {out_contains: "seed=1"}
      verdict: PASS
    - else: FAIL
known_bugs:
  - name: bug-a
    issue: https://example.com/issues/a
    verdict: FAIL
    reason_regex: "seed=(2|4)"
  - name: bug-b
    issue: https://example.com/issues/b
    verdict: FAIL
    reason_regex: "seed=3"
  - name: bug-zero
    issue: https://example.com/issues/z
    verdict: FAIL
    reason_regex: "seed=999"
`))
	code, stdout, stderr := callCLI(t, "-target-config", scenario, "-n", "4", "-seed", "1", "-jobs", "2", "-json")
	if code != exitPass {
		t.Fatalf("exit=%d want %d\nstdout:\n%s\nstderr:\n%s", code, exitPass, stdout, stderr)
	}
	assertKnownSummary(t, stdout, 4, 1, 0, 0, 0, 3)
	summary := summaryObject(t, stdout)
	hits, ok := summary["known_bug_hits"].(map[string]any)
	if !ok {
		t.Fatalf("known_bug_hits %#v", summary["known_bug_hits"])
	}
	if len(hits) != 3 || hits["bug-a"] != float64(2) || hits["bug-b"] != float64(1) || hits["bug-zero"] != float64(0) {
		t.Fatalf("known_bug_hits = %#v, want bug-a=2 bug-b=1 bug-zero=0", hits)
	}
}

func TestKnownBugReplayBundle(t *testing.T) {
	t.Setenv("TMPDIR", t.TempDir())
	scenario := writeYAML(t, knownShell(`
check:
  command:
    command:
      - /bin/sh
      - -c
      - |
        printf '%s\n' 'panic: replay known bug' > "${dir}/node_0.log"
  rules:
    - else: FAIL
known_bugs:
  - name: replay-known
    issue: https://example.com/issues/42
    verdict: FAIL
    log_regex: "panic: replay known bug"
`))
	bundles := t.TempDir()
	code, stdout, stderr := callCLI(t, "-target-config", scenario, "-n", "1", "-seed", "1", "-save-failed-bundle", bundles, "-json")
	if code != exitPass {
		t.Fatalf("save exit=%d want %d\nstdout:\n%s\nstderr:\n%s", code, exitPass, stdout, stderr)
	}
	saved := filepath.Join(bundles, "seed-1")
	body, err := os.ReadFile(filepath.Join(saved, "bundle.json"))
	if err != nil {
		t.Fatal(err)
	}
	var meta map[string]any
	if err := json.Unmarshal(body, &meta); err != nil {
		t.Fatal(err)
	}
	if meta["known_bug"] != "replay-known" || meta["known_bug_issue"] != "https://example.com/issues/42" {
		t.Fatalf("bundle.json missing known_bug metadata: %+v", meta)
	}

	xmlPath := filepath.Join(t.TempDir(), "replay.xml")
	code, stdout, stderr = callCLI(t, "-replay-bundle", saved, "-json", "-junit-xml", xmlPath)
	if code != exitPass {
		t.Fatalf("replay exit=%d want %d\nstdout:\n%s\nstderr:\n%s", code, exitPass, stdout, stderr)
	}
	if strings.Contains(stdout, "known_fail") || strings.Contains(stdout, "known_bug_hits") || strings.Contains(stdout, "known_bug") {
		t.Fatalf("replay JSON should omit known_bug fields:\n%s", stdout)
	}
	rawXML := readTestFile(t, xmlPath)
	if bytes.Contains(rawXML, []byte("<skipped")) {
		t.Fatalf("replay JUnit emitted <skipped>:\n%s", rawXML)
	}
	doc := parseKnownJUnit(t, rawXML)
	if doc.Tests != 1 || doc.Failures != 0 || doc.Errors != 0 || doc.Skipped != 0 || doc.Suite.Skipped != 0 {
		t.Fatalf("replay junit counts: root=%+v suite.skipped=%d", doc.parsedCounts(), doc.Suite.Skipped)
	}
	if len(doc.Suite.Cases) != 1 || doc.Suite.Cases[0].Skipped != nil || doc.Suite.Cases[0].Failure != nil || doc.Suite.Cases[0].Error != nil {
		t.Fatalf("replay junit cases: %+v", doc.Suite.Cases)
	}
}

func TestKnownBugMixedSweepJUnitParityAndXMLEscaping(t *testing.T) {
	t.Setenv("TMPDIR", t.TempDir())
	const issueURL = `https://example.com/issues?a=1&b="2"`
	scenario := writeYAML(t, knownShell(`
check:
  command:
    command: ["/bin/sh", "-c", "printf 'seed=%s' \"${seed}\""]
    as: out
  rules:
    - if: {out_contains: "seed=1"}
      verdict: PASS
    - if: {out_contains: "seed=2"}
      verdict: FAIL
    - if: {out_contains: "seed=3"}
      verdict: NONLINEARIZABLE
    - else: UNAVAILABLE
properties:
  sometimes:
    - name: saw_info
      info_ops_observed: {}
      min_hits: 1
known_bugs:
  - name: escaped-bug
    issue: '`+issueURL+`'
    verdict: FAIL
    reason_regex: "seed=2"
`))
	xmlPath := filepath.Join(t.TempDir(), "mixed.xml")
	code, stdout, stderr := callCLI(t, "-target-config", scenario, "-n", "4", "-seed", "1", "-json", "-junit-xml", xmlPath)
	if code != exitFail {
		t.Fatalf("exit=%d want %d\nstdout:\n%s\nstderr:\n%s", code, exitFail, stdout, stderr)
	}
	// 4 seeds: 1 pass, 1 known_fail, 1 correctness_fail, 1 inconclusive (+ 1 unmet sometimes).
	assertKnownSummary(t, stdout, 4, 1, 2, 1, 1, 1)
	summary := summaryObject(t, stdout)

	rawXML := readTestFile(t, xmlPath)
	if !bytes.Contains(rawXML, []byte("&amp;")) {
		t.Fatalf("expected XML-escaped & in raw output:\n%s", rawXML)
	}
	doc := parseKnownJUnit(t, rawXML)
	wantFailures := int(summary["correctness_fail"].(float64)) + 1 // +1 for unmet sometimes-saw_info
	wantErrors := int(summary["inconclusive"].(float64))
	wantSkipped := int(summary["known_fail"].(float64))
	wantTests := int(summary["seeds"].(float64)) + 1 // +1 for unmet sometimes-saw_info
	if doc.Tests != wantTests || doc.Suite.Tests != wantTests ||
		doc.Failures != wantFailures || doc.Suite.Failures != wantFailures ||
		doc.Errors != wantErrors || doc.Suite.Errors != wantErrors ||
		doc.Skipped != wantSkipped || doc.Suite.Skipped != wantSkipped {
		t.Fatalf("junit mismatch: root=(t=%d f=%d e=%d s=%d) suite=(t=%d f=%d e=%d s=%d) want=(t=%d f=%d e=%d s=%d)\n%s",
			doc.Tests, doc.Failures, doc.Errors, doc.Skipped,
			doc.Suite.Tests, doc.Suite.Failures, doc.Suite.Errors, doc.Suite.Skipped,
			wantTests, wantFailures, wantErrors, wantSkipped, rawXML)
	}
	if len(doc.Suite.Cases) != wantTests {
		t.Fatalf("got %d cases, want %d", len(doc.Suite.Cases), wantTests)
	}
	casesByName := make(map[string]knownJUnitCase, len(doc.Suite.Cases))
	for _, c := range doc.Suite.Cases {
		casesByName[c.Name] = c
	}
	if c := casesByName["seed-1"]; c.Failure != nil || c.Error != nil || c.Skipped != nil {
		t.Fatalf("seed-1 should pass: %+v", c)
	}
	if c := casesByName["seed-2"]; c.Skipped == nil || c.Failure != nil || c.Error != nil {
		t.Fatalf("seed-2 should be skipped: %+v", c)
	} else if wantMsg := "known bug: escaped-bug (" + issueURL + ")"; c.Skipped.Message != wantMsg {
		t.Fatalf("seed-2 skipped message = %q, want %q", c.Skipped.Message, wantMsg)
	}
	if c := casesByName["seed-3"]; c.Failure == nil || c.Error != nil || c.Skipped != nil {
		t.Fatalf("seed-3 should fail: %+v", c)
	}
	if c := casesByName["seed-4"]; c.Error == nil || c.Failure != nil || c.Skipped != nil {
		t.Fatalf("seed-4 should error: %+v", c)
	}
	if c := casesByName["sometimes-saw_info"]; c.Failure == nil || c.Error != nil || c.Skipped != nil {
		t.Fatalf("sometimes-saw_info should fail: %+v", c)
	}
}

func assertKnownSummary(t *testing.T, stdout string, seeds, pass, fail, correctness, inconclusive, known float64) {
	t.Helper()
	assertSummaryClassCounts(t, stdout, seeds, pass, fail, correctness, inconclusive)
	summary := summaryObject(t, stdout)
	if summary["known_fail"] != known {
		t.Fatalf("known_fail %v, want %v\n%v", summary["known_fail"], known, summary)
	}
	hits, ok := summary["known_bug_hits"].(map[string]any)
	if !ok || hits == nil {
		t.Fatalf("known_bug_hits %#v", summary["known_bug_hits"])
	}
	total := 0.0
	for _, v := range hits {
		n, ok := v.(float64)
		if !ok {
			t.Fatalf("hit %#v", v)
		}
		total += n
	}
	if total != known {
		t.Fatalf("hit total %v, want %v (%v)", total, known, hits)
	}
}

func trialLine(t *testing.T, stdout string, seed int) string {
	t.Helper()
	needle := `"seed":` + strconv.Itoa(seed)
	for _, raw := range strings.Split(stdout, "\n") {
		raw = strings.TrimSpace(raw)
		if strings.Contains(raw, `"type":"trial"`) && strings.Contains(raw, needle) {
			return raw
		}
	}
	t.Fatalf("no trial line for seed %d\n%s", seed, stdout)
	return ""
}

type knownJUnitSkip struct {
	Message string `xml:"message,attr"`
}

type knownJUnitCase struct {
	Name    string             `xml:"name,attr"`
	Skipped *knownJUnitSkip    `xml:"skipped"`
	Failure *parsedJUnitResult `xml:"failure"`
	Error   *parsedJUnitResult `xml:"error"`
}

type knownJUnitDoc struct {
	XMLName  xml.Name `xml:"testsuites"`
	Tests    int      `xml:"tests,attr"`
	Failures int      `xml:"failures,attr"`
	Errors   int      `xml:"errors,attr"`
	Skipped  int      `xml:"skipped,attr"`
	Suite    struct {
		Tests    int              `xml:"tests,attr"`
		Failures int              `xml:"failures,attr"`
		Errors   int              `xml:"errors,attr"`
		Skipped  int              `xml:"skipped,attr"`
		Cases    []knownJUnitCase `xml:"testcase"`
	} `xml:"testsuite"`
}

func (d knownJUnitDoc) parsedCounts() knownJUnitDoc { return d }

func parseKnownJUnit(t *testing.T, data []byte) knownJUnitDoc {
	t.Helper()
	var doc knownJUnitDoc
	if err := xml.Unmarshal(data, &doc); err != nil {
		t.Fatalf("unmarshal: %v\n%s", err, data)
	}
	return doc
}

package engine

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"testing"
	"time"
)

// TestInvariantsHelperProcess is a cross-platform subprocess helper for
// check.kind: invariants tests. It exits immediately unless invoked with
// GO_WANT_INVARIANTS_HELPER=1.
func TestInvariantsHelperProcess(t *testing.T) {
	if os.Getenv("GO_WANT_INVARIANTS_HELPER") != "1" {
		return
	}
	mode := os.Getenv("INVARIANTS_HELPER_MODE")
	seed := os.Getenv(EnvSeed)
	isControl := os.Getenv(EnvIsControl)

	if dumpPath := os.Getenv("INVARIANTS_DUMP_ENV"); dumpPath != "" {
		eventsPath := os.Getenv(EnvFaultEventsPath)
		eventsBytes, readErr := os.ReadFile(eventsPath)
		var parsedEvents []NemesisEvent
		eventsValid := readErr == nil && json.Unmarshal(eventsBytes, &parsedEvents) == nil
		dump := map[string]any{
			EnvTrialDir:        os.Getenv(EnvTrialDir),
			EnvDataDir:         os.Getenv(EnvDataDir),
			EnvFaultEventsPath: eventsPath,
			EnvNodeURLs:        os.Getenv(EnvNodeURLs),
			EnvSeed:            seed,
			EnvIsControl:       isControl,
			"CUSTOM_ENV":       os.Getenv("CUSTOM_ENV"),
			"events_exist":     readErr == nil,
			"events_valid":     eventsValid,
			"events_count":     len(parsedEvents),
		}
		b, _ := json.Marshal(dump)
		_ = os.WriteFile(dumpPath, b, 0o644)
	}

	switch mode {
	case "pass_sometimes_on_seed2":
		fmt.Println(`{"name":"no_lost_runs","kind":"always","passed":true,"detail":"all runs finished"}`)
		if seed == "2" {
			fmt.Println(`{"name":"cut_during_queue","kind":"sometimes","passed":true,"detail":"cut landed while queued"}`)
		} else {
			fmt.Println(`{"name":"cut_during_queue","kind":"sometimes","passed":false,"detail":"queue was empty"}`)
		}
		os.Exit(0)

	case "unmet_sometimes":
		fmt.Println(`{"name":"no_lost_runs","kind":"always","passed":true,"detail":"ok"}`)
		fmt.Println(`{"name":"cut_during_queue","kind":"sometimes","passed":false,"detail":"never queued during cut"}`)
		os.Exit(0)

	case "fail_two_always":
		fmt.Println(`{"name":"no_lost_runs","kind":"always","passed":false,"detail":"3/10 acked runs missing"}`)
		fmt.Println(`{"name":"no_duplicate_exec","kind":"always","passed":false,"detail":"run r-7 executed twice"}`)
		os.Exit(0)

	case "fail_reserved_vacuous_name":
		fmt.Println(`{"name":"no_acknowledged_writes","kind":"always","passed":false,"detail":"no_acknowledged_writes in detail too"}`)
		os.Exit(0)

	case "control_sometimes_true_live_false":
		if isControl == "1" {
			fmt.Println(`{"name":"no_lost_runs","kind":"always","passed":false,"detail":"planted failure"}`)
			fmt.Println(`{"name":"cut_during_queue","kind":"sometimes","passed":true,"detail":"control saw cut"}`)
			os.Exit(0)
		}
		fmt.Println(`{"name":"no_lost_runs","kind":"always","passed":true,"detail":"live ok"}`)
		fmt.Println(`{"name":"cut_during_queue","kind":"sometimes","passed":false,"detail":"live missed cut"}`)
		os.Exit(0)

	case "fail_always":
		fmt.Println(`{"name":"no_lost_runs","kind":"always","passed":false,"detail":"3/10 acked runs missing"}`)
		fmt.Println(`{"name":"no_duplicate_exec","kind":"always","passed":true,"detail":"no duplicates"}`)
		fmt.Println(`{"name":"cut_during_queue","kind":"sometimes","passed":false,"detail":"not observed"}`)
		os.Exit(0)

	case "fail_on_kill_node":
		eventsPath := os.Getenv(EnvFaultEventsPath)
		body, err := os.ReadFile(eventsPath)
		if err != nil {
			fmt.Fprintln(os.Stderr, "read events:", err)
			os.Exit(2)
		}
		var events []NemesisEvent
		if err := json.Unmarshal(body, &events); err != nil {
			fmt.Fprintln(os.Stderr, "parse events:", err)
			os.Exit(2)
		}
		sawKill := false
		for _, ev := range events {
			if ev.Action == "kill_node" {
				sawKill = true
				break
			}
		}
		if sawKill {
			fmt.Println(`{"name":"no_lost_runs","kind":"always","passed":false,"detail":"lost run after kill_node"}`)
		} else {
			fmt.Println(`{"name":"no_lost_runs","kind":"always","passed":true,"detail":"survived without kill_node"}`)
		}
		os.Exit(0)

	case "control_check":
		if isControl == "1" {
			fmt.Println(`{"name":"no_lost_runs","kind":"always","passed":false,"detail":"planted 2 acked runs missing"}`)
			fmt.Println(`{"name":"control_only_sometimes","kind":"sometimes","passed":true,"detail":"control ran"}`)
			os.Exit(0)
		}
		fmt.Println(`{"name":"no_lost_runs","kind":"always","passed":true,"detail":"live run ok"}`)
		fmt.Println(`{"name":"cut_during_queue","kind":"sometimes","passed":true,"detail":"observed"}`)
		os.Exit(0)

	case "malformed_json":
		fmt.Println(`{"name":"ok","kind":"always","passed":true}`)
		fmt.Println(`not-valid-json`)
		os.Exit(0)

	case "unknown_field":
		fmt.Println(`{"name":"ok","kind":"always","passed":true,"bogus":1}`)
		os.Exit(0)

	case "empty_name":
		fmt.Println(`{"name":"   ","kind":"always","passed":true}`)
		os.Exit(0)

	case "bad_kind":
		fmt.Println(`{"name":"ok","kind":"eventually","passed":true}`)
		os.Exit(0)

	case "missing_passed":
		fmt.Println(`{"name":"ok","kind":"always","detail":"forgot passed"}`)
		os.Exit(0)

	case "duplicate_name":
		fmt.Println(`{"name":"dup","kind":"always","passed":true}`)
		fmt.Println(`{"name":"dup","kind":"sometimes","passed":false}`)
		os.Exit(0)

	case "empty_output":
		fmt.Println("")
		fmt.Println("   ")
		os.Exit(0)

	case "nonzero_exit":
		fmt.Fprintln(os.Stderr, "checker crashed: storage unreadable")
		fmt.Println(`{"name":"ok","kind":"always","passed":true}`)
		os.Exit(1)

	case "sleep_timeout":
		fmt.Fprintln(os.Stderr, "waiting for drain...")
		time.Sleep(5 * time.Second)
		os.Exit(0)

	default:
		fmt.Println(`{"name":"no_lost_runs","kind":"always","passed":true,"detail":"ok"}`)
		os.Exit(0)
	}
}

func invariantsHelperCmd(t *testing.T) string {
	t.Helper()
	exe, err := os.Executable()
	if err != nil {
		t.Fatal(err)
	}
	return exe
}

func invariantsScenarioYAML(exe, mode string, extraCheck, extraTop string) string {
	return fmt.Sprintf(`
name: inv-test
binary: {default: /bin/sh}
args: ["-c", "true"]
start: {wait_exit: true}
kill:
  at: delay
  delay: {min_ms: 0, max_ms: 1}
check:
  kind: invariants
  command: [%q, "-test.run=^TestInvariantsHelperProcess$"]
  env:
    GO_WANT_INVARIANTS_HELPER: "1"
    INVARIANTS_HELPER_MODE: %q
%s
%s
`, exe, mode, extraCheck, extraTop)
}

func TestInvariantsYAMLValidation(t *testing.T) {
	const head = "name: inv-val\n"
	validArgv := head + `
check:
  kind: invariants
  command: ["/bin/sh", "-c", "true"]
  timeout: 15s
  env:
    FOO: "${dir}"
known_bugs:
  - name: lost-runs
    issue: https://example.com/issues/1
    verdict: FAIL
    property: no_lost_runs
    reason_regex: "missing"
`
	if _, err := LoadYAMLTarget(writeYAML(t, validArgv)); err != nil {
		t.Fatalf("valid argv invariants config rejected: %v", err)
	}

	validMap := head + `
check:
  kind: invariants
  command:
    command: ["/bin/sh", "-c", "true"]
`
	if _, err := LoadYAMLTarget(writeYAML(t, validMap)); err != nil {
		t.Fatalf("valid mapping invariants config rejected: %v", err)
	}

	for _, tc := range []struct {
		name string
		body string
		want string
	}{
		{
			name: "unknown kind",
			body: head + "check:\n  kind: custom\n  command: [/bin/true]\n",
			want: "not supported",
		},
		{
			name: "whitespace kind",
			body: head + "check:\n  kind: \" invariants \"\n  command: [/bin/true]\n",
			want: "not supported",
		},
		{
			name: "empty command",
			body: head + "check:\n  kind: invariants\n",
			want: "non-empty check.command",
		},
		{
			name: "blank command[0]",
			body: head + "check:\n  kind: invariants\n  command: [\"  \"]\n",
			want: "non-empty check.command",
		},
		{
			name: "command.as rejected",
			body: head + "check:\n  kind: invariants\n  command:\n    command: [/bin/true]\n    as: out\n",
			want: "command.as",
		},
		{
			name: "rules incompatible",
			body: head + "check:\n  kind: invariants\n  command: [/bin/true]\n  rules:\n    - else: PASS\n",
			want: "cannot be combined",
		},
		{
			name: "porcupine incompatible",
			body: head + "check:\n  kind: invariants\n  command: [/bin/true]\n  porcupine: true\n",
			want: "cannot be combined",
		},
		{
			name: "bad timeout",
			body: head + "check:\n  kind: invariants\n  command: [/bin/true]\n  timeout: -1s\n",
			want: "positive duration",
		},
		{
			name: "blank timeout",
			body: head + "check:\n  kind: invariants\n  command: [/bin/true]\n  timeout: \"   \"\n",
			want: "check.timeout is empty",
		},
		{
			name: "argv command without kind",
			body: head + "check:\n  command: [/bin/true]\n",
			want: "requires check.kind: invariants",
		},
		{
			name: "timeout without kind",
			body: head + "check:\n  timeout: 5s\n",
			want: "requires check.kind: invariants",
		},
		{
			name: "env without kind",
			body: head + "check:\n  env: {A: \"1\"}\n",
			want: "requires check.kind: invariants",
		},
		{
			name: "kind inside properties.always",
			body: head + "properties:\n  always:\n    - kind: invariants\n      command: [/bin/true]\n",
			want: "does not support check.kind",
		},
		{
			name: "unknown key inside command mapping",
			body: head + "check:\n  kind: invariants\n  command:\n    command: [/bin/true]\n    nope: 1\n",
			want: "nope",
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			p := writeYAML(t, tc.body)
			_, err := LoadYAMLTarget(p)
			if err == nil || !strings.Contains(err.Error(), tc.want) {
				t.Fatalf("LoadYAMLTarget error = %v, want substring %q", err, tc.want)
			}
			code, stdout, stderr := callCLI(t, "-target-config", p, "-json")
			if code != exitSetup || stdout != "" || !strings.Contains(stderr, tc.want) {
				t.Fatalf("exit=%d stdout=%q stderr=%q", code, stdout, stderr)
			}
		})
	}
}

func TestInvariantsPassAndSometimesSweep(t *testing.T) {
	t.Setenv("TMPDIR", t.TempDir())
	exe := invariantsHelperCmd(t)
	scenario := writeYAML(t, invariantsScenarioYAML(exe, "pass_sometimes_on_seed2", "", ""))

	for _, extra := range [][]string{nil, {"-strict-exit"}} {
		args := append([]string{"-target-config", scenario, "-n", "2", "-seed", "1", "-json"}, extra...)
		code, stdout, stderr := callCLI(t, args...)
		if code != exitPass {
			t.Fatalf("args=%v exit=%d want 0\nstdout:\n%s\nstderr:\n%s", args, code, stdout, stderr)
		}
		assertSummaryClassCounts(t, stdout, 2, 2, 0, 0, 0)
		summary := summaryObject(t, stdout)
		props, ok := summary["properties"].([]any)
		if !ok || len(props) != 2 {
			t.Fatalf("summary.properties = %#v, want 2 entries", summary["properties"])
		}
		byName := map[string]map[string]any{}
		for _, raw := range props {
			m := raw.(map[string]any)
			byName[m["name"].(string)] = m
		}
		if m := byName["no_lost_runs"]; m["kind"] != "always" || m["hits"] != float64(2) || m["total_trials"] != float64(2) || m["passed"] != true {
			t.Fatalf("no_lost_runs summary = %#v", m)
		}
		if m := byName["cut_during_queue"]; m["kind"] != "sometimes" || m["hits"] != float64(1) || m["min_hits"] != float64(1) || m["total_trials"] != float64(2) || m["passed"] != true {
			t.Fatalf("cut_during_queue summary = %#v", m)
		}
	}
}

func TestInvariantsUnmetSometimesFailsSweep(t *testing.T) {
	t.Setenv("TMPDIR", t.TempDir())
	exe := invariantsHelperCmd(t)
	scenario := writeYAML(t, invariantsScenarioYAML(exe, "unmet_sometimes", "", ""))

	for _, strict := range []bool{false, true} {
		xmlPath := filepath.Join(t.TempDir(), fmt.Sprintf("unmet-%v.xml", strict))
		args := []string{"-target-config", scenario, "-n", "2", "-seed", "1", "-json", "-junit-xml", xmlPath}
		if strict {
			args = append(args, "-strict-exit")
		}
		code, stdout, stderr := callCLI(t, args...)
		if code != exitFail {
			t.Fatalf("strict=%v exit=%d want %d\nstdout:\n%s\nstderr:\n%s", strict, code, exitFail, stdout, stderr)
		}
		assertSummaryClassCounts(t, stdout, 2, 2, 0, 0, 0)
		if !strings.Contains(stderr, "UNMET_SOMETIMES cut_during_queue") {
			t.Fatalf("missing UNMET_SOMETIMES in stderr:\n%s", stderr)
		}
		doc := parseKnownJUnit(t, readTestFile(t, xmlPath))
		if doc.Tests != 3 || doc.Failures != 1 || doc.Errors != 0 {
			t.Fatalf("junit counts: %+v", doc.parsedCounts())
		}
		foundSometimes := false
		for _, c := range doc.Suite.Cases {
			if c.Name == "sometimes-cut_during_queue" && c.Failure != nil {
				foundSometimes = true
			}
		}
		if !foundSometimes {
			t.Fatalf("missing sometimes-cut_during_queue failure case: %+v", doc.Suite.Cases)
		}
	}
}

func TestInvariantsAlwaysFailExplainReplayAndJUnit(t *testing.T) {
	t.Setenv("TMPDIR", t.TempDir())
	exe := invariantsHelperCmd(t)
	scenario := writeYAML(t, invariantsScenarioYAML(exe, "fail_always", "", ""))
	bundles := t.TempDir()
	xmlPath := filepath.Join(t.TempDir(), "fail.xml")

	code, stdout, stderr := callCLI(t, "-target-config", scenario, "-n", "1", "-seed", "1", "-strict-exit", "-json", "-save-failed-bundle", bundles, "-junit-xml", xmlPath)
	if code != exitFail {
		t.Fatalf("exit=%d want %d\nstdout:\n%s\nstderr:\n%s", code, exitFail, stdout, stderr)
	}
	assertSummaryClassCounts(t, stdout, 1, 0, 1, 1, 0)

	// Verify JUnit includes invariant property name and detail on failure.
	doc := parseKnownJUnit(t, readTestFile(t, xmlPath))
	if doc.Tests != 2 || doc.Failures != 2 || doc.Errors != 0 {
		t.Fatalf("junit root=%+v", doc.parsedCounts())
	}
	c0 := doc.Suite.Cases[0]
	if c0.Failure == nil || !strings.Contains(c0.Failure.Message, "no_lost_runs") || !strings.Contains(c0.Failure.Message, "3/10 acked runs missing") {
		t.Fatalf("seed-1 junit failure = %+v", c0.Failure)
	}

	// Verify bundle saved invariants.json and triage.json.
	bundleDir := filepath.Join(bundles, "seed-1")
	inv, err := loadInvariantsFile(bundleDir)
	if err != nil || len(inv) != 3 {
		t.Fatalf("loadInvariantsFile = %v, %+v", err, inv)
	}
	if inv[0].Name != "no_lost_runs" || inv[0].Passed {
		t.Fatalf("inv[0] = %+v", inv[0])
	}

	// Verify fuss explain renders failed always and unobserved sometimes cleanly.
	exp, err := ExplainBundle(bundleDir, ExplainOptions{NoLogs: true})
	if err != nil {
		t.Fatal(err)
	}
	out := formatAll(t, exp)
	for _, want := range []string{"no_lost_runs", "3/10 acked runs missing", "cut_during_queue"} {
		if !strings.Contains(out.text, want) {
			t.Fatalf("explain text missing %q:\n%s", want, out.text)
		}
		if !strings.Contains(out.md, want) {
			t.Fatalf("explain md missing %q:\n%s", want, out.md)
		}
		if !strings.Contains(out.json, want) {
			t.Fatalf("explain json missing %q:\n%s", want, out.json)
		}
	}

	// Verify -replay-bundle reproduces the same failed invariant cleanly.
	code, stdout, stderr = callCLI(t, "-replay-bundle", bundleDir)
	if code != exitPass {
		t.Fatalf("replay exit=%d want 0\nstdout:\n%s\nstderr:\n%s", code, stdout, stderr)
	}
}

func TestInvariantsAutoShrink(t *testing.T) {
	t.Setenv("TMPDIR", t.TempDir())
	exe := invariantsHelperCmd(t)
	scenario := writeYAML(t, fmt.Sprintf(`
name: inv-shrink
binary: {default: /bin/sh}
topology:
  nodes: 1
  data_dir: "${dir}/node${i}"
  ports: {base: 0}
  start: ["/bin/sh", "-c", "mkdir -p \"${data_dir}\" && touch \"${data_dir}/ready\" && exec sleep 30"]
  ready:
    file: "${data_dir}/ready"
    timeout: 5s
nemesis:
  warmup: 50ms
  duration: 300ms
  interval: 100ms
  quiet_period: 50ms
  actions:
    - type: kill_node
      target: "0"
      restart_delay: 20ms
      weight: 1
    - type: pause_node
      target: "0"
      pause_duration: 50ms
      weight: 1
check:
  kind: invariants
  command: [%q, "-test.run=^TestInvariantsHelperProcess$"]
  env:
    GO_WANT_INVARIANTS_HELPER: "1"
    INVARIANTS_HELPER_MODE: "fail_on_kill_node"
`, exe))

	// Find a seed whose schedule has at least 2 faults including a kill_node.
	var picked int64
	var summary map[string]any
	for s := int64(1); s <= 10; s++ {
		code, stdout, stderr := callCLI(t, "-target-config", scenario, "-n", "1", "-seed", strconv.FormatInt(s, 10), "-auto-shrink", "-shrink-attempts", "8", "-strict-exit", "-json")
		if code != exitFail {
			continue
		}
		sm := summaryObject(t, stdout)
		if as, ok := sm["auto_shrink"].(map[string]any); ok {
			if _, hasErr := as["error"]; !hasErr {
				picked = s
				summary = sm
				break
			}
		}
		t.Logf("seed=%d stderr=%s", s, stderr)
	}
	if picked == 0 {
		t.Fatal("no seed triggered auto-shrink on invariants CorrectnessFail")
	}
	as := summary["auto_shrink"].(map[string]any)
	after := int(as["after"].(float64))
	if after != 1 {
		t.Fatalf("seed=%d auto_shrink = %+v, want after=1", picked, as)
	}
	bundleDir, _ := as["bundle"].(string)
	inv, err := loadInvariantsFile(bundleDir)
	if err != nil || len(inv) == 0 || inv[0].Name != "no_lost_runs" || inv[0].Passed {
		t.Fatalf("minimized bundle invariants = %v, %+v", err, inv)
	}
}

func TestInvariantsFailClosedInconclusive(t *testing.T) {
	t.Setenv("TMPDIR", t.TempDir())
	exe := invariantsHelperCmd(t)

	for _, tc := range []struct {
		mode   string
		extra  string
		reason string
	}{
		{mode: "malformed_json", reason: "invariants_invalid_jsonl"},
		{mode: "unknown_field", reason: "invariants_invalid_jsonl"},
		{mode: "empty_name", reason: "invariants_invalid_jsonl"},
		{mode: "bad_kind", reason: "invariants_invalid_jsonl"},
		{mode: "missing_passed", reason: "invariants_invalid_jsonl"},
		{mode: "duplicate_name", reason: "invariants_invalid_jsonl"},
		{mode: "empty_output", reason: "invariants_empty"},
		{mode: "nonzero_exit", reason: "invariants_exec_error"},
		{mode: "sleep_timeout", extra: "  timeout: 150ms", reason: "invariants_timeout"},
	} {
		t.Run(tc.mode, func(t *testing.T) {
			scenario := writeYAML(t, invariantsScenarioYAML(exe, tc.mode, tc.extra, ""))
			xmlPath := filepath.Join(t.TempDir(), tc.mode+".xml")
			code, stdout, stderr := callCLI(t, "-target-config", scenario, "-n", "1", "-seed", "1", "-strict-exit", "-json", "-junit-xml", xmlPath)
			if code != exitInconclusive {
				t.Fatalf("mode=%s exit=%d want %d\nstdout:\n%s\nstderr:\n%s", tc.mode, code, exitInconclusive, stdout, stderr)
			}
			assertSummaryClassCounts(t, stdout, 1, 0, 1, 0, 1)
			doc := parseKnownJUnit(t, readTestFile(t, xmlPath))
			if doc.Errors != 1 || doc.Failures != 0 || doc.Suite.Cases[0].Error == nil {
				t.Fatalf("mode=%s junit=%+v", tc.mode, doc)
			}
			if doc.Suite.Cases[0].Error.Type != tc.reason {
				t.Fatalf("mode=%s error type=%q want %q", tc.mode, doc.Suite.Cases[0].Error.Type, tc.reason)
			}
		})
	}

	t.Run("pre-cancelled context", func(t *testing.T) {
		scenario := writeYAML(t, invariantsScenarioYAML(exe, "pass_sometimes_on_seed2", "", ""))
		y, err := LoadYAMLTarget(scenario)
		if err != nil {
			t.Fatal(err)
		}
		dir := t.TempDir()
		at, err := y.Init(1, dir, "/bin/sh")
		if err != nil {
			t.Fatal(err)
		}
		ctx, cancel := context.WithCancel(context.Background())
		cancel()
		bt := at.(*BaseTrial)
		bt.ctx = ctx
		cr := y.checkInvariants(bt, "live")
		if cr.Verdict != "UNKNOWN" || cr.Reason != "invariants_canceled" {
			t.Fatalf("cr = %+v, want UNKNOWN invariants_canceled", cr)
		}
		if ClassifyTrial(TrialFacts{Verdict: cr.Verdict, Reason: cr.Reason}) != ClassInconclusive {
			t.Fatalf("expected ClassInconclusive for %+v", cr)
		}
	})
}

func TestInvariantsKnownBugsAndControlIsolation(t *testing.T) {
	t.Setenv("TMPDIR", t.TempDir())
	exe := invariantsHelperCmd(t)
	const knownBlock = `
known_bugs:
  - name: known-lost-runs
    issue: https://example.com/issues/42
    verdict: FAIL
    property: no_lost_runs
    reason_regex: "acked runs missing"
`
	scenario := writeYAML(t, invariantsScenarioYAML(exe, "fail_always", "", knownBlock))
	bundles := t.TempDir()
	xmlPath := filepath.Join(t.TempDir(), "known.xml")

	// Live sweep with matching known_bugs: ClassKnownFail, exit 0 (note: unmet
	// sometimes is emitted by fail_always, so use a mode without unmet sometimes
	// for exit 0 check; verify here that known_fail=1 and junit skipped=1).
	code, stdout, stderr := callCLI(t, "-target-config", scenario, "-n", "1", "-seed", "1", "-strict-exit", "-json", "-save-failed-bundle", bundles, "-junit-xml", xmlPath)
	// fail_always also emits cut_during_queue=false (unmet sometimes -> exit 1),
	// while seed-1 itself is ClassKnownFail.
	if code != exitFail {
		t.Fatalf("expected exit 1 due to unmet sometimes, got %d\nstdout:\n%s\nstderr:\n%s", code, stdout, stderr)
	}
	assertKnownSummary(t, stdout, 1, 0, 0, 0, 0, 1)

	// Without unmet sometimes, known_fail exits 0 in both default and -strict-exit.
	knownPassScenario := writeYAML(t, fmt.Sprintf(`
name: inv-known-pass
binary: {default: /bin/sh}
args: ["-c", "true"]
start: {wait_exit: true}
kill:
  at: delay
  delay: {min_ms: 0, max_ms: 1}
check:
  kind: invariants
  command: ["/bin/sh", "-c", "printf '{\"name\":\"no_lost_runs\",\"kind\":\"always\",\"passed\":false,\"detail\":\"3/10 acked runs missing\"}\n'"]
%s
`, knownBlock))
	for _, extra := range [][]string{nil, {"-strict-exit"}} {
		knownXML := filepath.Join(t.TempDir(), "known-pass.xml")
		knownBundles := t.TempDir()
		args := append([]string{"-target-config", knownPassScenario, "-n", "1", "-seed", "1", "-json", "-save-failed-bundle", knownBundles, "-junit-xml", knownXML}, extra...)
		code, stdout, stderr := callCLI(t, args...)
		if code != exitPass {
			t.Fatalf("args=%v exit=%d want 0\nstdout:\n%s\nstderr:\n%s", args, code, stdout, stderr)
		}
		assertKnownSummary(t, stdout, 1, 0, 0, 0, 0, 1)
		line := trialLine(t, stdout, 1)
		if !strings.Contains(line, `"known_bug":"known-lost-runs"`) || !strings.Contains(line, `"known_bug_issue":"https://example.com/issues/42"`) {
			t.Fatalf("trial missing known_bug metadata: %s", line)
		}
		doc := parseKnownJUnit(t, readTestFile(t, knownXML))
		if doc.Skipped != 1 || doc.Failures != 0 || doc.Errors != 0 || doc.Suite.Cases[0].Skipped == nil {
			t.Fatalf("junit = %+v", doc)
		}
		exp, err := ExplainBundle(filepath.Join(knownBundles, "seed-1"), ExplainOptions{NoLogs: true})
		if err != nil {
			t.Fatal(err)
		}
		var textBuf bytes.Buffer
		if err := exp.FormatText(&textBuf); err != nil {
			t.Fatal(err)
		}
		if !strings.Contains(textBuf.String(), "known_bug: known-lost-runs (https://example.com/issues/42)") ||
			!strings.Contains(textBuf.String(), "no_lost_runs") {
			t.Fatalf("explain text:\n%s", textBuf.String())
		}
	}

	// -no-known-bugs disables masking.
	code, stdout, stderr = callCLI(t, "-no-known-bugs", "-strict-exit", "-target-config", knownPassScenario, "-n", "1", "-seed", "1", "-json")
	if code != exitFail {
		t.Fatalf("-no-known-bugs exit=%d want %d\nstdout:\n%s\nstderr:\n%s", code, exitFail, stdout, stderr)
	}
	assertSummaryClassCounts(t, stdout, 1, 0, 1, 1, 0)
	if strings.Contains(stdout, "known_fail") {
		t.Fatalf("-no-known-bugs leaked known_fail:\n%s", stdout)
	}

	// Broken control is NEVER masked by known_bugs (exits 3).
	brokenCtl := writeYAML(t, invariantsScenarioYAML(exe, "control_check", "", `
controls:
  planted:
    expect_verdict: "LOST WRITE"
`+knownBlock))
	code, stdout, stderr = callCLI(t, "-target-config", brokenCtl, "-n", "1", "-seed", "1", "-strict-exit", "-json")
	if code != exitControlBroken {
		t.Fatalf("broken control exit=%d want %d\nstdout:\n%s\nstderr:\n%s", code, exitControlBroken, stdout, stderr)
	}

	// Passing control (FUSS_IS_CONTROL=1 -> FAIL matching expect_verdict: FAIL)
	// runs before live seeds and never pollutes live sometimes tallies.
	okCtl := writeYAML(t, invariantsScenarioYAML(exe, "control_check", "", `
controls:
  planted:
    expect_verdict: FAIL
`+knownBlock))
	code, stdout, stderr = callCLI(t, "-target-config", okCtl, "-n", "1", "-seed", "1", "-strict-exit", "-json")
	if code != exitPass {
		t.Fatalf("ok control + live pass exit=%d want 0\nstdout:\n%s\nstderr:\n%s", code, stdout, stderr)
	}
	if strings.Contains(stdout, "control_only_sometimes") {
		t.Fatalf("control sometimes leaked into live summary:\n%s", stdout)
	}

	// Control returning sometimes=true must NOT satisfy sweep-level sometimes
	// when live trials return sometimes=false.
	ctlSometimesScenario := writeYAML(t, invariantsScenarioYAML(exe, "control_sometimes_true_live_false", "", `
controls:
  planted:
    expect_verdict: FAIL
`))
	code, stdout, stderr = callCLI(t, "-target-config", ctlSometimesScenario, "-n", "2", "-seed", "1", "-strict-exit", "-json")
	if code != exitFail {
		t.Fatalf("control sometimes=true + live sometimes=false exit=%d want %d\nstdout:\n%s\nstderr:\n%s", code, exitFail, stdout, stderr)
	}
	if !strings.Contains(stderr, "UNMET_SOMETIMES cut_during_queue") {
		t.Fatalf("expected UNMET_SOMETIMES cut_during_queue in stderr:\n%s", stderr)
	}
}

func TestInvariantsMultiFailureAntiMaskingAndReservedNames(t *testing.T) {
	t.Setenv("TMPDIR", t.TempDir())
	exe := invariantsHelperCmd(t)

	// 1. Two failed always invariants (no_lost_runs + no_duplicate_exec) with a
	// known_bugs rule matching ONLY no_lost_runs must stay ClassCorrectnessFail.
	partialByProp := writeYAML(t, invariantsScenarioYAML(exe, "fail_two_always", "", `
known_bugs:
  - name: known-lost-runs
    issue: https://example.com/issues/42
    verdict: FAIL
    property: no_lost_runs
    reason_regex: "acked runs missing"
`))
	xmlPath := filepath.Join(t.TempDir(), "partial-prop.xml")
	code, stdout, stderr := callCLI(t, "-target-config", partialByProp, "-n", "1", "-seed", "1", "-strict-exit", "-json", "-junit-xml", xmlPath)
	if code != exitFail {
		t.Fatalf("partial known_bug match exit=%d want %d\nstdout:\n%s\nstderr:\n%s", code, exitFail, stdout, stderr)
	}
	assertKnownSummary(t, stdout, 1, 0, 1, 1, 0, 0)
	doc := parseKnownJUnit(t, readTestFile(t, xmlPath))
	if doc.Failures != 1 || doc.Skipped != 0 || doc.Suite.Cases[0].Failure == nil {
		t.Fatalf("partial match should emit <failure>, not <skipped>: %+v", doc)
	}

	// 2. A property-less known_bugs rule whose reason_regex matches only the
	// first invariant's detail must also NOT mask the second failed invariant.
	partialByRegex := writeYAML(t, invariantsScenarioYAML(exe, "fail_two_always", "", `
known_bugs:
  - name: regex-only-first
    issue: https://example.com/issues/43
    verdict: FAIL
    reason_regex: "acked runs missing"
`))
	code, stdout, stderr = callCLI(t, "-target-config", partialByRegex, "-n", "1", "-seed", "1", "-strict-exit", "-json")
	if code != exitFail {
		t.Fatalf("regex-only partial match exit=%d want %d\nstdout:\n%s\nstderr:\n%s", code, exitFail, stdout, stderr)
	}
	assertKnownSummary(t, stdout, 1, 0, 1, 1, 0, 0)

	// 3. When BOTH failed always invariants are covered by known_bugs rules, the
	// trial becomes ClassKnownFail (exit 0, JUnit <skipped>).
	bothCovered := writeYAML(t, invariantsScenarioYAML(exe, "fail_two_always", "", `
known_bugs:
  - name: known-lost-runs
    issue: https://example.com/issues/42
    verdict: FAIL
    property: no_lost_runs
    reason_regex: "acked runs missing"
  - name: known-dup-exec
    issue: https://example.com/issues/44
    verdict: FAIL
    property: no_duplicate_exec
    reason_regex: "executed twice"
`))
	bothXML := filepath.Join(t.TempDir(), "both.xml")
	code, stdout, stderr = callCLI(t, "-target-config", bothCovered, "-n", "1", "-seed", "1", "-strict-exit", "-json", "-junit-xml", bothXML)
	if code != exitPass {
		t.Fatalf("both covered exit=%d want 0\nstdout:\n%s\nstderr:\n%s", code, stdout, stderr)
	}
	assertKnownSummary(t, stdout, 1, 0, 0, 0, 0, 1)
	bothDoc := parseKnownJUnit(t, readTestFile(t, bothXML))
	if bothDoc.Skipped != 1 || bothDoc.Failures != 0 || bothDoc.Suite.Cases[0].Skipped == nil {
		t.Fatalf("both covered junit = %+v", bothDoc)
	}

	// 4. An invariant named "no_acknowledged_writes" (or mentioning it in detail)
	// with passed=false must classify as ClassCorrectnessFail, never ClassInconclusive.
	reservedScenario := writeYAML(t, invariantsScenarioYAML(exe, "fail_reserved_vacuous_name", "", ""))
	reservedXML := filepath.Join(t.TempDir(), "reserved.xml")
	code, stdout, stderr = callCLI(t, "-target-config", reservedScenario, "-n", "1", "-seed", "1", "-strict-exit", "-json", "-junit-xml", reservedXML)
	if code != exitFail {
		t.Fatalf("reserved name exit=%d want %d (not inconclusive %d)\nstdout:\n%s\nstderr:\n%s", code, exitFail, exitInconclusive, stdout, stderr)
	}
	assertSummaryClassCounts(t, stdout, 1, 0, 1, 1, 0)
	resDoc := parseKnownJUnit(t, readTestFile(t, reservedXML))
	if resDoc.Failures != 1 || resDoc.Errors != 0 || resDoc.Suite.Cases[0].Failure == nil {
		t.Fatalf("reserved name junit = %+v", resDoc)
	}
}

func TestInvariantsEnvVarsAndFaultEventsFile(t *testing.T) {
	t.Setenv("TMPDIR", t.TempDir())
	exe := invariantsHelperCmd(t)
	liveDump := filepath.Join(t.TempDir(), "live-env.json")
	ctlDump := filepath.Join(t.TempDir(), "ctl-env.json")

	scenario := writeYAML(t, fmt.Sprintf(`
name: inv-env
binary: {default: /bin/sh}
topology:
  nodes: 1
  client_via_proxy: true
  data_dir: "${dir}/node${i}"
  ports:
    base: 0
    client_base: 0
  start: ["/bin/sh", "-c", "mkdir -p \"${data_dir}\" && touch \"${data_dir}/ready\" && exec sleep 30"]
  ready:
    file: "${data_dir}/ready"
    timeout: 5s
nemesis:
  warmup: 30ms
  duration: 120ms
  interval: 50ms
  quiet_period: 30ms
  actions:
    - type: kill_node
      target: "0"
      restart_delay: 10ms
      weight: 1
check:
  kind: invariants
  command: [%q, "-test.run=^TestInvariantsHelperProcess$"]
  env:
    GO_WANT_INVARIANTS_HELPER: "1"
    INVARIANTS_HELPER_MODE: "control_check"
    INVARIANTS_DUMP_ENV: %q
    CUSTOM_ENV: "seed-${seed}"
    FUSS_IS_CONTROL: "999"
    FUSS_SEED: "999"
controls:
  planted:
    expect_verdict: FAIL
`, exe, liveDump))

	code, stdout, stderr := callCLI(t, "-target-config", scenario, "-n", "1", "-seed", "7", "-json")
	if code != exitPass {
		t.Fatalf("live exit=%d want 0\nstdout:\n%s\nstderr:\n%s", code, stdout, stderr)
	}
	var got map[string]any
	if err := json.Unmarshal(readTestFile(t, liveDump), &got); err != nil {
		t.Fatal(err)
	}
	if got[EnvTrialDir] == "" || got[EnvDataDir] == "" || got[EnvFaultEventsPath] == "" {
		t.Fatalf("missing trial/data/events env: %+v", got)
	}
	if !strings.HasPrefix(got[EnvNodeURLs].(string), "http://127.0.0.1:") {
		t.Fatalf("FUSS_NODE_URLS = %q", got[EnvNodeURLs])
	}
	if got[EnvSeed] != "7" || got[EnvIsControl] != "0" || got["CUSTOM_ENV"] != "seed-7" {
		t.Fatalf("seed/control/custom mismatch: %+v", got)
	}
	if got["events_exist"] != true || got["events_valid"] != true || got["events_count"].(float64) < 1 {
		t.Fatalf("FUSS_FAULT_EVENTS_PATH not flushed before check: %+v", got)
	}

	// Verify FUSS_IS_CONTROL=1 and FUSS_FAULT_EVENTS_PATH exists on control run.
	ctlScenario := writeYAML(t, fmt.Sprintf(`
name: inv-ctl-env
binary: {default: /bin/sh}
check:
  kind: invariants
  command: [%q, "-test.run=^TestInvariantsHelperProcess$"]
  env:
    GO_WANT_INVARIANTS_HELPER: "1"
    INVARIANTS_HELPER_MODE: "control_check"
    INVARIANTS_DUMP_ENV: %q
controls:
  planted:
    expect_verdict: FAIL
`, exe, ctlDump))
	code, stdout, stderr = callCLI(t, "-target-config", ctlScenario, "-control", "planted", "-seed", "9", "-json")
	if code != exitPass {
		t.Fatalf("control exit=%d want 0\nstdout:\n%s\nstderr:\n%s", code, stdout, stderr)
	}
	var ctlGot map[string]any
	if err := json.Unmarshal(readTestFile(t, ctlDump), &ctlGot); err != nil {
		t.Fatal(err)
	}
	if ctlGot[EnvIsControl] != "1" || ctlGot[EnvSeed] != "9" || ctlGot["events_exist"] != true || ctlGot["events_valid"] != true {
		t.Fatalf("control env dump mismatch: %+v", ctlGot)
	}
}

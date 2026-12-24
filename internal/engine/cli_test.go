package engine

import (
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

type cliExit int

func callCLI(t *testing.T, args ...string) (int, string, string) {
	t.Helper()
	restoreBundleGlobals(t)
	oldExit := exitProcess
	t.Cleanup(func() { exitProcess = oldExit })
	exitProcess = func(code int) { panic(cliExit(code)) }
	return captureOutput(t, func() (code int) {
		defer func() {
			if failure := recover(); failure != nil {
				if status, ok := failure.(cliExit); ok {
					code = int(status)
				} else {
					panic(failure)
				}
			}
		}()
		return Main(args)
	})
}

func TestCLIRejectsInvalidFlags(t *testing.T) {
	missing := filepath.Join(t.TempDir(), "missing")
	for _, tc := range []struct {
		name string
		args []string
		want string
	}{
		{"unknown flag", []string{"-bogus"}, "flag provided but not defined"},
		{"zero jobs", []string{"-jobs=0"}, "-jobs must be at least 1"},
		{"auto shrink fake", []string{"-adapter=fake", "-auto-shrink"}, "needs a YAML target"},
		{"auto shrink replay", []string{"-replay-bundle", "saved", "-auto-shrink"}, "requires a live YAML trial run"},
		{"save and replay", []string{"-save-bundle", "out", "-replay-bundle", "saved"}, "cannot be set together"},
		{"save and shrink", []string{"-save-bundle", "out", "-shrink-bundle", "saved"}, "cannot be combined"},
		{"save multiple seeds", []string{"-save-bundle", "out", "-n", "2"}, "-n must be 1"},
		{"replay with config", []string{"-replay-bundle", "saved", "-target-config", "scenario.yaml"}, "loads the scenario from the bundle"},
		{"shrink with adapter", []string{"-shrink-bundle", "saved", "-adapter", "fake"}, "loads the scenario from the bundle"},
		{"export multiple seeds", []string{"-export-edn", "out", "-n", "2"}, "-n must be 1"},
		{"adapter with config", []string{"-adapter", "fake", "-target-config", "scenario.yaml"}, "cannot be set together"},
		{"missing scenario", []string{"-target-config", missing}, "target-config " + missing},
		{"unknown adapter", []string{"-adapter", "unregistered-adapter"}, "pass -target-config=examples/<name>/<name>.yaml"},
		{"bundle without YAML", []string{"-adapter", "fake", "-save-bundle", "out"}, "-save-bundle needs a YAML target"},
		{"failed bundle without YAML", []string{"-adapter", "fake", "-save-failed-bundle", "out"}, "-save-failed-bundle needs a YAML target"},
		{"removed Dagu flags", []string{"-kill-at", "file"}, "built-in Dagu adapter was removed"},
		{"no target", []string{"-self-check=false"}, "no target"},
		{"unknown control", []string{"-control", "unsupported"}, "unknown -control"},
		{"missing replay", []string{"-replay-bundle", missing}, "replay bundle"},
		{"missing shrink input", []string{"-shrink-bundle", missing}, "replay bundle"},
		{"invalid attempts", []string{"-shrink-bundle", missing, "-shrink-attempts=0"}, "must be at least 1"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			code, stdout, stderr := callCLI(t, tc.args...)
			if code != exitSetup || !strings.Contains(stderr, tc.want) {
				t.Fatalf("exit=%d stdout=%q stderr=%q, want setup error containing %q", code, stdout, stderr, tc.want)
			}
		})
	}
}

func TestCLIJSONControlUsesFakeAdapter(t *testing.T) {
	code, stdout, stderr := callCLI(t, "-control=stranded", "-json", "-seed=42")
	var got struct {
		Type string
		Name string
		Seed int
		OK   bool
	}
	if err := json.Unmarshal([]byte(stdout), &got); err != nil {
		t.Fatalf("control output %q: %v", stdout, err)
	}
	if code != exitPass || got.Type != "control" || got.Name != "stranded" || got.Seed != 42 || !got.OK {
		t.Fatalf("exit=%d control=%+v stderr=%q", code, got, stderr)
	}
}

const bundleScenario = `
name: bundle-fixture
binary: {default: /bin/sh}
args: ["-c", "echo fixture log"]
start: {wait_exit: true}
kill:
  at: delay
  delay: {min_ms: 0, max_ms: 1}
check:
  rules:
    - else: FAIL
`

func TestCLIShrinkBundleValidation(t *testing.T) {
	for _, tc := range []struct {
		name, verdict, events, want string
		tamper                      bool
	}{
		{name: "scenario edited", verdict: "FAIL", tamper: true, want: "scenario.yaml checksum"},
		{name: "passing bundle", verdict: "PASS", want: "is not a failure"},
		{name: "missing events", verdict: "FAIL", want: "nemesis_events.json"},
		{name: "invalid events", verdict: "FAIL", events: "{", want: "unexpected end of JSON"},
		{name: "missing target binary", verdict: "FAIL", events: "[]", want: "no binary"},
		{name: "invalid scenario", verdict: "FAIL", events: "[]", want: "name is required"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			dir := filepath.Join(t.TempDir(), "bundle")
			body := bundleScenario
			if tc.name == "invalid scenario" {
				body = "{}"
			}
			scenario := writeYAML(t, body)
			if err := writeReplayBundle(dir, scenario, "/bin/sh", "bundle-fixture", 4, replayFacts{Verdict: tc.verdict}); err != nil {
				t.Fatal(err)
			}
			if tc.tamper {
				if err := os.WriteFile(filepath.Join(dir, "scenario.yaml"), []byte(body+"\n# edited\n"), 0o600); err != nil {
					t.Fatal(err)
				}
			}
			if tc.events != "" {
				if err := os.WriteFile(filepath.Join(dir, "nemesis_events.json"), []byte(tc.events), 0o600); err != nil {
					t.Fatal(err)
				}
			}
			out := dir + "-shrunk"
			code, stdout, stderr := callCLI(t, "-shrink-bundle", dir, "-target", filepath.Join(dir, "missing"))
			if code != exitSetup || !strings.Contains(stderr, tc.want) {
				t.Fatalf("exit=%d stdout=%q stderr=%q, want setup error containing %q", code, stdout, stderr, tc.want)
			}
			if _, err := os.Stat(out); !errors.Is(err, os.ErrNotExist) {
				t.Fatalf("invalid input produced an output bundle: %v", err)
			}
		})
	}
}

func TestReplayJSONAndNonPartitionBundle(t *testing.T) {
	t.Setenv("TMPDIR", t.TempDir())
	saved := filepath.Join(t.TempDir(), "saved")
	code, stdout, stderr := callCLI(t, "-target-config", "testdata/yaml/steps/target.yaml", "-save-bundle", saved, "-n", "1")
	if code != exitPass {
		t.Fatalf("save exit %d\nstdout:\n%s\nstderr:\n%s", code, stdout, stderr)
	}
	code, stdout, stderr = callCLI(t, "-replay-bundle", saved)
	if code != exitPass || !strings.Contains(stdout, "verdict: PASS") {
		t.Fatalf("replay exit %d\nstdout:\n%s\nstderr:\n%s", code, stdout, stderr)
	}
	code, stdout, stderr = callCLI(t, "-replay-bundle", saved, "-json")
	if code != exitPass {
		t.Fatalf("json replay exit %d\nstdout:\n%s\nstderr:\n%s", code, stdout, stderr)
	}
	if strings.TrimSpace(stdout) == "" || strings.Contains(stdout, "replay:") {
		t.Fatalf("stdout is not strict JSONL:\n%s", stdout)
	}
	sawTrial := false
	for _, line := range strings.Split(strings.TrimSpace(stdout), "\n") {
		var rec map[string]any
		if err := json.Unmarshal([]byte(line), &rec); err != nil {
			t.Fatalf("stdout line is not JSON: %q\n%s", line, stdout)
		}
		if rec["type"] == "trial" {
			sawTrial = true
		}
	}
	if !sawTrial {
		t.Fatalf("stdout missing a trial object:\n%s", stdout)
	}
	if !strings.Contains(stderr, "replay:") || !strings.Contains(stderr, "verdict: PASS") {
		t.Fatalf("stderr missing replay report:\n%s", stderr)
	}
}

func TestZeroTrialsUnmetSometimesExits1(t *testing.T) {
	scenario := writeYAML(t, `
name: zero-trials
binary: {default: /bin/sh}
properties:
  sometimes:
    - name: saw_info
      info_ops_observed: {}
      min_hits: 1
`)
	code, stdout, stderr := callCLI(t, "-target-config", scenario, "-n", "0", "-json")
	if code != exitFail {
		t.Fatalf("exit %d\nstdout:\n%s\nstderr:\n%s", code, stdout, stderr)
	}
	if !strings.Contains(stderr, "UNMET_SOMETIMES saw_info") {
		t.Fatalf("stderr:\n%s", stderr)
	}
	if strings.Contains(stdout, "seed=") || strings.Contains(stderr, "seed=") {
		t.Fatalf("a trial ran\nstdout:\n%s\nstderr:\n%s", stdout, stderr)
	}
	summary := summaryObject(t, stdout)
	props, _ := summary["properties"].([]any)
	if len(props) != 1 {
		t.Fatalf("summary %+v", summary)
	}
	item, _ := props[0].(map[string]any)
	if item["passed"] != false || item["hits"] != float64(0) || item["total_trials"] != float64(0) {
		t.Fatalf("property %+v", item)
	}
}

func TestReplayRejectsEmptyVerdictBeforeStart(t *testing.T) {
	root := t.TempDir()
	marker := filepath.Join(root, "booted")
	scenario := writeYAML(t, fmt.Sprintf(`
name: empty-verdict
binary: {default: /bin/sh}
args: ["-c", "touch %s"]
start: {wait_exit: true}
check:
  rules:
    - else: PASS
`, marker))
	dir := filepath.Join(root, "bundle")
	if err := writeReplayBundle(dir, scenario, "/bin/sh", "empty-verdict", 1, replayFacts{}); err != nil {
		t.Fatal(err)
	}
	code, stdout, stderr := callCLI(t, "-replay-bundle", dir, "-target", "/bin/sh")
	if code != exitSetup || !strings.Contains(stderr, `verdict "" is empty`) {
		t.Fatalf("exit=%d stdout=%q stderr=%q", code, stdout, stderr)
	}
	if _, err := os.Stat(marker); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("node started: %v", err)
	}
	if strings.Contains(stdout, "seed=") || strings.Contains(stderr, "seed=") {
		t.Fatalf("trial ran\nstdout:\n%s\nstderr:\n%s", stdout, stderr)
	}
}

func TestCLISaveExportAndShrinkMinimalFailure(t *testing.T) {
	t.Setenv("TMPDIR", t.TempDir())
	scenario := writeYAML(t, bundleScenario)
	dir := t.TempDir()
	saved, edn := filepath.Join(dir, "saved"), filepath.Join(dir, "history.edn")
	t.Run("save and export", func(t *testing.T) {
		code, stdout, stderr := callCLI(t, "-target-config", scenario, "-kill=false", "-seed=17", "-save-bundle", saved, "-export-edn", edn)
		if code != exitFail || !strings.Contains(stdout, "seed=17 FAIL") {
			t.Fatalf("exit=%d stdout=%q stderr=%q", code, stdout, stderr)
		}
		if got := string(readTestFile(t, edn)); got != "[\n]\n" {
			t.Fatalf("empty history EDN = %q", got)
		}
	})
	if err := writeNemesisEvents(saved, []NemesisEvent{}); err != nil {
		t.Fatal(err)
	}
	t.Run("shrink", func(t *testing.T) {
		code, stdout, stderr := callCLI(t, "-shrink-bundle", saved, "-shrink-attempts=1")
		if code != exitPass || !strings.Contains(stdout, "shrunk 0 faults -> 0 faults in 1 trials") {
			t.Fatalf("exit=%d stdout=%q stderr=%q", code, stdout, stderr)
		}
		got, err := openReplayBundle(saved + "-shrunk")
		if err != nil {
			t.Fatal(err)
		}
		if got.Verdict != "FAIL" || got.Seed != 17 {
			t.Errorf("shrunk bundle has verdict %q, seed %d", got.Verdict, got.Seed)
		}
		if got := string(readTestFile(t, filepath.Join(saved+"-shrunk", "target.log"))); got != "fixture log\n" {
			t.Errorf("shrunk target log = %q", got)
		}
	})
}

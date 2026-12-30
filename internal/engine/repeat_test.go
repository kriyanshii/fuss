package engine

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func TestRepeatRejectsInvalidAndSweep(t *testing.T) {
	scenario := writeYAML(t, bundleScenario)
	for _, tc := range []struct {
		name string
		args []string
	}{
		{name: "zero", args: []string{"-repeat=0", "-replay-bundle", t.TempDir()}},
		{name: "negative", args: []string{"-repeat=-1", "-replay-bundle", t.TempDir()}},
		{name: "sweep", args: []string{"-repeat=3", "-target-config", scenario}},
		{name: "adapter", args: []string{"-repeat=3", "-adapter", "fake"}},
		{name: "regressions", args: []string{"-repeat=3", "-regressions", filepath.Join(t.TempDir(), "missing.yaml")}},
		{name: "version", args: []string{"-version", "-repeat=3", "-json"}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			code, stdout, stderr := callCLI(t, tc.args...)
			if code != exitSetup || stdout != "" || stderr == "" {
				t.Fatalf("exit=%d stdout=%q stderr=%q", code, stdout, stderr)
			}
		})
	}
	code, stdout, stderr := callCLI(t, "-version")
	if code != exitPass || strings.TrimSpace(stdout) == "" || stderr != "" {
		t.Fatalf("standalone -version exit=%d stdout=%q stderr=%q", code, stdout, stderr)
	}
}

func TestReplayRepeatRates(t *testing.T) {
	t.Setenv("TMPDIR", t.TempDir())

	t.Run("three of three", func(t *testing.T) {
		dir := saveRepeatBundle(t, "always-fail", "")
		code, stdout, stderr := callCLI(t, "-replay-bundle", dir, "-repeat=3", "-json")
		if code != exitPass {
			t.Fatalf("exit %d\nstdout:\n%s\nstderr:\n%s", code, stdout, stderr)
		}
		sum := repeatSummary(t, stdout)
		if sum["repro_hits"] != float64(3) || sum["repro_attempts"] != float64(3) || sum["repro_rate"] != "3/3" {
			t.Fatalf("summary %+v", sum)
		}
		if !strings.Contains(stderr, "Reproduced: 3/3 (100%)") {
			t.Fatalf("stderr:\n%s", stderr)
		}
	})

	t.Run("two of three", func(t *testing.T) {
		counter := filepath.Join(t.TempDir(), "n")
		dir := saveRepeatBundle(t, "flaky-2", counter)
		code, stdout, stderr := callCLI(t, "-replay-bundle", dir, "-repeat=3", "-json")
		if code != exitPass {
			t.Fatalf("exit %d\nstdout:\n%s\nstderr:\n%s", code, stdout, stderr)
		}
		sum := repeatSummary(t, stdout)
		if sum["repro_rate"] != "2/3" || sum["repro_hits"] != float64(2) {
			t.Fatalf("summary %+v", sum)
		}
		verdicts, _ := sum["repro_verdicts"].(map[string]any)
		if verdicts["FAIL"] != float64(2) || verdicts["PASS"] != float64(1) {
			t.Fatalf("verdicts %+v", verdicts)
		}
		if !strings.Contains(stderr, "Reproduced: 2/3 (66%)") || !strings.Contains(stderr, "other verdicts: PASS=1") {
			t.Fatalf("stderr:\n%s", stderr)
		}
	})

	t.Run("zero of three", func(t *testing.T) {
		dir := saveRepeatBundle(t, "always-pass", "")
		code, stdout, stderr := callCLI(t, "-replay-bundle", dir, "-repeat=3", "-json")
		if code != exitFail {
			t.Fatalf("exit %d\nstdout:\n%s\nstderr:\n%s", code, stdout, stderr)
		}
		sum := repeatSummary(t, stdout)
		if sum["repro_rate"] != "0/3" {
			t.Fatalf("summary %+v", sum)
		}
	})

	t.Run("inconclusive strict", func(t *testing.T) {
		dir := saveRepeatBundle(t, "always-unavailable", "")
		code, stdout, stderr := callCLI(t, "-replay-bundle", dir, "-repeat=3", "-strict-exit", "-json")
		if code != exitFail {
			t.Fatalf("exit %d\nstdout:\n%s\nstderr:\n%s", code, stdout, stderr)
		}
		if !strings.Contains(stderr, "REPLAY DIVERGED") {
			t.Fatalf("stderr:\n%s", stderr)
		}
		sum := repeatSummary(t, stdout)
		if sum["repro_rate"] != "0/3" {
			t.Fatalf("summary %+v", sum)
		}
		code, _, stderr = callCLI(t, "-replay-bundle", dir, "-repeat=3", "-json")
		if code != exitFail {
			t.Fatalf("without strict exit %d\nstderr:\n%s", code, stderr)
		}
	})

	t.Run("control broken stops", func(t *testing.T) {
		counter := filepath.Join(t.TempDir(), "n")
		dir := saveRepeatBundle(t, "always-fail", counter)
		scenario := filepath.Join(dir, "scenario.yaml")
		body, err := os.ReadFile(scenario)
		if err != nil {
			t.Fatal(err)
		}
		body = append(body, []byte("\ncontrols:\n  planted:\n    expect_verdict: \"LOST WRITE\"\n")...)
		if err := os.WriteFile(scenario, body, 0o644); err != nil {
			t.Fatal(err)
		}
		// scenario.yaml is checksummed. Rebuild the bundle around the edited scenario.
		if err := rewriteBundleScenario(dir, scenario); err != nil {
			t.Fatal(err)
		}
		code, stdout, stderr := callCLI(t, "-replay-bundle", dir, "-repeat=3", "-json")
		if code != exitControlBroken {
			t.Fatalf("exit %d\nstdout:\n%s\nstderr:\n%s", code, stdout, stderr)
		}
		got, err := os.ReadFile(counter)
		if err != nil {
			t.Fatal(err)
		}
		if strings.TrimSpace(string(got)) != "1" {
			t.Fatalf("attempts ran after the broken control: counter %q", got)
		}
	})

	t.Run("input bundle unchanged", func(t *testing.T) {
		dir := saveRepeatBundle(t, "always-fail", "")
		before := dirChecksum(t, dir)
		code, stdout, stderr := callCLI(t, "-replay-bundle", dir, "-repeat=3", "-json")
		if code != exitPass {
			t.Fatalf("exit %d\nstdout:\n%s\nstderr:\n%s", code, stdout, stderr)
		}
		after := dirChecksum(t, dir)
		if before != after {
			t.Fatalf("bundle changed\nbefore %s\nafter %s", before, after)
		}
	})

	t.Run("repeat one omits rate", func(t *testing.T) {
		dir := saveRepeatBundle(t, "always-fail", "")
		code, stdout, stderr := callCLI(t, "-replay-bundle", dir, "-repeat=1", "-json")
		if code != exitPass {
			t.Fatalf("exit %d\nstdout:\n%s\nstderr:\n%s", code, stdout, stderr)
		}
		if strings.Contains(stdout, "repro_rate") || strings.Contains(stderr, "Reproduced:") {
			t.Fatalf("repeat=1 changed output\nstdout:\n%s\nstderr:\n%s", stdout, stderr)
		}
	})

	t.Run("verdict match without replayMatches", func(t *testing.T) {
		dir := saveRepeatBundle(t, "always-fail", "")
		meta, err := loadReplayBundle(dir)
		if err != nil {
			t.Fatal(err)
		}
		meta.CheckReason = "planted-reason"
		body, err := json.MarshalIndent(meta, "", "  ")
		if err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(filepath.Join(dir, "bundle.json"), append(body, '\n'), 0o644); err != nil {
			t.Fatal(err)
		}
		code, stdout, stderr := callCLI(t, "-replay-bundle", dir, "-repeat=1", "-json")
		if code != exitFail {
			t.Fatalf("repeat=1 exit %d\nstdout:\n%s\nstderr:\n%s", code, stdout, stderr)
		}
		code, stdout, stderr = callCLI(t, "-replay-bundle", dir, "-repeat=3", "-json")
		if code != exitFail {
			t.Fatalf("repeat=3 exit %d\nstdout:\n%s\nstderr:\n%s", code, stdout, stderr)
		}
		sum := repeatSummary(t, stdout)
		if sum["repro_hits"] != float64(0) || sum["repro_rate"] != "0/3" {
			t.Fatalf("summary %+v", sum)
		}
		verdicts, _ := sum["repro_verdicts"].(map[string]any)
		if verdicts["FAIL"] != float64(3) {
			t.Fatalf("verdicts %+v", verdicts)
		}
	})
}

func TestShrinkRepeatExplain(t *testing.T) {
	t.Setenv("TMPDIR", t.TempDir())
	dir := filepath.Join(t.TempDir(), "bundle")
	scenario := writeYAML(t, bundleScenario)
	if err := writeReplayBundle(dir, scenario, "/bin/sh", "bundle-fixture", 17, replayFacts{
		Verdict:        "FAIL",
		HasNemesis:     true,
		Nemesis:        []NemesisEvent{},
		FailureSummary: "FAIL\n",
	}); err != nil {
		t.Fatal(err)
	}
	before := dirChecksum(t, dir)
	out := dir + "-shrunk"
	code, stdout, stderr := callCLI(t, "shrink", dir, "-out", out, "-attempts=1", "-repeat=3", "-json")
	if code != exitPass {
		t.Fatalf("exit %d\nstdout:\n%s\nstderr:\n%s", code, stdout, stderr)
	}
	if after := dirChecksum(t, dir); after != before {
		t.Fatalf("shrink mutated the input bundle")
	}
	var triage triageDoc
	if err := json.Unmarshal(readTestFile(t, filepath.Join(out, "triage.json")), &triage); err != nil {
		t.Fatal(err)
	}
	if triage.ReproHits != 3 || triage.ReproAttempts != 3 || triage.ReproRate != "3/3" {
		t.Fatalf("triage %+v", triage)
	}
	var report map[string]any
	if err := json.Unmarshal([]byte(strings.TrimSpace(stdout)), &report); err != nil {
		t.Fatalf("shrink json: %v\n%s", err, stdout)
	}
	if report["repro_rate"] != "3/3" || report["repro_hits"] != float64(3) || report["repro_attempts"] != float64(3) {
		t.Fatalf("shrink json %+v", report)
	}

	exp, err := ExplainBundle(out, ExplainOptions{NoLogs: true})
	if err != nil {
		t.Fatal(err)
	}
	var text strings.Builder
	if err := exp.FormatText(&text); err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(text.String(), "Reproduced: 3/3 (100%)") {
		t.Fatalf("explain:\n%s", text.String())
	}

	legacy, err := ExplainBundle(dir, ExplainOptions{NoLogs: true})
	if err != nil {
		t.Fatal(err)
	}
	text.Reset()
	if err := legacy.FormatText(&text); err != nil {
		t.Fatal(err)
	}
	if strings.Contains(text.String(), "Reproduced:") {
		t.Fatalf("legacy explain showed a rate:\n%s", text.String())
	}

	code, stdout, stderr = callCLI(t, "shrink", dir, "-repeat=0", "-attempts=1")
	if code != exitSetup || stdout != "" || !strings.Contains(stderr, "-repeat must be at least 1") {
		t.Fatalf("repeat 0 exit=%d stdout=%q stderr=%q", code, stdout, stderr)
	}
}

func TestShrinkRepeatZeroVerificationFails(t *testing.T) {
	t.Setenv("TMPDIR", t.TempDir())
	counter := filepath.Join(t.TempDir(), "n")
	script := filepath.Join(t.TempDir(), "check.sh")
	body := "#!/bin/sh\n" +
		"f=" + fmt.Sprintf("%q", counter) + "\n" +
		"n=0\n" +
		"if [ -f \"$f\" ]; then n=$(cat \"$f\"); fi\n" +
		"n=$((n+1))\n" +
		"printf '%s\\n' \"$n\" > \"$f\"\n" +
		"if [ \"$n\" -eq 1 ]; then echo VERDICT_FAIL; else echo VERDICT_PASS; fi\n"
	if err := os.WriteFile(script, []byte(body), 0o755); err != nil {
		t.Fatal(err)
	}
	scenario := writeYAML(t, fmt.Sprintf(`
name: repro-rate
binary: {default: /bin/sh}
args: ["-c", "true"]
start: {wait_exit: true}
kill:
  at: delay
  delay: {min_ms: 0, max_ms: 1}
check:
  command:
    command: ["/bin/sh", %q]
  rules:
    - if: {stdout_contains: "VERDICT_FAIL"}
      verdict: FAIL
    - if: {stdout_contains: "VERDICT_PASS"}
      verdict: PASS
    - else: UNKNOWN
`, script))
	dir := filepath.Join(t.TempDir(), "bundle")
	if err := writeReplayBundle(dir, scenario, "/bin/sh", "repro-rate", 1, replayFacts{
		Verdict:        "FAIL",
		HasNemesis:     true,
		Nemesis:        []NemesisEvent{},
		FailureSummary: "FAIL\n",
	}); err != nil {
		t.Fatal(err)
	}
	out := dir + "-shrunk"
	code, stdout, stderr := callCLI(t, "shrink", dir, "-out", out, "-attempts=1", "-repeat=3", "-json")
	if code != exitFail {
		t.Fatalf("exit %d\nstdout:\n%s\nstderr:\n%s", code, stdout, stderr)
	}
	var triage triageDoc
	if err := json.Unmarshal(readTestFile(t, filepath.Join(out, "triage.json")), &triage); err != nil {
		t.Fatal(err)
	}
	if triage.ReproHits != 0 || triage.ReproAttempts != 3 || triage.ReproRate != "0/3" {
		t.Fatalf("triage %+v", triage)
	}
}

func saveRepeatBundle(t *testing.T, mode, counter string) string {
	t.Helper()
	script := filepath.Join(t.TempDir(), "check.sh")
	body := repeatScript(mode, counter)
	if err := os.WriteFile(script, []byte(body), 0o755); err != nil {
		t.Fatal(err)
	}
	scenario := writeYAML(t, fmt.Sprintf(`
name: repro-rate
binary: {default: /bin/sh}
args: ["-c", "true"]
start: {wait_exit: true}
kill:
  at: delay
  delay: {min_ms: 0, max_ms: 1}
check:
  command:
    command: ["/bin/sh", %q]
  rules:
    - if: {stdout_contains: "VERDICT_FAIL"}
      verdict: FAIL
    - if: {stdout_contains: "VERDICT_UNAVAILABLE"}
      verdict: UNAVAILABLE
    - if: {stdout_contains: "VERDICT_PASS"}
      verdict: PASS
    - else: UNKNOWN
`, script))
	dir := filepath.Join(t.TempDir(), "bundle")
	if err := writeReplayBundle(dir, scenario, "/bin/sh", "repro-rate", 1, replayFacts{Verdict: "FAIL", FailureSummary: "FAIL\n"}); err != nil {
		t.Fatal(err)
	}
	return dir
}

func repeatScript(mode, counter string) string {
	var b strings.Builder
	b.WriteString("#!/bin/sh\n")
	if counter != "" {
		fmt.Fprintf(&b, "f=%q\n", counter)
		b.WriteString("n=0\n")
		b.WriteString("if [ -f \"$f\" ]; then n=$(cat \"$f\"); fi\n")
		b.WriteString("n=$((n+1))\n")
		b.WriteString("printf '%s\\n' \"$n\" > \"$f\"\n")
	}
	switch mode {
	case "always-fail":
		b.WriteString("echo VERDICT_FAIL\n")
	case "always-pass":
		b.WriteString("echo VERDICT_PASS\n")
	case "always-unavailable":
		b.WriteString("echo VERDICT_UNAVAILABLE\n")
	case "flaky-2":
		b.WriteString("if [ \"$n\" -le 2 ]; then echo VERDICT_FAIL; else echo VERDICT_PASS; fi\n")
	case "flaky-diverge":
		b.WriteString("if [ \"$n\" -le 2 ]; then echo VERDICT_FAIL; else echo VERDICT_UNAVAILABLE; fi\n")
	default:
		b.WriteString("echo VERDICT_FAIL\n")
	}
	return b.String()
}

func rewriteBundleScenario(dir, scenario string) error {
	sum, err := fileSHA256(scenario)
	if err != nil {
		return err
	}
	meta, err := loadReplayBundle(dir)
	if err != nil {
		return err
	}
	meta.ScenarioSHA256 = sum
	body, err := json.MarshalIndent(meta, "", "  ")
	if err != nil {
		return err
	}
	return os.WriteFile(filepath.Join(dir, "bundle.json"), append(body, '\n'), 0o644)
}

func repeatSummary(t *testing.T, stdout string) map[string]any {
	t.Helper()
	for _, line := range strings.Split(strings.TrimSpace(stdout), "\n") {
		var rec map[string]any
		if err := json.Unmarshal([]byte(line), &rec); err != nil {
			t.Fatalf("stdout line is not JSON: %q", line)
		}
		if rec["type"] == "summary" {
			return rec
		}
	}
	t.Fatalf("no summary in stdout:\n%s", stdout)
	return nil
}

func dirChecksum(t *testing.T, dir string) string {
	t.Helper()
	h := sha256.New()
	err := filepath.WalkDir(dir, func(path string, d fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		if d.IsDir() {
			return nil
		}
		rel, err := filepath.Rel(dir, path)
		if err != nil {
			return err
		}
		body, err := os.ReadFile(path)
		if err != nil {
			return err
		}
		fmt.Fprintf(h, "%s\n", rel)
		h.Write(body)
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	return hex.EncodeToString(h.Sum(nil))
}

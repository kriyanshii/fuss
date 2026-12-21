package engine

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"testing"
)

func TestCLIRegressionsValidationExit2(t *testing.T) {
	restoreBundleGlobals(t)
	dir := t.TempDir()
	scenario := writeRegressionScenario(t, dir, "pass.yaml", "PASS", false)
	sum := regressionFileSum(t, scenario)

	t.Run("bad version", func(t *testing.T) {
		manifest := writeRegressionFile(t, dir, "bad-version.yaml", `
version: 2
entries:
  - id: a
    scenario: pass.yaml
    seed: 1
    expected_verdict: PASS
    lock_files:
      - path: pass.yaml
        sha256: `+sum+`
`)
		code, stdout, stderr := callCLI(t, "-regressions", manifest, "-json")
		if code != exitSetup || stdout != "" || !strings.Contains(stderr, "unsupported version") {
			t.Fatalf("exit=%d stdout=%q stderr=%q", code, stdout, stderr)
		}
	})

	t.Run("scenario missing from lock_files", func(t *testing.T) {
		checker := writeRegressionFile(t, dir, "checker.sh", "#!/bin/sh\n")
		manifest := writeRegressionFile(t, dir, "unlocked.yaml", `
version: 1
entries:
  - id: a
    scenario: pass.yaml
    seed: 1
    expected_verdict: PASS
    lock_files:
      - path: checker.sh
        sha256: `+regressionFileSum(t, checker)+`
`)
		code, stdout, stderr := callCLI(t, "-regressions", manifest, "-json")
		if code != exitSetup || stdout != "" || !strings.Contains(stderr, "lock_files must include scenario") {
			t.Fatalf("exit=%d stdout=%q stderr=%q", code, stdout, stderr)
		}
	})

	t.Run("malformed sha256", func(t *testing.T) {
		manifest := writeRegressionFile(t, dir, "bad-hash.yaml", `
version: 1
entries:
  - id: a
    scenario: pass.yaml
    seed: 1
    expected_verdict: PASS
    lock_files:
      - path: pass.yaml
        sha256: deadbeef
`)
		code, stdout, stderr := callCLI(t, "-regressions", manifest, "-json")
		if code != exitSetup || stdout != "" || !strings.Contains(stderr, "sha256") {
			t.Fatalf("exit=%d stdout=%q stderr=%q", code, stdout, stderr)
		}
	})

	t.Run("duplicate ids", func(t *testing.T) {
		manifest := writeRegressionFile(t, dir, "dup.yaml", `
version: 1
entries:
  - id: a
    scenario: pass.yaml
    seed: 1
    expected_verdict: PASS
    lock_files:
      - path: pass.yaml
        sha256: `+sum+`
  - id: a
    scenario: pass.yaml
    seed: 2
    expected_verdict: PASS
    lock_files:
      - path: pass.yaml
        sha256: `+sum+`
`)
		code, stdout, stderr := callCLI(t, "-regressions", manifest, "-json")
		if code != exitSetup || stdout != "" || !strings.Contains(stderr, "duplicate id") {
			t.Fatalf("exit=%d stdout=%q stderr=%q", code, stdout, stderr)
		}
	})

	t.Run("conflicting target-config", func(t *testing.T) {
		manifest := writeRegressionFile(t, dir, "ok.yaml", regressionManifest("pass-1", "pass.yaml", 1, "PASS", "", "pass.yaml", sum))
		code, stdout, stderr := callCLI(t, "-regressions", manifest, "-target-config", scenario, "-json")
		if code != exitSetup || stdout != "" || !strings.Contains(stderr, "-target-config") {
			t.Fatalf("exit=%d stdout=%q stderr=%q", code, stdout, stderr)
		}
	})

	t.Run("explicit seed refused", func(t *testing.T) {
		manifest := writeRegressionFile(t, dir, "seed.yaml", regressionManifest("pass-1", "pass.yaml", 1, "PASS", "", "pass.yaml", sum))
		code, stdout, stderr := callCLI(t, "-regressions", manifest, "-seed", "1")
		if code != exitSetup || stdout != "" || !strings.Contains(stderr, "-seed") {
			t.Fatalf("exit=%d stdout=%q stderr=%q", code, stdout, stderr)
		}
	})

	t.Run("version refused", func(t *testing.T) {
		manifest := writeRegressionFile(t, dir, "version.yaml", regressionManifest("pass-1", "pass.yaml", 1, "PASS", "", "pass.yaml", sum))
		code, stdout, stderr := callCLI(t, "-regressions", manifest, "-version", "-json")
		if code != exitSetup || stdout != "" || !strings.Contains(stderr, "-version") {
			t.Fatalf("exit=%d stdout=%q stderr=%q", code, stdout, stderr)
		}
	})
}

func TestCLIRegressionsTamperExit3(t *testing.T) {
	restoreBundleGlobals(t)
	t.Setenv("TMPDIR", t.TempDir())

	t.Run("tampered scenario", func(t *testing.T) {
		dir := t.TempDir()
		scenario := writeRegressionScenario(t, dir, "pass.yaml", "PASS", false)
		sum := regressionFileSum(t, scenario)
		manifest := writeRegressionFile(t, dir, "regressions.yaml", regressionManifest("pass-1", "pass.yaml", 1, "PASS", "", "pass.yaml", sum))
		if err := os.WriteFile(scenario, []byte(junitScenario("tampered", "PASS", false)), 0o644); err != nil {
			t.Fatal(err)
		}
		assertTamperExit3(t, manifest, scenario)
	})

	t.Run("tampered secondary checker", func(t *testing.T) {
		dir := t.TempDir()
		scenario := writeRegressionScenario(t, dir, "pass.yaml", "PASS", false)
		checker := writeRegressionFile(t, dir, "checker.sh", "#!/bin/sh\necho ok\n")
		manifest := writeRegressionFile(t, dir, "regressions.yaml", `
version: 1
entries:
  - id: pass-1
    scenario: pass.yaml
    seed: 1
    expected_verdict: PASS
    lock_files:
      - path: pass.yaml
        sha256: `+regressionFileSum(t, scenario)+`
      - path: checker.sh
        sha256: `+regressionFileSum(t, checker)+`
`)
		if err := os.WriteFile(checker, []byte("#!/bin/sh\necho tampered\n"), 0o644); err != nil {
			t.Fatal(err)
		}
		assertTamperExit3(t, manifest, checker)
	})
}

func TestCLIRegressionsMatchAndMismatch(t *testing.T) {
	restoreBundleGlobals(t)
	t.Setenv("TMPDIR", t.TempDir())
	dir := t.TempDir()

	pass := writeRegressionScenario(t, dir, "pass.yaml", "PASS", false)
	lost := writeRegressionScenario(t, dir, "lost.yaml", "LOST WRITE", false)
	unmet := writeRegressionScenario(t, dir, "unmet.yaml", "PASS", true)
	incon := writeRegressionScenario(t, dir, "incon.yaml", "UNAVAILABLE", false)

	t.Run("pass and lost write match", func(t *testing.T) {
		manifest := writeRegressionFile(t, dir, "match.yaml", `
version: 1
entries:
  - id: pass-1
    scenario: pass.yaml
    seed: 1
    expected_verdict: PASS
    lock_files:
      - path: pass.yaml
        sha256: `+regressionFileSum(t, pass)+`
  - id: lost-1
    scenario: lost.yaml
    seed: 1
    expected_verdict: LOST WRITE
    lock_files:
      - path: lost.yaml
        sha256: `+regressionFileSum(t, lost)+`
`)
		sumPath := filepath.Join(t.TempDir(), "summary.md")
		code, stdout, stderr := callCLI(t, "-regressions", manifest, "-json", "-step-summary", sumPath)
		if code != exitPass {
			t.Fatalf("exit=%d stderr=%s stdout=%s", code, stderr, stdout)
		}
		report := parseRegressionsJSON(t, stdout)
		if report.Mode != "regressions" || report.ExitCode != 0 || !report.LocksVerified || len(report.Entries) != 2 {
			t.Fatalf("report = %+v", report)
		}
		if report.Entries[0].ActualVerdict != "PASS" || report.Entries[1].ActualVerdict != "LOST WRITE" {
			t.Fatalf("verdicts = %+v", report.Entries)
		}
		if !report.Entries[0].Matched || !report.Entries[1].Matched {
			t.Fatalf("unmatched entries: %+v", report.Entries)
		}
		body := string(readTestFile(t, sumPath))
		if !strings.Contains(body, "PASS") || !strings.Contains(body, "LOST WRITE") {
			t.Fatalf("summary=%s", body)
		}
	})

	t.Run("verdict mismatch", func(t *testing.T) {
		manifest := writeRegressionFile(t, dir, "mismatch.yaml", regressionManifest("lost-as-pass", "lost.yaml", 1, "PASS", "", "lost.yaml", regressionFileSum(t, lost)))
		sumPath := filepath.Join(t.TempDir(), "summary.md")
		code, stdout, stderr := callCLI(t, "-regressions", manifest, "-json", "-step-summary", sumPath)
		if code != exitFail {
			t.Fatalf("exit=%d stderr=%s stdout=%s", code, stderr, stdout)
		}
		report := parseRegressionsJSON(t, stdout)
		if report.ExitCode != 1 || len(report.Entries) != 1 || report.Entries[0].Matched {
			t.Fatalf("report = %+v", report)
		}
		if report.Entries[0].ActualVerdict != "LOST WRITE" {
			t.Fatalf("actual = %s", report.Entries[0].ActualVerdict)
		}
		body := string(readTestFile(t, sumPath))
		if !strings.Contains(body, "FAIL") || !strings.Contains(body, "./fuss -target-config=") || !strings.Contains(body, "-seed=1 -n=1 -json") {
			t.Fatalf("summary=%s", body)
		}
	})

	t.Run("label mismatch", func(t *testing.T) {
		manifest := writeRegressionFile(t, dir, "label.yaml", regressionManifest("pass-label", "pass.yaml", 1, "PASS", "not-the-label", "pass.yaml", regressionFileSum(t, pass)))
		code, stdout, stderr := callCLI(t, "-regressions", manifest, "-json")
		if code != exitFail {
			t.Fatalf("exit=%d stderr=%s stdout=%s", code, stderr, stdout)
		}
		report := parseRegressionsJSON(t, stdout)
		if report.Entries[0].Matched || report.Entries[0].ExpectedLabel != "not-the-label" {
			t.Fatalf("report = %+v", report)
		}
	})

	t.Run("unmet sometimes on pass", func(t *testing.T) {
		manifest := writeRegressionFile(t, dir, "unmet.yaml.manifest", regressionManifest("unmet-1", "unmet.yaml", 1, "PASS", "", "unmet.yaml", regressionFileSum(t, unmet)))
		sumPath := filepath.Join(t.TempDir(), "summary.md")
		code, stdout, stderr := callCLI(t, "-regressions", manifest, "-json", "-step-summary", sumPath)
		if code != exitFail {
			t.Fatalf("exit=%d stderr=%s stdout=%s", code, stderr, stdout)
		}
		report := parseRegressionsJSON(t, stdout)
		if report.Entries[0].Matched || !report.Entries[0].UnmetSometimes || report.Entries[0].ActualVerdict != "PASS" {
			t.Fatalf("report = %+v", report)
		}
		body := string(readTestFile(t, sumPath))
		if !strings.Contains(body, "UNMET_SOMETIMES") {
			t.Fatalf("summary=%s", body)
		}
	})

	t.Run("strict exit inconclusive", func(t *testing.T) {
		manifest := writeRegressionFile(t, dir, "incon.yaml.manifest", regressionManifest("incon-1", "incon.yaml", 1, "PASS", "", "incon.yaml", regressionFileSum(t, incon)))
		sumPath := filepath.Join(t.TempDir(), "summary.md")
		code, stdout, stderr := callCLI(t, "-regressions", manifest, "-json", "-strict-exit", "-step-summary", sumPath)
		if code != exitInconclusive {
			t.Fatalf("exit=%d stderr=%s stdout=%s", code, stderr, stdout)
		}
		report := parseRegressionsJSON(t, stdout)
		if report.ExitCode != 4 || report.Entries[0].ActualVerdict != "UNAVAILABLE" {
			t.Fatalf("report = %+v", report)
		}
		body := string(readTestFile(t, sumPath))
		if !strings.Contains(body, "INCONCLUSIVE (strict-exit)") {
			t.Fatalf("summary=%s", body)
		}
	})
}

func TestCLIRegressionsBrokenControlExit3(t *testing.T) {
	restoreBundleGlobals(t)
	t.Setenv("TMPDIR", t.TempDir())
	dir := t.TempDir()
	exe := invariantsHelperCmd(t)
	scenario := writeRegressionFile(t, dir, "broken.yaml", invariantsScenarioYAML(exe, "control_check", "", `
controls:
  planted:
    expect_verdict: "LOST WRITE"
`))
	sum := regressionFileSum(t, scenario)
	manifest := writeRegressionFile(t, dir, "regressions.yaml", `
version: 1
entries:
  - id: broken-1
    scenario: broken.yaml
    seed: 1
    expected_verdict: PASS
    lock_files:
      - path: broken.yaml
        sha256: `+sum+`
  - id: broken-2
    scenario: broken.yaml
    seed: 2
    expected_verdict: PASS
    lock_files:
      - path: broken.yaml
        sha256: `+sum+`
`)
	sumPath := filepath.Join(t.TempDir(), "summary.md")
	code, stdout, stderr := callCLI(t, "-regressions", manifest, "-json", "-step-summary", sumPath)
	if code != exitControlBroken {
		t.Fatalf("exit=%d stderr=%s stdout=%s", code, stderr, stdout)
	}
	if !strings.Contains(stderr, controlBrokenNoSeeds) {
		t.Fatalf("stderr=%s", stderr)
	}
	report := parseRegressionsJSON(t, stdout)
	if report.ExitCode != 3 || !report.LocksVerified || report.ControlError == "" || len(report.Entries) != 0 {
		t.Fatalf("report = %+v", report)
	}
	body := string(readTestFile(t, sumPath))
	if !strings.Contains(body, "CONTROL BROKEN") {
		t.Fatalf("summary=%s", body)
	}
}

func assertTamperExit3(t *testing.T, manifest, tampered string) {
	t.Helper()
	sumPath := filepath.Join(t.TempDir(), "summary.md")
	code, stdout, stderr := callCLI(t, "-regressions", manifest, "-json", "-step-summary", sumPath)
	if code != exitControlBroken {
		t.Fatalf("exit=%d stderr=%s stdout=%s", code, stderr, stdout)
	}
	if !strings.Contains(stderr, controlBrokenNoSeeds) || !strings.Contains(stderr, tampered) {
		t.Fatalf("stderr=%s", stderr)
	}
	if strings.Contains(stderr, "seed=") || strings.Contains(stdout, `"type":"trial"`) {
		t.Fatalf("a trial ran\nstdout=%s\nstderr=%s", stdout, stderr)
	}
	report := parseRegressionsJSON(t, stdout)
	if report.ExitCode != 3 || report.LocksVerified || len(report.Entries) != 0 {
		t.Fatalf("report = %+v", report)
	}
	body := string(readTestFile(t, sumPath))
	if !strings.Contains(body, "> [!CAUTION]") || !strings.Contains(body, tampered) {
		t.Fatalf("summary=%s", body)
	}
}

type regressionsJSONReport struct {
	Mode          string `json:"mode"`
	Manifest      string `json:"manifest"`
	ExitCode      int    `json:"exit_code"`
	LocksVerified bool   `json:"locks_verified"`
	ControlError  string `json:"control_error"`
	Entries       []struct {
		ID             string `json:"id"`
		ActualVerdict  string `json:"actual_verdict"`
		ExpectedLabel  string `json:"expected_label"`
		Matched        bool   `json:"matched"`
		UnmetSometimes bool   `json:"unmet_sometimes"`
	} `json:"entries"`
}

func parseRegressionsJSON(t *testing.T, stdout string) regressionsJSONReport {
	t.Helper()
	lines := strings.Split(strings.TrimSpace(stdout), "\n")
	if len(lines) != 1 {
		t.Fatalf("stdout is not one JSON object:\n%s", stdout)
	}
	var report regressionsJSONReport
	if err := json.Unmarshal([]byte(lines[0]), &report); err != nil {
		t.Fatalf("json: %v\n%s", err, stdout)
	}
	return report
}

func writeRegressionScenario(t *testing.T, dir, name, verdict string, sometimes bool) string {
	t.Helper()
	return writeRegressionFile(t, dir, name, junitScenario(name, verdict, sometimes))
}

func writeRegressionFile(t *testing.T, dir, name, body string) string {
	t.Helper()
	path := filepath.Join(dir, name)
	if err := os.WriteFile(path, []byte(body), 0o644); err != nil {
		t.Fatal(err)
	}
	return path
}

func regressionManifest(id, scenario string, seed int, verdict, label, lockPath, sum string) string {
	labelLine := ""
	if label != "" {
		labelLine = "    expected_label: " + label + "\n"
	}
	return `
version: 1
entries:
  - id: ` + id + `
    scenario: ` + scenario + `
    seed: ` + strconv.Itoa(seed) + `
    expected_verdict: ` + verdict + `
` + labelLine + `    lock_files:
      - path: ` + lockPath + `
        sha256: ` + sum + `
`
}

func regressionFileSum(t *testing.T, path string) string {
	t.Helper()
	body, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	sum := sha256.Sum256(body)
	return hex.EncodeToString(sum[:])
}

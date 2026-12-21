package engine

import (
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func TestStepSummaryLeavesJSONAndExitUnchanged(t *testing.T) {
	restoreBundleGlobals(t)
	scenario := writeYAML(t, bundleScenario)

	baseCode, baseOut, _ := callCLI(t, "-target-config", scenario, "-seed", "1", "-n", "1", "-json")
	sumPath := filepath.Join(t.TempDir(), "summary.md")
	code, stdout, stderr := callCLI(t, "-target-config", scenario, "-seed", "1", "-n", "1", "-json", "-step-summary", sumPath)
	if code != baseCode {
		t.Fatalf("exit=%d want %d\nstderr:\n%s", code, baseCode, stderr)
	}
	if strings.Contains(stdout, "### Fuss:") || strings.Contains(stdout, "<details>") {
		t.Fatalf("stdout leaked markdown:\n%s", stdout)
	}
	if jsonLineCount(stdout) != jsonLineCount(baseOut) {
		t.Fatalf("json line count changed\nGOT:\n%s\nWANT:\n%s", stdout, baseOut)
	}
	body, err := os.ReadFile(sumPath)
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(string(body), "### Fuss:") || !strings.Contains(string(body), "FAIL") {
		t.Fatalf("summary =\n%s", body)
	}
}

func jsonLineCount(stdout string) int {
	n := 0
	for _, line := range strings.Split(strings.TrimSpace(stdout), "\n") {
		if strings.HasPrefix(line, "{") {
			n++
		}
	}
	return n
}

func TestStepSummaryEmptyPathIsNoop(t *testing.T) {
	restoreBundleGlobals(t)
	code, stdout, stderr := callCLI(t, "-self-check", "-json", "-step-summary", "")
	if code != exitPass {
		t.Fatalf("exit=%d stderr=%s", code, stderr)
	}
	if !strings.Contains(stdout, `"type":"control"`) {
		t.Fatalf("stdout=%s", stdout)
	}
}

func TestStepSummaryWriteFailureKeepsExitCode(t *testing.T) {
	restoreBundleGlobals(t)
	dir := t.TempDir()
	code, _, stderr := callCLI(t, "-self-check", "-json", "-step-summary", dir)
	if code != exitPass {
		t.Fatalf("exit=%d want 0 after summary I/O failure\nstderr:\n%s", code, stderr)
	}
	if !strings.Contains(stderr, "-step-summary:") {
		t.Fatalf("missing summary warning:\n%s", stderr)
	}
}

func TestStepSummaryExitCodes(t *testing.T) {
	restoreBundleGlobals(t)
	t.Setenv("TMPDIR", t.TempDir())

	t.Run("exit0", func(t *testing.T) {
		path := filepath.Join(t.TempDir(), "s.md")
		code, stdout, stderr := callCLI(t, "-self-check", "-json", "-step-summary", path)
		if code != exitPass {
			t.Fatalf("exit=%d stderr=%s stdout=%s", code, stderr, stdout)
		}
		body := string(readTestFile(t, path))
		if !strings.Contains(body, "PASS") {
			t.Fatalf("summary=%s", body)
		}
	})

	t.Run("exit3", func(t *testing.T) {
		exe := invariantsHelperCmd(t)
		broken := writeYAML(t, invariantsScenarioYAML(exe, "control_check", "", `
controls:
  planted:
    expect_verdict: "LOST WRITE"
`))
		path := filepath.Join(t.TempDir(), "s.md")
		code, _, stderr := callCLI(t, "-target-config", broken, "-n", "1", "-seed", "1", "-json", "-step-summary", path)
		if code != exitControlBroken {
			t.Fatalf("exit=%d want 3\nstderr:\n%s", code, stderr)
		}
		body := string(readTestFile(t, path))
		if !strings.Contains(body, "CONTROL BROKEN") {
			t.Fatalf("summary=%s", body)
		}
	})

	t.Run("exit4", func(t *testing.T) {
		exe := invariantsHelperCmd(t)
		scenario := writeYAML(t, invariantsScenarioYAML(exe, "malformed_json", "", ""))
		path := filepath.Join(t.TempDir(), "s.md")
		code, _, stderr := callCLI(t, "-target-config", scenario, "-n", "1", "-seed", "1", "-strict-exit", "-json", "-step-summary", path)
		if code != exitInconclusive {
			t.Fatalf("exit=%d want 4\nstderr:\n%s", code, stderr)
		}
		body := string(readTestFile(t, path))
		if !strings.Contains(body, "INCONCLUSIVE") || !strings.Contains(body, "UNKNOWN") {
			t.Fatalf("summary=%s", body)
		}
	})
}

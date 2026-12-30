package engine

import (
	"os"
	"path/filepath"
	"regexp"
	"strings"
	"testing"
)

var ansiEscapeRE = regexp.MustCompile(`\x1b\[[0-9;]*m`)

func TestColorDisabledNonTTY(t *testing.T) {
	path := filepath.Join(t.TempDir(), "not-a-tty")
	f, err := os.Create(path)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = f.Close() })
	if fileIsTTY(f) {
		t.Fatal("regular file should not be a TTY")
	}
	if colorEnabledFor(f, false) {
		t.Fatal("color should be disabled when stdout is not a TTY")
	}
	if colorAllowed(false, false, "xterm", false) {
		t.Fatal("non-TTY should disable color")
	}
}

func TestColorDisabledNoColor(t *testing.T) {
	t.Setenv("NO_COLOR", "1")
	t.Setenv("TERM", "xterm")
	if colorEnabledFor(os.Stdout, false) {
		t.Fatal("NO_COLOR should disable color")
	}
	if colorAllowed(false, true, "xterm", true) {
		t.Fatal("NO_COLOR should disable color even on a TTY")
	}
	if colorAllowed(true, false, "xterm", true) {
		t.Fatal("--no-color should disable color even on a TTY")
	}
	if colorAllowed(false, false, "dumb", true) {
		t.Fatal("TERM=dumb should disable color even on a TTY")
	}
	if !colorAllowed(false, false, "xterm", true) {
		t.Fatal("TTY without disable flags should allow color")
	}
}

func TestANSITableAlignmentAfterStrip(t *testing.T) {
	report := loadFaultFixture(t, `
name: ansi-fixture
topology:
  nodes: 3
  peers:
    via_proxy: true
nemesis:
  duration: 1s
  interval: 1s
  actions:
    - type: kill_node
      target: random
`)
	plainReport := formatFaultReportText(report, false)
	coloredReport := formatFaultReportText(report, true)
	if !strings.Contains(coloredReport, "\033[") {
		t.Fatal("colored faults table missing ANSI codes")
	}
	if strings.Contains(plainReport, "\033[") {
		t.Fatal("plain faults table should not contain ANSI codes")
	}
	if got := stripANSI(coloredReport); got != plainReport {
		t.Fatalf("faults table alignment drifted after stripping ANSI\nplain:\n%s\nstripped:\n%s", plainReport, got)
	}
	if !strings.Contains(plainReport, "yes") || !strings.Contains(plainReport, "no") {
		t.Fatalf("faults table should render Covered as yes/no:\n%s", plainReport)
	}

	root := t.TempDir()
	writeRepoScenario(t, root, "alpha", "scenario_alpha.yaml", `
name: alpha
topology:
  nodes: 3
  peers:
    via_proxy: true
`)
	matrix, err := BuildFaultMatrix(root)
	if err != nil {
		t.Fatal(err)
	}
	plainMatrix := formatFaultMatrixText(matrix, false)
	coloredMatrix := formatFaultMatrixText(matrix, true)
	if !strings.Contains(coloredMatrix, "\033[") {
		t.Fatal("colored matrix table missing ANSI codes")
	}
	if strings.Contains(plainMatrix, "\033[") {
		t.Fatal("plain matrix table should not contain ANSI codes")
	}
	if got := stripANSI(coloredMatrix); got != plainMatrix {
		t.Fatalf("matrix table alignment drifted after stripping ANSI\nplain:\n%s\nstripped:\n%s", plainMatrix, got)
	}
	if !strings.Contains(plainMatrix, "missing") {
		t.Fatalf("matrix table should render uncovered applicable cells as missing:\n%s", plainMatrix)
	}
	if strings.Contains(plainMatrix, "ready") {
		t.Fatalf("matrix table should not print ready for uncovered applicable cells:\n%s", plainMatrix)
	}

	md, err := FormatFaultMatrix(matrix, "md")
	if err != nil {
		t.Fatal(err)
	}
	if strings.Contains(md, "missing") || strings.Contains(md, "\033[") {
		t.Fatalf("markdown matrix should stay plain and keep ready:\n%s", md)
	}
	jsonText, err := FormatFaultMatrix(matrix, "json")
	if err != nil {
		t.Fatal(err)
	}
	if strings.Contains(jsonText, "missing") || strings.Contains(jsonText, "\033[") {
		t.Fatalf("json matrix should stay plain and keep ready:\n%s", jsonText)
	}
	if !strings.Contains(jsonText, `"ready"`) {
		t.Fatalf("json matrix should keep ready cells:\n%s", jsonText)
	}
}

func stripANSI(s string) string {
	return ansiEscapeRE.ReplaceAllString(s, "")
}

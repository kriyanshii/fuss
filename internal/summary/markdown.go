// Package summary renders a GitHub-flavored Markdown run summary from a
// normalized Fuss report. It does not import engine internals.
package summary

import (
	"fmt"
	"os"
	"sort"
	"strings"
	"unicode/utf8"
)

const (
	maxMarkdownBytes = 64 * 1024
	maxFailingRows   = 10
)

// Report is the renderer input. Trial verdicts stay the raw -json strings.
type Report struct {
	Scenario      string
	Mode          string // "sweep" or "replay"
	ExitCode      int
	StrictExit    bool
	ControlError  string
	DurationMs    int64
	BundleDir     string
	ReplayBundle  string
	SavedVerdict  string
	ReplayVerdict string
	ReplayMatch   bool
	PassCount     int
	FailCount     int
	IncCount      int
	Trials        []TrialSummary
	Sometimes     []SometimesStat
}

// TrialSummary is one seed. Verdict is the verbatim -json verdict.
type TrialSummary struct {
	Seed             int64
	Verdict          string
	Label            string
	Detail           string
	Class            string // "pass", "fail", "inconclusive", or "known"
	FaultActionFired int
	DroppedDirOps    *int
	BundlePath       string
}

// SometimesStat is one run-level sometimes check.
type SometimesStat struct {
	Name        string
	Hits        int
	TotalTrials int
	MinRequired int
	Met         bool
}

// RenderMarkdown returns the step summary for r, capped at 64 KiB.
func RenderMarkdown(r Report) string {
	var b strings.Builder
	status := statusBadge(r)
	scenario := r.Scenario
	if scenario == "" {
		scenario = "fuss"
	}
	fmt.Fprintf(&b, "### Fuss: %s — `%s`\n\n", status, escapeCell(scenario))

	if r.ExitCode == 3 {
		b.WriteString("> [!CAUTION]\n")
		b.WriteString("> **Exit `3` — `CONTROL BROKEN: Fuss cannot be trusted; no seeds run`.**\n")
		b.WriteString("> Zero trials were executed. Fix the failing control check before trusting any results from this scenario.\n\n")
		if r.ControlError != "" {
			fmt.Fprintf(&b, "- **Control detail:** `%s`\n", escapeCell(r.ControlError))
		}
		return capMarkdown(b.String())
	}

	if r.Mode == "replay" {
		writeReplayTable(&b, r)
		writeZeroFaultWarning(&b, r)
		return capMarkdown(b.String())
	}

	faults, faultTrials := faultTotals(r.Trials)
	drops, dropTrials, crashfs := dropTotals(r.Trials)
	fmt.Fprintf(&b, "| Verdict | Exit | Trials (`PASS / FAIL / INC`) | Failing verdicts | `fault_action_fired` | `dropped_dir_ops` | Duration |\n")
	fmt.Fprintf(&b, "|---|---:|---|---|---:|---:|---:|\n")
	fmt.Fprintf(&b, "| **%s** | `%d` | `%d / %d / %d` | %s | `%d` (`%d/%d` trials) | %s | `%s` |\n\n",
		status, r.ExitCode, r.PassCount, r.FailCount, r.IncCount,
		verdictBreakdown(r.Trials), faults, faultTrials, len(r.Trials),
		formatDrops(drops, dropTrials, len(r.Trials), crashfs), formatDuration(r.DurationMs))

	writeZeroFaultWarning(&b, r)
	writeSometimes(&b, r.Sometimes)
	writeFailingSeeds(&b, r)
	return capMarkdown(b.String())
}

// WriteMarkdown appends markdown to path. Empty path is a no-op. "-" writes
// to stderr. File writes use append-only create with mode 0644.
func WriteMarkdown(path, markdown string) error {
	if path == "" {
		return nil
	}
	payload := "\n" + strings.TrimRight(markdown, "\n") + "\n\n"
	if path == "-" {
		_, err := os.Stderr.WriteString(payload)
		return err
	}
	f, err := os.OpenFile(path, os.O_CREATE|os.O_APPEND|os.O_WRONLY, 0o644)
	if err != nil {
		return err
	}
	defer f.Close()
	_, err = f.WriteString(payload)
	return err
}

func statusBadge(r Report) string {
	switch r.ExitCode {
	case 3:
		return "CONTROL BROKEN"
	case 4:
		return "INCONCLUSIVE"
	case 0:
		if r.Mode == "replay" {
			return "REPLAY MATCHED"
		}
		return "PASS"
	case 1:
		if r.Mode == "replay" {
			return "REPLAY MISMATCH"
		}
		if r.FailCount == 0 && r.IncCount == 0 && unmetSometimes(r.Sometimes) {
			return "UNMET_SOMETIMES"
		}
		return "FAIL"
	default:
		return fmt.Sprintf("EXIT %d", r.ExitCode)
	}
}

func unmetSometimes(stats []SometimesStat) bool {
	for _, s := range stats {
		if !s.Met {
			return true
		}
	}
	return false
}

func writeReplayTable(b *strings.Builder, r Report) {
	match := "mismatch"
	if r.ReplayMatch && r.ExitCode == 0 {
		match = "match"
	}
	fmt.Fprintf(b, "| Saved verdict | Replayed verdict | Match | Exit | Command |\n")
	fmt.Fprintf(b, "|---|---|---|---:|---|\n")
	fmt.Fprintf(b, "| `%s` | `%s` | `%s` | `%d` | `fuss -replay-bundle %s -json` |\n",
		escapeCell(r.SavedVerdict), escapeCell(r.ReplayVerdict), match, r.ExitCode, shellQuote(r.ReplayBundle))
}

func writeSometimes(b *strings.Builder, stats []SometimesStat) {
	if len(stats) == 0 {
		return
	}
	b.WriteString("#### `sometimes` Coverage\n\n")
	b.WriteString("| Check | Hits | Required | Status |\n")
	b.WriteString("|---|---:|---:|---|\n")
	for _, s := range stats {
		pct := 0
		if s.TotalTrials > 0 {
			pct = s.Hits * 100 / s.TotalTrials
		}
		state := "MET"
		if !s.Met {
			state = "UNMET_SOMETIMES"
		}
		fmt.Fprintf(b, "| `%s` | `%d / %d` (`%d%%`) | `>= %d` | `%s` |\n",
			escapeCell(s.Name), s.Hits, s.TotalTrials, pct, s.MinRequired, state)
	}
	b.WriteByte('\n')
}

func writeFailingSeeds(b *strings.Builder, r Report) {
	var failing []TrialSummary
	for _, tr := range r.Trials {
		if tr.Class != "pass" {
			failing = append(failing, tr)
		}
	}
	if len(failing) == 0 {
		return
	}
	showLabel := false
	for _, tr := range failing {
		if tr.Label != "" && tr.Label != tr.Verdict {
			showLabel = true
			break
		}
	}
	fmt.Fprintf(b, "#### Non-PASS seeds (%d)\n\n", len(failing))
	if showLabel {
		b.WriteString("| Seed | Verdict | Label | Faults Fired | Dropped Dir Ops | Detail |\n")
		b.WriteString("|---:|---|---|---:|---:|---|\n")
	} else {
		b.WriteString("| Seed | Verdict | Faults Fired | Dropped Dir Ops | Detail |\n")
		b.WriteString("|---:|---|---:|---:|---|\n")
	}
	limit := len(failing)
	if limit > maxFailingRows {
		limit = maxFailingRows
	}
	for _, tr := range failing[:limit] {
		drops := "n/a"
		if tr.DroppedDirOps != nil {
			drops = fmt.Sprintf("%d", *tr.DroppedDirOps)
		}
		if showLabel {
			fmt.Fprintf(b, "| `%d` | `%s` | `%s` | `%d` | `%s` | `%s` |\n",
				tr.Seed, escapeCell(tr.Verdict), escapeCell(tr.Label), tr.FaultActionFired, drops, escapeCell(tr.Detail))
		} else {
			fmt.Fprintf(b, "| `%d` | `%s` | `%d` | `%s` | `%s` |\n",
				tr.Seed, escapeCell(tr.Verdict), tr.FaultActionFired, drops, escapeCell(tr.Detail))
		}
	}
	if len(failing) > maxFailingRows {
		fmt.Fprintf(b, "\n… and %d more; inspect -json report\n", len(failing)-maxFailingRows)
	}
	b.WriteByte('\n')
	fmt.Fprintf(b, "<details>\n<summary>Copy-paste replay commands (%d non-PASS seeds)</summary>\n\n", len(failing))
	b.WriteString("```bash\n")
	for _, tr := range failing[:limit] {
		if tr.BundlePath != "" {
			fmt.Fprintf(b, "# Deterministic bundle replay (exit 0 confirms saved failure verdict)\n")
			fmt.Fprintf(b, "./fuss -replay-bundle %s -json\n\n", shellQuote(tr.BundlePath))
		}
		if r.Scenario != "" {
			fmt.Fprintf(b, "# Single-seed rerun (10/10 reproducibility check)\n")
			fmt.Fprintf(b, "./fuss -target-config=%s -seed=%d -n=1 -json\n\n", shellQuote(r.Scenario), tr.Seed)
		}
	}
	b.WriteString("```\n</details>\n")
}

func writeZeroFaultWarning(b *strings.Builder, r Report) {
	if r.ExitCode != 0 || len(r.Trials) == 0 {
		return
	}
	faults, _ := faultTotals(r.Trials)
	drops, _, crashfs := dropTotals(r.Trials)
	if faults == 0 {
		b.WriteString("> [!WARNING]\n")
		b.WriteString("> Zero faults landed (`fault_action_fired=0`). A PASS with no fault intersecting live work does not show that the scenario explored a failure.\n\n")
	}
	if crashfs && drops == 0 {
		b.WriteString("> [!WARNING]\n")
		b.WriteString("> crashfs was active and `dropped_dir_ops=0`. The power-cut path did not drop directory operations.\n\n")
	}
}

func faultTotals(trials []TrialSummary) (total, withFaults int) {
	for _, tr := range trials {
		total += tr.FaultActionFired
		if tr.FaultActionFired > 0 {
			withFaults++
		}
	}
	return total, withFaults
}

func dropTotals(trials []TrialSummary) (total, withDrops int, crashfs bool) {
	for _, tr := range trials {
		if tr.DroppedDirOps == nil {
			continue
		}
		crashfs = true
		total += *tr.DroppedDirOps
		if *tr.DroppedDirOps > 0 {
			withDrops++
		}
	}
	return total, withDrops, crashfs
}

func formatDrops(total, withDrops, trials int, crashfs bool) string {
	if !crashfs {
		return "`n/a`"
	}
	return fmt.Sprintf("`%d` (`%d/%d` trials)", total, withDrops, trials)
}

func verdictBreakdown(trials []TrialSummary) string {
	counts := map[string]int{}
	for _, tr := range trials {
		if tr.Class == "pass" || tr.Verdict == "" {
			continue
		}
		counts[tr.Verdict]++
	}
	if len(counts) == 0 {
		return "—"
	}
	names := make([]string, 0, len(counts))
	for name := range counts {
		names = append(names, name)
	}
	sort.Strings(names)
	parts := make([]string, 0, len(names))
	for _, name := range names {
		parts = append(parts, fmt.Sprintf("`%d x %s`", counts[name], escapeCell(name)))
	}
	return strings.Join(parts, ", ")
}

func formatDuration(ms int64) string {
	if ms < 1000 {
		return fmt.Sprintf("%dms", ms)
	}
	sec := ms / 1000
	if sec < 60 {
		return fmt.Sprintf("%ds", sec)
	}
	return fmt.Sprintf("%dm %ds", sec/60, sec%60)
}

func escapeCell(s string) string {
	s = strings.ReplaceAll(s, "\r\n", " ")
	s = strings.ReplaceAll(s, "\n", " ")
	s = strings.ReplaceAll(s, "\r", " ")
	s = strings.ReplaceAll(s, "|", "\\|")
	s = strings.ReplaceAll(s, "`", "'")
	return s
}

func shellQuote(s string) string {
	return "'" + strings.ReplaceAll(s, "'", `'"'"'`) + "'"
}

func capMarkdown(s string) string {
	if len(s) <= maxMarkdownBytes {
		return s
	}
	cut := maxMarkdownBytes - len("\n\n… truncated at 64 KiB\n")
	for cut > 0 && !utf8.RuneStart(s[cut]) {
		cut--
	}
	return s[:cut] + "\n\n… truncated at 64 KiB\n"
}

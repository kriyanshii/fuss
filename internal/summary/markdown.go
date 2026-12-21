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
	Mode          string // "sweep", "replay", or "regressions"
	ExitCode      int
	StrictExit    bool
	ControlError  string
	DurationMs    int64
	BundleDir     string
	ReplayBundle  string
	SavedVerdict  string
	ReplayVerdict string
	ReplayMatch   bool
	ReproHits     int
	ReproAttempts int
	ReproRate     string
	PassCount     int
	FailCount     int
	IncCount      int
	Trials        []TrialSummary
	Sometimes     []SometimesStat
	Manifest      string
	LocksVerified bool
	Tampered      []TamperFile
	MatchedCount  int
	TotalCount    int
	FaultsFired   int
	DroppedDirOps *int
	Entries       []RegressionEntry
}

// TamperFile is one lock_files digest mismatch.
type TamperFile struct {
	Path     string
	Expected string
	Actual   string
}

// RegressionEntry is one pinned manifest row.
type RegressionEntry struct {
	ID               string
	Scenario         string
	Seed             int64
	ExpectedVerdict  string
	ActualVerdict    string
	ExpectedLabel    string
	ActualLabel      string
	Status           string
	Matched          bool
	FaultActionFired int
	DroppedDirOps    *int
	Detail           string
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
	if r.Mode == "regressions" && r.Manifest != "" {
		scenario = r.Manifest
	}
	if scenario == "" {
		scenario = "fuss"
	}
	fmt.Fprintf(&b, "### Fuss: %s — `%s`\n\n", status, escapeCell(scenario))

	if r.Mode == "regressions" {
		writeRegressions(&b, r)
		return finishMarkdown(b.String())
	}

	if r.ExitCode == 3 {
		b.WriteString("> [!CAUTION]\n")
		b.WriteString("> **Exit `3` — `CONTROL BROKEN: Fuss cannot be trusted; no seeds run`.**\n")
		b.WriteString("> Zero trials were executed. Fix the failing control check before trusting any results from this scenario.\n\n")
		if r.ControlError != "" {
			fmt.Fprintf(&b, "- **Control detail:** `%s`\n", escapeCell(r.ControlError))
		}
		return finishMarkdown(b.String())
	}

	if r.Mode == "replay" {
		writeReplayTable(&b, r)
		writeZeroFaultWarning(&b, r)
		return finishMarkdown(b.String())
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
	return finishMarkdown(b.String())
}

func finishMarkdown(s string) string {
	return strings.TrimRight(capMarkdown(s), "\n") + "\n"
}

// WriteMarkdown appends markdown to path. Empty path is a no-op. "-" writes
// to stderr. File writes use append-only create with mode 0644.
func WriteMarkdown(path, markdown string) error {
	if path == "" {
		return nil
	}
	payload := strings.TrimRight(markdown, "\n") + "\n"
	if path == "-" {
		_, err := os.Stderr.WriteString(payload)
		return err
	}
	needSep := false
	if st, err := os.Stat(path); err == nil && st.Size() > 0 {
		needSep = true
	}
	f, err := os.OpenFile(path, os.O_CREATE|os.O_APPEND|os.O_WRONLY, 0o644)
	if err != nil {
		return err
	}
	defer f.Close()
	if needSep {
		payload = "\n" + payload
	}
	_, err = f.WriteString(payload)
	return err
}

func statusBadge(r Report) string {
	switch r.ExitCode {
	case 3:
		return "CONTROL BROKEN"
	case 4:
		if r.Mode == "regressions" {
			return "INCONCLUSIVE (strict-exit)"
		}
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

func writeRegressions(b *strings.Builder, r Report) {
	if r.ExitCode == 3 {
		b.WriteString("> [!CAUTION]\n")
		b.WriteString("> **Exit `3` — `CONTROL BROKEN: Fuss cannot be trusted; no seeds run`.**\n")
		if len(r.Tampered) > 0 {
			b.WriteString("> Zero seeds ran because lock_files SHA-256 verification failed:\n")
			for _, tamper := range r.Tampered {
				fmt.Fprintf(b, "> - `%s`: expected `%s`, actual `%s`\n",
					escapeCell(tamper.Path), escapeCell(tamper.Expected), escapeCell(tamper.Actual))
			}
			b.WriteByte('\n')
			return
		}
		b.WriteString("> Zero trials were executed. Fix the failing control check before trusting any results from this scenario.\n\n")
		if r.ControlError != "" {
			fmt.Fprintf(b, "- **Control detail:** `%s`\n", escapeCell(r.ControlError))
		}
		return
	}

	drops := "`n/a`"
	if r.DroppedDirOps != nil {
		drops = fmt.Sprintf("`%d`", *r.DroppedDirOps)
	}
	fmt.Fprintf(b, "| Status | Exit | Matched | `fault_action_fired` | `dropped_dir_ops` |\n")
	fmt.Fprintf(b, "|---|---:|---|---:|---:|\n")
	fmt.Fprintf(b, "| **%s** | `%d` | `%d / %d` | `%d` | %s |\n\n",
		statusBadge(r), r.ExitCode, r.MatchedCount, r.TotalCount, r.FaultsFired, drops)

	if len(r.Entries) == 0 {
		return
	}
	b.WriteString("| ID | Seed | Expected | Actual | Status | Faults Fired | Dropped Dir Ops | Detail |\n")
	b.WriteString("|---|---:|---|---|---|---:|---:|---|\n")
	limit := len(r.Entries)
	if limit > maxFailingRows {
		limit = maxFailingRows
	}
	for _, entry := range r.Entries[:limit] {
		entryDrops := "n/a"
		if entry.DroppedDirOps != nil {
			entryDrops = fmt.Sprintf("%d", *entry.DroppedDirOps)
		}
		fmt.Fprintf(b, "| `%s` | `%d` | `%s` | `%s` | `%s` | `%d` | `%s` | `%s` |\n",
			escapeCell(entry.ID), entry.Seed, escapeCell(entry.ExpectedVerdict), escapeCell(entry.ActualVerdict),
			escapeCell(entry.Status), entry.FaultActionFired, entryDrops, escapeCell(entry.Detail))
	}
	if len(r.Entries) > maxFailingRows {
		fmt.Fprintf(b, "\n… and %d more; inspect -json report\n", len(r.Entries)-maxFailingRows)
	}
	b.WriteByte('\n')

	var mismatched []RegressionEntry
	for _, entry := range r.Entries {
		if !entry.Matched {
			mismatched = append(mismatched, entry)
		}
	}
	if len(mismatched) == 0 {
		return
	}
	show := len(mismatched)
	if show > maxFailingRows {
		show = maxFailingRows
	}
	fmt.Fprintf(b, "<details>\n<summary>Copy-paste rerun commands (%d mismatched entries)</summary>\n\n", len(mismatched))
	b.WriteString("```bash\n")
	for _, entry := range mismatched[:show] {
		fmt.Fprintf(b, "./fuss -target-config=%s -seed=%d -n=1 -json\n\n", shellQuote(entry.Scenario), entry.Seed)
	}
	b.WriteString("```\n</details>\n")
}

func writeReplayTable(b *strings.Builder, r Report) {
	match := "mismatch"
	if r.ReplayMatch && r.ExitCode == 0 {
		match = "match"
	}
	fmt.Fprintf(b, "| Saved verdict | Replayed verdict | Match | Exit |\n")
	fmt.Fprintf(b, "|---|---|---|---:|\n")
	fmt.Fprintf(b, "| `%s` | `%s` | `%s` | `%d` |\n\n",
		escapeCell(r.SavedVerdict), escapeCell(r.ReplayVerdict), match, r.ExitCode)
	if r.ReproAttempts > 1 {
		rate := r.ReproRate
		if rate == "" {
			rate = fmt.Sprintf("%d/%d", r.ReproHits, r.ReproAttempts)
		}
		pct := 0
		if r.ReproAttempts > 0 {
			pct = r.ReproHits * 100 / r.ReproAttempts
		}
		fmt.Fprintf(b, "Reproduced: `%s` (%d%%)\n\n", escapeCell(rate), pct)
	}
	writeFencedBash(b, fmt.Sprintf("fuss -replay-bundle %s -json", shellQuote(r.ReplayBundle)))
}

func writeFencedBash(b *strings.Builder, body string) {
	fence := "```"
	if strings.Contains(body, "```") {
		fence = "~~~~"
	}
	fmt.Fprintf(b, "%sbash\n%s\n%s\n", fence, body, fence)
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

const markdownTruncationNotice = "\n\n… truncated at 64 KiB\n"

func capMarkdown(s string) string {
	if len(s) <= maxMarkdownBytes {
		return s
	}
	reserve := len("\n```\n") + len("</details>\n") + len(markdownTruncationNotice)
	cut := maxMarkdownBytes - reserve
	if cut > len(s) {
		cut = len(s)
	}
	for cut > 0 && !utf8.RuneStart(s[cut]) {
		cut--
	}
	prefix := s[:cut]
	var b strings.Builder
	b.Grow(maxMarkdownBytes)
	b.WriteString(prefix)
	if countBacktickFenceLines(prefix)%2 == 1 {
		b.WriteString("\n```\n")
	}
	if strings.Count(prefix, "<details>") > strings.Count(prefix, "</details>") {
		b.WriteString("</details>\n")
	}
	b.WriteString(markdownTruncationNotice)
	return b.String()
}

func countBacktickFenceLines(s string) int {
	n := 0
	for _, line := range strings.Split(s, "\n") {
		if strings.HasPrefix(strings.TrimLeft(line, " \t"), "```") {
			n++
		}
	}
	return n
}

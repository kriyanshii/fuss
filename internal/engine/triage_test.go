package engine

import (
	"bytes"
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"unicode/utf8"

	"github.com/kriyanshii/fuss/history"
)

func TestTriageSchemaSeparatesSometimes(t *testing.T) {
	dir := t.TempDir()
	scenario := filepath.Join(dir, "scenario.yaml")
	if err := os.WriteFile(scenario, []byte("name: demo\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	bin := filepath.Join(dir, "bin")
	if err := os.WriteFile(bin, []byte("#!/bin/sh\n"), 0o755); err != nil {
		t.Fatal(err)
	}
	out := filepath.Join(dir, "bundle")
	facts := replayFacts{
		Verdict:     "NONLINEARIZABLE",
		CheckReason: "bank_conservation",
		HasHistory:  true,
		History: []history.OpRecord{
			{Process: 1, Op: history.OpPut, Key: "k", Value: "v", Status: history.StatusOK, CallNS: 1, ReturnNS: 2},
		},
		HasNemesis: true,
		Nemesis: []NemesisEvent{{
			TimestampNS: 5,
			Action:      "power_cut",
			Targets:     []string{"node_0"},
			Details:     "dropped_files=2 dropped_bytes=9 dropped_dir_ops=1",
		}},
		Properties: []PropertyOutcome{
			{Name: "linearizable", Kind: "always", Hit: false, Note: "first illegal get"},
			{Name: "ready", Kind: "eventually", Hit: true},
			{Name: "saw_cut", Kind: "sometimes", Hit: false, Note: "not observed"},
			{Name: "saw_info", Kind: "sometimes", Hit: true},
		},
		FailureSummary: "NONLINEARIZABLE key=k\n",
		LogLines:       []string{"node started", "node exited"},
	}
	if err := writeReplayBundle(out, scenario, bin, "demo", 7, facts); err != nil {
		t.Fatal(err)
	}
	body := readTestFile(t, filepath.Join(out, "triage.json"))
	if len(body) > triageMaxBytes {
		t.Fatalf("triage.json is %d bytes", len(body))
	}
	var doc triageDoc
	if err := json.Unmarshal(body, &doc); err != nil {
		t.Fatal(err)
	}
	if doc.Format != triageFormat || doc.Verdict != "NONLINEARIZABLE" || doc.Seed != 7 || doc.Target != "demo" {
		t.Fatalf("%+v", doc)
	}
	if doc.ConfigPath != scenario {
		t.Fatalf("config_path %q", doc.ConfigPath)
	}
	rel := buildTriage("examples/demo.yaml", "demo", 7, facts)
	if rel.ConfigPath != "examples/demo.yaml" {
		t.Fatalf("config_path rewritten to %q", rel.ConfigPath)
	}
	if doc.ReplayCommand != triageReplayCommand {
		t.Fatalf("replay_command %q", doc.ReplayCommand)
	}
	if strings.Contains(doc.ReplayCommand, dir) {
		t.Fatalf("replay command contains a machine path: %s", doc.ReplayCommand)
	}
	if len(doc.FailedChecks) != 2 || doc.FailedChecks[0].Name != "linearizable" || doc.FailedChecks[0].Kind != "always" {
		t.Fatalf("failed_checks %+v", doc.FailedChecks)
	}
	if doc.FailedChecks[1].Kind != "verdict" || doc.FailedChecks[1].Reason != "bank_conservation" {
		t.Fatalf("verdict check %+v", doc.FailedChecks[1])
	}
	for _, c := range doc.FailedChecks {
		if c.Kind == "sometimes" || c.Name == "saw_cut" {
			t.Fatalf("sometimes miss listed as a trial failure: %+v", doc.FailedChecks)
		}
	}
	if len(doc.UnobservedSometimes) != 1 || doc.UnobservedSometimes[0].Name != "saw_cut" || doc.UnobservedSometimes[0].Reason != "not observed" {
		t.Fatalf("unobserved %+v", doc.UnobservedSometimes)
	}
	if doc.OpExcerptTruncated || doc.FaultWindowTruncated || len(doc.OpExcerpt) != 1 || len(doc.FaultWindow) != 1 {
		t.Fatalf("windows truncated=%v/%v ops=%d events=%d", doc.OpExcerptTruncated, doc.FaultWindowTruncated, len(doc.OpExcerpt), len(doc.FaultWindow))
	}
	if !strings.Contains(doc.FaultWindow[0].Details, "dropped_files=2") || !strings.Contains(doc.FaultWindow[0].Details, "dropped_bytes=9") {
		t.Fatalf("details %q", doc.FaultWindow[0].Details)
	}
	if len(doc.LogTails) != 1 || doc.LogTails[0].Source != "target.log" || doc.LogTails[0].Truncated {
		t.Fatalf("log tails %+v", doc.LogTails)
	}
	if strings.Join(doc.LogTails[0].Lines, "\n") != "node started\nnode exited" {
		t.Fatalf("lines %#v", doc.LogTails[0].Lines)
	}

	sum := readTestFile(t, filepath.Join(out, "summary.txt"))
	if string(sum) != "NONLINEARIZABLE key=k\n" {
		t.Fatalf("summary.txt %q", sum)
	}
	wantEvents, err := json.MarshalIndent(facts.Nemesis, "", "  ")
	if err != nil {
		t.Fatal(err)
	}
	wantEvents = append(wantEvents, '\n')
	if got := readTestFile(t, filepath.Join(out, "nemesis_events.json")); string(got) != string(wantEvents) {
		t.Fatalf("nemesis_events.json changed:\n%s", got)
	}
}

func TestTriagePassWritesNothing(t *testing.T) {
	dir := t.TempDir()
	scenario := filepath.Join(dir, "scenario.yaml")
	if err := os.WriteFile(scenario, []byte("name: demo\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	out := filepath.Join(dir, "bundle")
	facts := replayFacts{Verdict: "PASS", CheckReason: "unused"}
	if err := writeReplayBundle(out, scenario, scenario, "demo", 1, facts); err != nil {
		t.Fatal(err)
	}
	if _, err := os.Stat(filepath.Join(out, "triage.json")); !os.IsNotExist(err) {
		t.Fatalf("PASS bundle wrote triage.json: %v", err)
	}
}

func TestTriageEmptyHistoryStillNamesTheVerdict(t *testing.T) {
	doc := buildTriage("cfg.yaml", "demo", 3, replayFacts{Verdict: "UNAVAILABLE"})
	if len(doc.FailedChecks) != 1 || doc.FailedChecks[0].Kind != "verdict" || doc.FailedChecks[0].Reason != "UNAVAILABLE" {
		t.Fatalf("%+v", doc.FailedChecks)
	}
	if len(doc.OpExcerpt) != 0 || len(doc.FaultWindow) != 0 || doc.OpExcerptTruncated || doc.FaultWindowTruncated {
		t.Fatalf("empty windows %+v", doc)
	}
	if len(doc.UnobservedSometimes) != 0 {
		t.Fatalf("sometimes %+v", doc.UnobservedSometimes)
	}
}

func TestTriageReasonAlreadyListedIsNotRepeated(t *testing.T) {
	doc := buildTriage("cfg.yaml", "demo", 1, replayFacts{
		Verdict:     "FAIL",
		CheckReason: "bank_conservation",
		Properties: []PropertyOutcome{
			{Name: "bank", Kind: "always", Hit: false, Note: "bank_conservation"},
		},
	})
	if len(doc.FailedChecks) != 1 || doc.FailedChecks[0].Name != "bank" {
		t.Fatalf("%+v", doc.FailedChecks)
	}
}

func TestTriageSizeCapKeepsTheTail(t *testing.T) {
	dir := t.TempDir()
	scenario := filepath.Join(dir, "scenario.yaml")
	if err := os.WriteFile(scenario, []byte("name: demo\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	ops := make([]history.OpRecord, 300)
	for i := range ops {
		ops[i] = history.OpRecord{
			Process: 1,
			Op:      history.OpPut,
			Key:     "k",
			Value:   strings.Repeat("v", 400),
			Status:  history.StatusOK,
			CallNS:  int64(i),
		}
	}
	ops[0].Key = "first-op"
	ops[len(ops)-1].Key = "last-op"
	events := make([]NemesisEvent, 300)
	for i := range events {
		events[i] = NemesisEvent{
			TimestampNS: int64(i),
			Action:      "isolate_node",
			Details:     strings.Repeat("d", 400),
		}
	}
	events[0].Action = "first-fault"
	events[len(events)-1].Action = "last-fault"
	out := filepath.Join(dir, "bundle")
	facts := replayFacts{
		Verdict:    "LOST WRITE",
		HasHistory: true,
		History:    ops,
		HasNemesis: true,
		Nemesis:    events,
	}
	if err := writeReplayBundle(out, scenario, scenario, "demo", 4, facts); err != nil {
		t.Fatal(err)
	}
	body := readTestFile(t, filepath.Join(out, "triage.json"))
	if len(body) > triageMaxBytes {
		t.Fatalf("triage.json is %d bytes", len(body))
	}
	var doc triageDoc
	if err := json.Unmarshal(body, &doc); err != nil {
		t.Fatal(err)
	}
	if !doc.OpExcerptTruncated || !doc.FaultWindowTruncated {
		t.Fatalf("truncated ops=%v events=%v", doc.OpExcerptTruncated, doc.FaultWindowTruncated)
	}
	if len(doc.OpExcerpt) == 0 || doc.OpExcerpt[len(doc.OpExcerpt)-1].Key != "last-op" {
		t.Fatal("op tail dropped the newest operation")
	}
	if doc.OpExcerpt[0].Key == "first-op" {
		t.Fatal("op excerpt kept the oldest operation")
	}
	if len(doc.FaultWindow) == 0 || doc.FaultWindow[len(doc.FaultWindow)-1].Action != "last-fault" {
		t.Fatal("fault tail dropped the newest event")
	}
	if doc.FaultWindow[0].Action == "first-fault" {
		t.Fatal("fault window kept the oldest event")
	}
	if len(doc.FailedChecks) != 1 || doc.FailedChecks[0].Reason != "LOST WRITE" {
		t.Fatalf("failed_checks %+v", doc.FailedChecks)
	}
}

func TestTriageDropsOneOversizedOperation(t *testing.T) {
	doc := buildTriage("cfg.yaml", "demo", 1, replayFacts{
		Verdict:    "FAIL",
		HasHistory: true,
		History: []history.OpRecord{{
			Op:    history.OpPut,
			Key:   "huge",
			Value: strings.Repeat("x", triageMaxBytes),
		}},
	})
	if err := fitTriage(&doc); err != nil {
		t.Fatal(err)
	}
	body, err := marshalTriage(doc)
	if err != nil {
		t.Fatal(err)
	}
	if len(body) > triageMaxBytes {
		t.Fatalf("len %d", len(body))
	}
	if !doc.OpExcerptTruncated || len(doc.OpExcerpt) != 0 {
		t.Fatalf("excerpt kept an oversized op: %+v", doc.OpExcerpt)
	}
	if strings.Contains(string(body), "huge") {
		t.Fatal("oversized operation leaked into triage.json")
	}
}

func TestTriageLogTailCaps(t *testing.T) {
	lines := make([]string, 300)
	for i := range lines {
		lines[i] = "short"
	}
	lines[0] = "first-line"
	lines[len(lines)-1] = "last-line"
	kept, trunc := capLogLines(lines)
	if !trunc || len(kept) != triageLogMaxLines || kept[len(kept)-1] != "last-line" || kept[0] == "first-line" {
		t.Fatalf("line cap trunc=%v n=%d first=%q last=%q", trunc, len(kept), kept[0], kept[len(kept)-1])
	}

	wide := []string{"head", strings.Repeat("w", triageLogMaxBytes)}
	kept, trunc = capLogLines(wide)
	if !trunc || len(kept) != 1 || kept[0] != wide[1] {
		t.Fatalf("byte cap kept %d lines, trunc=%v", len(kept), trunc)
	}
	over := []string{strings.Repeat("w", triageLogMaxBytes+50)}
	kept, trunc = capLogLines(over)
	if !trunc || len(kept) != 1 || len(kept[0]) > triageLogMaxBytes || !strings.HasSuffix(kept[0], "w") {
		t.Fatalf("oversized line %#v trunc=%v", len(kept), trunc)
	}

	dir := t.TempDir()
	path := filepath.Join(dir, "target.log")
	var b strings.Builder
	for i := 0; i < 500; i++ {
		b.WriteString(strings.Repeat("L", 40))
		b.WriteByte('\n')
	}
	b.WriteString("END\n")
	if err := os.WriteFile(path, []byte(b.String()), 0o644); err != nil {
		t.Fatal(err)
	}
	got, trunc, err := readLogTail(path)
	if err != nil {
		t.Fatal(err)
	}
	if !trunc || len(got) == 0 || got[len(got)-1] != "END" {
		t.Fatalf("file tail trunc=%v lines=%d last=%q", trunc, len(got), lastOrEmpty(got))
	}
	total := 0
	for _, ln := range got {
		total += len(ln) + 1
	}
	if total > triageLogMaxBytes+1 || len(got) > triageLogMaxLines {
		t.Fatalf("tail bytes %d lines %d", total, len(got))
	}
	missing, trunc, err := readLogTail(filepath.Join(dir, "absent.log"))
	if err != nil || trunc || len(missing) != 0 {
		t.Fatalf("missing log %v %v %v", missing, trunc, err)
	}
}

func TestTriageBoundsUTF8(t *testing.T) {
	s := "éé" // 4 bytes, two runes
	if got := suffixBytes(s, 3); got != "é" {
		t.Fatalf("suffix %q", got)
	}
	if got := boundBytes(s, 3); got != "é" {
		t.Fatalf("bound %q", got)
	}
	if got := boundBytes("ok", 10); got != "ok" {
		t.Fatalf("short bound %q", got)
	}
}

func TestTriageLogCutKeepsValidUTF8(t *testing.T) {
	// é is C3 A9. The 4096-byte window starts on A9.
	const eAcute = "é"
	dir := t.TempDir()
	scenario := filepath.Join(dir, "scenario.yaml")
	if err := os.WriteFile(scenario, []byte("name: demo\n"), 0o644); err != nil {
		t.Fatal(err)
	}

	noNL := []byte(eAcute + strings.Repeat("a", triageLogMaxBytes-1))
	if len(noNL) != triageLogMaxBytes+1 {
		t.Fatalf("no-newline fixture len %d", len(noNL))
	}
	if noNL[0] != 0xC3 || noNL[1] != 0xA9 {
		t.Fatalf("fixture bytes %x", noNL[:2])
	}
	writeCutFixture(t, dir, scenario, "no-nl", noNL)

	// One newline, and it is the final byte. The window still starts on A9.
	withNL := append([]byte("X"+eAcute+strings.Repeat("b", triageLogMaxBytes-2)), '\n')
	window := withNL[len(withNL)-triageLogMaxBytes:]
	if window[0] != 0xA9 || window[len(window)-1] != '\n' || bytes.Count(window, []byte{'\n'}) != 1 {
		t.Fatalf("newline fixture window %x ... %x newlines %d", window[0], window[len(window)-1], bytes.Count(window, []byte{'\n'}))
	}
	writeCutFixture(t, dir, scenario, "trail-nl", withNL)
}

func writeCutFixture(t *testing.T, dir, scenario, name string, raw []byte) {
	t.Helper()
	logPath := filepath.Join(dir, name+".log")
	if err := os.WriteFile(logPath, raw, 0o644); err != nil {
		t.Fatal(err)
	}
	lines, trunc, err := readLogTail(logPath)
	if err != nil {
		t.Fatal(err)
	}
	if !trunc {
		t.Fatal("expected a cut tail")
	}
	for _, ln := range lines {
		if !utf8.ValidString(ln) || strings.ContainsRune(ln, '\uFFFD') {
			t.Fatalf("line %q", ln)
		}
	}
	out := filepath.Join(dir, name)
	facts := replayFacts{Verdict: "FAIL", LogLines: lines, LogTruncated: trunc}
	if err := writeReplayBundle(out, scenario, scenario, "demo", 1, facts); err != nil {
		t.Fatal(err)
	}
	body := readTestFile(t, filepath.Join(out, "triage.json"))
	if bytes.Contains(body, []byte("\uFFFD")) || bytes.Contains(bytes.ToLower(body), []byte(`\ufffd`)) {
		t.Fatalf("%s triage.json contains U+FFFD", name)
	}
	var doc triageDoc
	if err := json.Unmarshal(body, &doc); err != nil {
		t.Fatal(err)
	}
	if len(doc.LogTails) != 1 {
		t.Fatalf("%s tails %+v", name, doc.LogTails)
	}
	for _, ln := range doc.LogTails[0].Lines {
		if !utf8.ValidString(ln) || strings.ContainsRune(ln, '\uFFFD') {
			t.Fatalf("%s line %q", name, ln)
		}
	}
}

func TestTriageUnreadableLogOmitsTail(t *testing.T) {
	dir := t.TempDir()
	logPath := filepath.Join(dir, "target.log")
	if err := os.Mkdir(logPath, 0o755); err != nil {
		t.Fatal(err)
	}
	if _, _, err := readLogTail(logPath); err == nil || os.IsNotExist(err) {
		t.Fatalf("directory log err = %v", err)
	}
	facts := collectReplayFacts(&adapterTrialResult{dir: dir, verdict: "FAIL"}, "/bin/sh")
	if !facts.LogUnreadable || facts.LogTruncated || len(facts.LogLines) != 0 {
		t.Fatalf("facts unreadable=%v trunc=%v lines=%v", facts.LogUnreadable, facts.LogTruncated, facts.LogLines)
	}
	doc := buildTriage("cfg.yaml", "demo", 1, facts)
	if len(doc.LogTails) != 0 {
		t.Fatalf("unreadable log emitted %+v", doc.LogTails)
	}
}

func TestTriageNodeLogsAreSorted(t *testing.T) {
	doc := buildTriage("cfg.yaml", "demo", 1, replayFacts{
		Verdict:  "FAIL",
		LogLines: []string{"combined"},
		NodeLogs: []nodeLogTail{
			{ID: 2, Lines: []string{"from-2"}},
			{ID: 0, Lines: []string{"from-0"}},
		},
	})
	if len(doc.LogTails) != 2 || doc.LogTails[0].Source != "node_0.log" || doc.LogTails[0].Node != "node_0" || doc.LogTails[0].Lines[0] != "from-0" || doc.LogTails[1].Source != "node_2.log" || doc.LogTails[1].Node != "node_2" {
		t.Fatalf("%+v", doc.LogTails)
	}
}

func TestCopyTrialLogCopiesNodeLogs(t *testing.T) {
	trial := t.TempDir()
	bundle := t.TempDir()
	if err := os.WriteFile(filepath.Join(trial, "target.log"), []byte("combined\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(trial, "node_1.log"), []byte("one\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(trial, "node_0.log"), []byte("zero\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(trial, "node_x.log"), []byte("skip\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	if err := copyTrialLog(bundle, trial); err != nil {
		t.Fatal(err)
	}
	if string(readTestFile(t, filepath.Join(bundle, "node_0.log"))) != "zero\n" {
		t.Fatal("node_0")
	}
	if string(readTestFile(t, filepath.Join(bundle, "node_1.log"))) != "one\n" {
		t.Fatal("node_1")
	}
	if _, err := os.Stat(filepath.Join(bundle, "node_x.log")); !os.IsNotExist(err) {
		t.Fatal("non-id log was copied")
	}
	logs := readNodeLogs(trial)
	if len(logs) != 2 || logs[0].ID != 0 || logs[1].ID != 1 || logs[0].Lines[0] != "zero" {
		t.Fatalf("%+v", logs)
	}
}

func lastOrEmpty(lines []string) string {
	if len(lines) == 0 {
		return ""
	}
	return lines[len(lines)-1]
}

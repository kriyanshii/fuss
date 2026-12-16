package engine

import (
	"bytes"
	"encoding/json"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/kriyanshii/fuss/history"
)

func TestExplainKnownBugMetadata(t *testing.T) {
	const (
		name  = "liftbridge-empty-state-panic"
		issue = "https://github.com/liftbridge-io/liftbridge/issues/569"
	)
	dir := saveExplainBundle(t, 4, "liftbridge", replayFacts{
		Verdict:        "FAIL",
		CheckReason:    "all_nodes_ready",
		FailureSummary: "all_nodes_ready: 1/1 nodes not ready: node_0\n",
		KnownBug:       name,
		KnownBugIssue:  issue,
	})
	exp, err := ExplainBundle(dir, ExplainOptions{NoLogs: true})
	if err != nil {
		t.Fatal(err)
	}
	if exp.KnownBug != name || exp.KnownBugIssue != issue {
		t.Fatalf("explanation %+v", exp)
	}
	text := formatAll(t, exp)
	want := "known_bug: " + name + " (" + issue + ")"
	md := "- **Known bug:** " + name + " (" + issue + ")"
	if !strings.Contains(text.text, want) || !strings.Contains(text.md, md) {
		t.Fatalf("text:\n%s\nmd:\n%s", text.text, text.md)
	}
	var doc map[string]any
	if err := json.Unmarshal([]byte(text.json), &doc); err != nil {
		t.Fatal(err)
	}
	if doc["known_bug"] != name || doc["known_bug_issue"] != issue {
		t.Fatalf("json %+v", doc)
	}

	legacy := saveExplainBundle(t, 4, "liftbridge", replayFacts{
		Verdict:        "FAIL",
		CheckReason:    "all_nodes_ready",
		FailureSummary: "all_nodes_ready: 1/1 nodes not ready: node_0\n",
	})
	old, err := ExplainBundle(legacy, ExplainOptions{NoLogs: true})
	if err != nil {
		t.Fatal(err)
	}
	if old.KnownBug != "" || old.KnownBugIssue != "" {
		t.Fatalf("legacy %+v", old)
	}
	plain := formatAll(t, old)
	if strings.Contains(plain.text, "known_bug:") || strings.Contains(plain.md, "Known bug:") || strings.Contains(plain.json, "known_bug") {
		t.Fatalf("legacy formats leaked known_bug\n%s\n%s\n%s", plain.text, plain.md, plain.json)
	}

	noIssueDir := saveExplainBundle(t, 4, "liftbridge", replayFacts{
		Verdict:        "FAIL",
		CheckReason:    "all_nodes_ready",
		FailureSummary: "all_nodes_ready: 1/1 nodes not ready: node_0\n",
		KnownBug:       name,
	})
	noIssue, err := ExplainBundle(noIssueDir, ExplainOptions{NoLogs: true})
	if err != nil {
		t.Fatal(err)
	}
	if noIssue.KnownBug != name || noIssue.KnownBugIssue != "" {
		t.Fatalf("noIssue %+v", noIssue)
	}
	noIssueOut := formatAll(t, noIssue)
	if !strings.Contains(noIssueOut.text, "known_bug: "+name+"\n") || strings.Contains(noIssueOut.text, "()") {
		t.Fatalf("noIssue text:\n%s", noIssueOut.text)
	}
	if !strings.Contains(noIssueOut.md, "- **Known bug:** "+name+"\n") || strings.Contains(noIssueOut.md, "()") {
		t.Fatalf("noIssue md:\n%s", noIssueOut.md)
	}
}

func TestExplainNonlinearizableFormats(t *testing.T) {
	const (
		oldReturn = int64(200_000_000)
		w1Call    = int64(6_500_000_000)
		w1Return  = int64(6_580_000_000)
		w2Return  = int64(6_700_000_000)
		w3Return  = int64(6_770_000_000)
		w4Call    = int64(6_800_000_000)
		w4Return  = int64(6_850_000_000)
		isolateAt = int64(1_500_000_000)
		killAt    = int64(7_010_000_000)
		overlap   = int64(10_690_000_000)
		getCall   = int64(9_350_000_000)
		getReturn = int64(9_520_000_000)
		healAt    = int64(10_000_000_000)
	)
	ops := []history.OpRecord{
		{Process: 1, Op: history.OpPut, Key: "k1", Value: "v-old", Target: "127.0.0.1:1111", CallNS: 100_000_000, ReturnNS: oldReturn, Status: history.StatusOK},
		{Process: 3, Op: history.OpPut, Key: "k1", Value: "v3-24", Target: "127.0.0.1:1111", CallNS: w1Call, ReturnNS: w1Return, Status: history.StatusOK},
		{Process: 2, Op: history.OpPut, Key: "k1", Value: "v2-24", Target: "127.0.0.1:1111", CallNS: 6_660_000_000, ReturnNS: w2Return, Status: history.StatusOK},
		{Process: 1, Op: history.OpPut, Key: "k1", Value: "v1-25", Target: "127.0.0.1:1111", CallNS: 6_730_000_000, ReturnNS: w3Return, Status: history.StatusOK},
		{Process: 3, Op: history.OpPut, Key: "k1", Value: "v3-25", Target: "127.0.0.1:2222", CallNS: w4Call, ReturnNS: w4Return, Status: history.StatusOK},
		{Process: 1, Op: history.OpPut, Key: "k2", Value: "nope", Target: "127.0.0.1:2222", CallNS: 6_900_000_000, ReturnNS: 6_910_000_000, Status: history.StatusOK},
		{Process: 2, Op: history.OpPut, Key: "k1", Value: "v2-27", Target: "127.0.0.1:2222", CallNS: 9_220_000_000, ReturnNS: overlap, Status: history.StatusOK},
		{Process: 1, Op: history.OpGet, Key: "k1", Value: "v3-9", Target: "127.0.0.1:1111", CallNS: getCall, ReturnNS: getReturn, Status: history.StatusOK},
	}
	events := []NemesisEvent{
		{TimestampNS: isolateAt, Action: "isolate_node", Targets: []string{"node_0"}, Mode: "blackhole"},
		{TimestampNS: killAt, Action: "kill_node", Targets: []string{"node_1"}},
		{TimestampNS: healAt, Action: "heal_all", Details: "recovery"},
	}
	summary := "NONLINEARIZABLE key=k1\n" +
		"first illegal: process=1 op=get key=k1 value=v3-9 target=127.0.0.1:1111 (node_9) call_ns=9350000000 return_ns=9520000000 status=ok\n"
	dir := saveExplainBundle(t, 6, "liftbridge-partition", replayFacts{
		Verdict:        "NONLINEARIZABLE",
		CheckReason:    "nonlinearizable",
		HasHistory:     true,
		History:        ops,
		HasNemesis:     true,
		Nemesis:        events,
		FailureSummary: summary,
		Topology: []TopologyNode{
			{I: 0, ID: "node_0", ClientProxyAddr: "127.0.0.1:2222"},
			{I: 1, ID: "node_1"},
			{I: 2, ID: "node_2", ClientProxyAddr: "127.0.0.1:1111"},
		},
	})
	want := "After kill_node hit node_1 at 7.01s, a confirmed get on key k1 returned v3-9 from node_2 at 9.52s even though v3-25 had already been acknowledged at 6.85s."

	exp, err := ExplainBundle(dir, ExplainOptions{})
	if err != nil {
		t.Fatal(err)
	}
	if exp.Explanation != want {
		t.Fatalf("explanation:\n%s\nwant:\n%s", exp.Explanation, want)
	}
	if exp.Verdict != "NONLINEARIZABLE" || exp.Seed != 6 || exp.Target != "liftbridge-partition" {
		t.Fatalf("header: %+v", exp)
	}
	if exp.ReplayCommand != "fuss -replay-bundle "+dir {
		t.Fatalf("replay %q", exp.ReplayCommand)
	}
	text := formatAll(t, exp)
	for _, frag := range []string{want, "v3-24", "v2-24", "v1-25", "v3-25", "isolate_node node_0", "kill_node node_1", "[illegal]", "node_2"} {
		if !strings.Contains(text.text, frag) {
			t.Fatalf("text missing %q:\n%s", frag, text.text)
		}
	}
	for _, absent := range []string{"v-old", "v2-27", "nope", "heal_all", "node_9"} {
		if strings.Contains(text.text, absent) {
			t.Fatalf("text contains %q:\n%s", absent, text.text)
		}
	}
	if !strings.Contains(text.md, want) || !strings.Contains(text.md, "## Timeline") || !strings.Contains(text.md, "**illegal**") || !strings.Contains(text.md, "## Replay") {
		t.Fatalf("markdown:\n%s", text.md)
	}
	var got BundleExplanation
	if err := json.Unmarshal([]byte(text.json), &got); err != nil {
		t.Fatalf("json: %v\n%s", err, text.json)
	}
	if got.Explanation != want || got.Verdict != "NONLINEARIZABLE" || got.ReplayCommand != exp.ReplayCommand {
		t.Fatalf("json doc: %+v", got)
	}
	if len(got.Timeline) != 7 {
		t.Fatalf("timeline %d: %+v", len(got.Timeline), got.Timeline)
	}
	if got.Timeline[len(got.Timeline)-1].Kind != "illegal" {
		t.Fatalf("last event %+v", got.Timeline[len(got.Timeline)-1])
	}

	narrow, err := ExplainBundle(dir, ExplainOptions{MaxOps: 1})
	if err != nil {
		t.Fatal(err)
	}
	narrowText := mustText(t, narrow)
	if strings.Contains(narrowText, "v3-24") || strings.Contains(narrowText, "v1-25") {
		t.Fatalf("max-ops 1 kept extra writes:\n%s", narrowText)
	}
	for _, frag := range []string{"v3-25", "isolate_node node_0", "kill_node node_1", "v3-9"} {
		if !strings.Contains(narrowText, frag) {
			t.Fatalf("max-ops 1 missing %q:\n%s", frag, narrowText)
		}
	}
}

func TestExplainFailAllNodesReadyPanic(t *testing.T) {
	dir := saveExplainBundle(t, 1, "demo", replayFacts{
		Verdict:     "FAIL",
		CheckReason: "all_nodes_ready",
		HasNemesis:  true,
		Nemesis: []NemesisEvent{
			{TimestampNS: 2_000_000_000, Action: "kill_node", Targets: []string{"node_0"}},
			{TimestampNS: 3_000_000_000, Action: "heal_all", Details: "recovery"},
		},
		FailureSummary: "all_nodes_ready: 1/1 nodes not ready: node_0 (node process is not running)\n",
	})
	if err := os.WriteFile(filepath.Join(dir, "node_0.log"), []byte(strings.Join([]string{
		"listening on port",
		"panic: boom",
		"panic: boom",
		"fatal: disk",
		"corrupt: secret-marker",
		"level=error msg=\"noisy\"",
	}, "\n")+"\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(dir, "node_1.log"), []byte("level=error msg=\"from-node-1\"\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	exp, err := ExplainBundle(dir, ExplainOptions{})
	if err != nil {
		t.Fatal(err)
	}
	want := "After kill_node hit node_0 at 2.00s, nodes did not become ready. all_nodes_ready: 1/1 nodes not ready: node_0 (node process is not running)."
	if exp.Explanation != want {
		t.Fatalf("explanation:\n%s", exp.Explanation)
	}
	if strings.Contains(exp.Explanation, "heal_all") {
		t.Fatal("recovery heal counted as a fault")
	}
	if len(exp.LogClues) != 3 {
		t.Fatalf("clues %#v", exp.LogClues)
	}
	perNode := map[string]int{}
	var blob strings.Builder
	for _, c := range exp.LogClues {
		perNode[c.Node]++
		blob.WriteString(c.Line)
		blob.WriteByte('\n')
	}
	for node, n := range perNode {
		if n > 2 {
			t.Fatalf("node %s has %d clues", node, n)
		}
	}
	body := blob.String()
	if strings.Count(body, "panic: boom") != 1 || !strings.Contains(body, "fatal: disk") {
		t.Fatalf("clues:\n%s", body)
	}
	if strings.Contains(body, "secret-marker") || strings.Contains(body, "listening") {
		t.Fatalf("clues dumped extra lines:\n%s", body)
	}
	text := mustText(t, exp)
	if !strings.Contains(text, "panic: boom") || !strings.Contains(text, "log clues:") {
		t.Fatalf("text:\n%s", text)
	}
	quiet, err := ExplainBundle(dir, ExplainOptions{NoLogs: true})
	if err != nil {
		t.Fatal(err)
	}
	if len(quiet.LogClues) != 0 {
		t.Fatalf("no-logs clues %#v", quiet.LogClues)
	}
	quietText := mustText(t, quiet)
	if strings.Contains(quietText, "panic:") || strings.Contains(quietText, "log clues:") {
		t.Fatalf("no-logs text:\n%s", quietText)
	}
}

func TestExplainFailSetLostWrite(t *testing.T) {
	ops := []history.OpRecord{
		{Process: 1, Op: history.OpGet, Key: "k1", Value: "v0", CallNS: 500_000_000, ReturnNS: 600_000_000, Status: history.StatusOK},
		{Process: 1, Op: history.OpPut, Key: "k1", Value: "v1", CallNS: 1_000_000_000, ReturnNS: 1_100_000_000, Status: history.StatusOK},
		{Process: 2, Op: history.OpPut, Key: "k1", Value: "v3-25", CallNS: 2_000_000_000, ReturnNS: 2_200_000_000, Status: history.StatusOK},
		{Process: 3, Op: history.OpPut, Key: "k1", Value: "maybe", CallNS: 2_300_000_000, ReturnNS: 2_400_000_000, Status: history.StatusInfo},
		{Process: 1, Op: history.OpPut, Key: "k2", Value: "other", CallNS: 2_500_000_000, ReturnNS: 2_600_000_000, Status: history.StatusOK},
		{Process: 4, Op: history.OpGet, Key: "k1", Value: "v0", CallNS: 4_000_000_000, ReturnNS: 4_100_000_000, Status: history.StatusOK},
	}
	dir := saveExplainBundle(t, 3, "set-target", replayFacts{
		Verdict:        "FAIL",
		CheckReason:    "set",
		HasHistory:     true,
		History:        ops,
		HasNemesis:     true,
		Nemesis:        []NemesisEvent{{TimestampNS: 3_000_000_000, Action: "kill_node", Targets: []string{"node_0"}}},
		FailureSummary: "LOST WRITE: key k1: acknowledged \"v3-25\" missing, read \"v0\"\n",
	})
	exp, err := ExplainBundle(dir, ExplainOptions{})
	if err != nil {
		t.Fatal(err)
	}
	want := "After kill_node hit node_0 at 3.00s, a read of key k1 returned v0 even though v3-25 had already been acknowledged at 2.20s."
	if exp.Explanation != want {
		t.Fatalf("explanation:\n%s", exp.Explanation)
	}
	text := mustText(t, exp)
	for _, frag := range []string{"v1", "v3-25", "kill_node node_0", "[lost write]"} {
		if !strings.Contains(text, frag) {
			t.Fatalf("missing %q:\n%s", frag, text)
		}
	}
	if strings.Contains(text, "k2") || strings.Contains(text, "maybe") {
		t.Fatalf("timeline kept unrelated ops:\n%s", text)
	}
}

func TestExplainEventuallyAndPass(t *testing.T) {
	evDir := saveExplainBundle(t, 4, "ev", replayFacts{
		Verdict:        "FAIL",
		CheckReason:    "eventually_available",
		HasNemesis:     true,
		Nemesis:        []NemesisEvent{{TimestampNS: 5_000_000_000, Action: "kill_node", Targets: []string{"node_1"}}},
		FailureSummary: "quiet streak 0 (n=1), total ok 0 (min_ok=1)\n",
	})
	ev, err := ExplainBundle(evDir, ExplainOptions{})
	if err != nil {
		t.Fatal(err)
	}
	wantEv := "After kill_node hit node_1 at 5.00s, the cluster did not recover. quiet streak 0 (n=1), total ok 0 (min_ok=1)."
	if ev.Explanation != wantEv {
		t.Fatalf("eventually:\n%s", ev.Explanation)
	}
	if !strings.Contains(mustText(t, ev), "result") {
		t.Fatal("eventually timeline missing the readiness result")
	}

	passDir := saveExplainBundle(t, 1, "ok", replayFacts{
		Verdict:    "PASS",
		HasHistory: true,
		History: []history.OpRecord{
			{Op: history.OpPut, Key: "k", Value: "v", Status: history.StatusOK},
			{Op: history.OpGet, Key: "k", Value: "v", Status: history.StatusOK},
			{Op: history.OpGet, Key: "k", Status: history.StatusFail},
		},
		HasNemesis: true,
		Nemesis: []NemesisEvent{
			{TimestampNS: 1_000_000_000, Action: "kill_node", Targets: []string{"node_0"}},
			{TimestampNS: 2_000_000_000, Action: "heal_all", Details: "recovery"},
		},
	})
	spaced := filepath.Join(filepath.Dir(passDir), "my bundle")
	if err := os.Rename(passDir, spaced); err != nil {
		t.Fatal(err)
	}
	pass, err := ExplainBundle(spaced, ExplainOptions{})
	if err != nil {
		t.Fatal(err)
	}
	wantPass := "PASS: 2 operations were acknowledged and 1 fault was injected (kill_node on node_0)."
	if pass.Explanation != wantPass {
		t.Fatalf("pass:\n%s", pass.Explanation)
	}
	if pass.ReplayCommand != "fuss -replay-bundle "+shellSingleQuote(spaced) {
		t.Fatalf("quoted replay %q", pass.ReplayCommand)
	}
}

func TestExplainLegacyBundleWithoutNemesisChecksum(t *testing.T) {
	dir := saveExplainBundle(t, 8, "legacy", replayFacts{
		Verdict:    "PASS",
		HasHistory: true,
		History:    []history.OpRecord{{Op: history.OpPut, Key: "k", Value: "v", Status: history.StatusOK}},
		HasNemesis: true,
		Nemesis:    []NemesisEvent{{TimestampNS: 1_500_000_000, Action: "power_cut", Targets: []string{"node_2"}}},
	})
	b, err := loadReplayBundle(dir)
	if err != nil {
		t.Fatal(err)
	}
	if b.NemesisEventsSHA256 == "" {
		t.Fatal("fixture missing checksum")
	}
	b.NemesisEventsSHA256 = ""
	body, err := json.MarshalIndent(b, "", "  ")
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(dir, "bundle.json"), append(body, '\n'), 0o644); err != nil {
		t.Fatal(err)
	}
	exp, err := ExplainBundle(dir, ExplainOptions{})
	if err != nil {
		t.Fatalf("legacy bundle: %v", err)
	}
	if !strings.Contains(exp.Explanation, "power_cut on node_2") {
		t.Fatalf("legacy explanation:\n%s", exp.Explanation)
	}
}

func TestExplainBundleErrors(t *testing.T) {
	_, err := ExplainBundle(filepath.Join(t.TempDir(), "missing"), ExplainOptions{})
	if err == nil || !strings.Contains(err.Error(), "no such file") {
		t.Fatalf("missing dir: %v", err)
	}
	file := filepath.Join(t.TempDir(), "not-a-dir")
	if err := os.WriteFile(file, []byte("x"), 0o644); err != nil {
		t.Fatal(err)
	}
	if _, err := ExplainBundle(file, ExplainOptions{}); err == nil || !strings.Contains(err.Error(), "not a directory") {
		t.Fatalf("file: %v", err)
	}
	broken := t.TempDir()
	if err := os.WriteFile(filepath.Join(broken, "bundle.json"), []byte("{"), 0o644); err != nil {
		t.Fatal(err)
	}
	if _, err := ExplainBundle(broken, ExplainOptions{}); err == nil || !strings.Contains(err.Error(), "replay bundle") {
		t.Fatalf("corrupt json: %v", err)
	}

	dir := saveExplainBundle(t, 1, "demo", replayFacts{
		Verdict:    "FAIL",
		HasNemesis: true,
		Nemesis:    []NemesisEvent{{TimestampNS: 1, Action: "heal_all"}},
	})
	if err := os.WriteFile(filepath.Join(dir, "nemesis_events.json"), []byte("[]\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	if _, err := ExplainBundle(dir, ExplainOptions{}); err == nil || !strings.Contains(err.Error(), "checksum") {
		t.Fatalf("checksum: %v", err)
	}

	legacy := saveExplainBundle(t, 1, "demo", replayFacts{
		Verdict:    "FAIL",
		HasNemesis: true,
		Nemesis:    []NemesisEvent{{TimestampNS: 1, Action: "heal_all"}},
	})
	meta, err := loadReplayBundle(legacy)
	if err != nil {
		t.Fatal(err)
	}
	meta.NemesisEventsSHA256 = ""
	body, err := json.MarshalIndent(meta, "", "  ")
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(legacy, "bundle.json"), append(body, '\n'), 0o644); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(legacy, "nemesis_events.json"), []byte("[{\"timestamp_ns\":-1,\"action\":\"kill_node\"}]\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	if _, err := ExplainBundle(legacy, ExplainOptions{}); err == nil || !strings.Contains(err.Error(), "negative timestamp") {
		t.Fatalf("negative timestamp: %v", err)
	}
	if _, err := ExplainBundle(dir, ExplainOptions{MaxOps: -1}); err == nil || !strings.Contains(err.Error(), "max-ops") {
		t.Fatalf("max-ops: %v", err)
	}
}

func saveExplainBundle(t *testing.T, seed int64, target string, facts replayFacts) string {
	t.Helper()
	root := t.TempDir()
	scenario := filepath.Join(root, "scenario.yaml")
	if err := os.WriteFile(scenario, []byte("name: explain\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	dir := filepath.Join(root, "bundle")
	if err := writeReplayBundle(dir, scenario, "/bin/echo", target, seed, facts); err != nil {
		t.Fatal(err)
	}
	return dir
}

type formattedExplain struct {
	text string
	md   string
	json string
}

func formatAll(t *testing.T, exp *BundleExplanation) formattedExplain {
	t.Helper()
	return formattedExplain{text: mustText(t, exp), md: mustFormat(t, exp.FormatMarkdown), json: mustFormat(t, exp.FormatJSON)}
}

func mustText(t *testing.T, exp *BundleExplanation) string {
	t.Helper()
	return mustFormat(t, exp.FormatText)
}

func mustFormat(t *testing.T, format func(io.Writer) error) string {
	t.Helper()
	var buf bytes.Buffer
	if err := format(&buf); err != nil {
		t.Fatal(err)
	}
	return buf.String()
}

func TestExplainFaultAttribution(t *testing.T) {
	const (
		putCall = int64(5_000_000_000)
		putRet  = int64(6_000_000_000)
		getCall = int64(8_000_000_000)
		getRet  = int64(9_000_000_000)
	)
	ops := []history.OpRecord{
		{Process: 1, Op: history.OpPut, Key: "k", Value: "v1", Target: "127.0.0.1:1", CallNS: putCall, ReturnNS: putRet, Status: history.StatusOK},
		{Process: 1, Op: history.OpGet, Key: "k", Value: "v0", Target: "127.0.0.1:1", CallNS: getCall, ReturnNS: getRet, Status: history.StatusOK},
	}
	summary := fmt.Sprintf("NONLINEARIZABLE key=k\nfirst illegal: process=1 op=get key=k value=v0 target=127.0.0.1:1 (node_0) call_ns=%d return_ns=%d status=ok\n", getCall, getRet)
	explain := func(t *testing.T, events []NemesisEvent) *BundleExplanation {
		t.Helper()
		dir := saveExplainBundle(t, 1, "blame", replayFacts{
			Verdict:        "NONLINEARIZABLE",
			CheckReason:    "nonlinearizable",
			HasHistory:     true,
			History:        ops,
			HasNemesis:     true,
			Nemesis:        events,
			FailureSummary: summary,
			Topology:       []TopologyNode{{ID: "node_0", ClientAddr: "127.0.0.1:1"}},
		})
		exp, err := ExplainBundle(dir, ExplainOptions{NoLogs: true})
		if err != nil {
			t.Fatal(err)
		}
		return exp
	}

	t.Run("healed before put", func(t *testing.T) {
		exp := explain(t, []NemesisEvent{
			{TimestampNS: 1_000_000_000, Action: "kill_node", Targets: []string{"node_0"}},
			{TimestampNS: 2_000_000_000, Action: "heal_all"},
		})
		if !strings.Contains(exp.Explanation, "No fault was active") {
			t.Fatalf("explanation:\n%s", exp.Explanation)
		}
		if strings.Contains(exp.Explanation, "kill_node") || strings.Contains(mustText(t, exp), "kill_node") {
			t.Fatalf("healed-before-put fault was blamed:\n%s", mustText(t, exp))
		}
	})

	t.Run("failed fault", func(t *testing.T) {
		exp := explain(t, []NemesisEvent{
			{TimestampNS: 7_000_000_000, Action: "kill_node", Targets: []string{"node_9"}, Details: "error=not running"},
		})
		if !strings.Contains(exp.Explanation, "No fault was active") {
			t.Fatalf("explanation:\n%s", exp.Explanation)
		}
		if strings.Contains(exp.Explanation, "After ") || strings.Contains(mustText(t, exp), "node_9") || strings.Contains(mustText(t, exp), "kill_node") {
			t.Fatalf("failed fault was blamed:\n%s", mustText(t, exp))
		}
	})

	t.Run("post-call fault", func(t *testing.T) {
		exp := explain(t, []NemesisEvent{
			{TimestampNS: 8_500_000_000, Action: "kill_node", Targets: []string{"node_0"}},
		})
		if !strings.Contains(exp.Explanation, "No fault was active") || strings.Contains(exp.Explanation, "After kill_node") || strings.Contains(exp.Explanation, "Following kill_node") {
			t.Fatalf("post-call fault was blamed:\n%s", exp.Explanation)
		}
	})

	t.Run("healed between put and get", func(t *testing.T) {
		exp := explain(t, []NemesisEvent{
			{TimestampNS: 6_500_000_000, Action: "kill_node", Targets: []string{"node_0"}},
			{TimestampNS: 7_000_000_000, Action: "heal_all"},
		})
		want := "Following kill_node on node_0 at 6.50s (healed at 7.00s), a confirmed get on key k returned v0 from node_0 at 9.00s even though v1 had already been acknowledged at 6.00s."
		if exp.Explanation != want {
			t.Fatalf("explanation:\n%s\nwant:\n%s", exp.Explanation, want)
		}
	})
}

func TestExplainSetDoesNotInventCausalFault(t *testing.T) {
	dir := saveExplainBundle(t, 2, "set-unlocated", replayFacts{
		Verdict:     "LOST WRITE",
		CheckReason: "lost_write",
		HasHistory:  true,
		History: []history.OpRecord{
			{Process: 1, Op: history.OpPut, Key: "k1", Value: "v3-25", CallNS: 2_000_000_000, ReturnNS: 2_200_000_000, Status: history.StatusOK},
		},
		HasNemesis: true,
		Nemesis: []NemesisEvent{
			{TimestampNS: 1_000_000_000, Action: "kill_node", Targets: []string{"node_9"}, Details: "error=not running"},
			{TimestampNS: 9_000_000_000, Action: "kill_node", Targets: []string{"node_3"}},
		},
		FailureSummary: "LOST WRITE: key k1: acknowledged \"v3-25\" missing, read \"v0\"\n",
	})
	exp, err := ExplainBundle(dir, ExplainOptions{NoLogs: true})
	if err != nil {
		t.Fatal(err)
	}
	if strings.Contains(exp.Explanation, "After ") || strings.Contains(exp.Explanation, "node_9") || strings.Contains(exp.Explanation, "node_3") {
		t.Fatalf("invented a cause:\n%s", exp.Explanation)
	}
	if !strings.Contains(exp.Explanation, "no fault is named as the cause") {
		t.Fatalf("explanation:\n%s", exp.Explanation)
	}
	text := mustText(t, exp)
	if strings.Contains(text, "node_9") {
		t.Fatalf("failed fault referenced:\n%s", text)
	}
	if !strings.Contains(text, "kill_node node_3") {
		t.Fatalf("executed fault missing from timeline:\n%s", text)
	}
}

func TestExplainIllegalValueCannotHijackTimestamps(t *testing.T) {
	const (
		earlyRet = int64(50_000_000)
		getCall  = int64(100_000_000)
		lateRet  = int64(150_000_000)
		getRet   = int64(200_000_000)
	)
	junk := "v0 target=x call_ns=500000000000 return_ns=600000000000 status=ok"
	ops := []history.OpRecord{
		{Process: 2, Op: history.OpPut, Key: "k", Value: "v-early", Target: "127.0.0.1:1", CallNS: 10_000_000, ReturnNS: earlyRet, Status: history.StatusOK},
		{Process: 3, Op: history.OpPut, Key: "k", Value: "v-late", Target: "127.0.0.1:1", CallNS: 120_000_000, ReturnNS: lateRet, Status: history.StatusOK},
		{Process: 1, Op: history.OpGet, Key: "k", Value: "v0", Target: "127.0.0.1:1", CallNS: getCall, ReturnNS: getRet, Status: history.StatusOK},
	}
	summary := fmt.Sprintf("NONLINEARIZABLE key=k\nfirst illegal: process=1 op=get key=k value=%s target=127.0.0.1:1 (node_0) call_ns=%d return_ns=%d status=ok version=4\n", junk, getCall, getRet)
	dir := saveExplainBundle(t, 1, "hijack", replayFacts{
		Verdict:        "NONLINEARIZABLE",
		CheckReason:    "nonlinearizable",
		HasHistory:     true,
		History:        ops,
		FailureSummary: summary,
		Topology:       []TopologyNode{{ID: "node_0", ClientAddr: "127.0.0.1:1"}},
	})
	exp, err := ExplainBundle(dir, ExplainOptions{NoLogs: true})
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(exp.Explanation, "v-early") || !strings.Contains(exp.Explanation, "at 0.20s") {
		t.Fatalf("explanation:\n%s", exp.Explanation)
	}
	if strings.Contains(exp.Explanation, "v-late") || strings.Contains(exp.Explanation, "500000000000") {
		t.Fatalf("embedded call_ns hijacked the read:\n%s", exp.Explanation)
	}

	// The trailing timestamps do not match any history row. Do not invent
	// a happens-before claim from the parsed call_ns.
	missing := saveExplainBundle(t, 1, "unmatched", replayFacts{
		Verdict:     "NONLINEARIZABLE",
		CheckReason: "nonlinearizable",
		HasHistory:  true,
		History: []history.OpRecord{
			{Process: 2, Op: history.OpPut, Key: "k", Value: "v-should-not-blame", CallNS: 10_000_000, ReturnNS: lateRet, Status: history.StatusOK},
		},
		FailureSummary: summary,
	})
	exp, err = ExplainBundle(missing, ExplainOptions{NoLogs: true})
	if err != nil {
		t.Fatal(err)
	}
	if strings.Contains(exp.Explanation, "already been acknowledged") || strings.Contains(exp.Explanation, "v-should-not-blame") {
		t.Fatalf("synthesized happens-before:\n%s", exp.Explanation)
	}
	if !strings.Contains(exp.Explanation, "no fault is named as the cause") {
		t.Fatalf("explanation:\n%s", exp.Explanation)
	}
}

func TestExplainLogSignalsAndHugeLine(t *testing.T) {
	ranks := []string{
		"panic: boom",
		"2024-01-01T00:00:00Z [ERROR] core: sealed",
		"rpc error: code = Unavailable",
		"fatal: disk",
		"corrupt: block",
		"level=error msg=x",
	}
	prev := -1
	for _, line := range ranks {
		got := logSignalRank(line)
		if got < 0 || got <= prev {
			t.Fatalf("%q rank %d, previous %d", line, got, prev)
		}
		prev = got
	}
	if logSignalRank("level=warn msg=y") != explainRankLevelWarn || logSignalRank("[WARN] late") != explainRankLevelWarn {
		t.Fatal("warn rank drifted")
	}
	if logSignalRank("level=warn msg=y") <= logSignalRank("level=error msg=x") {
		t.Fatal("warn outranks level=error")
	}
	for _, line := range []string{
		"uncorrupted block", "non-fatal warning", "pre-corrupt check", "corruption check passed", "listening on port",
		"nats: invalid subject", "initialized: false", "HTTP 501", "unrecognized name", "remote error: eof",
	} {
		if got := logSignalRank(line); got >= 0 {
			t.Fatalf("%q rank %d, want no match", line, got)
		}
	}
	if logSignalRank("level=error msg=x") != explainRankLevelError {
		t.Fatal("level=error rank drifted")
	}

	dir := t.TempDir()
	path := filepath.Join(dir, "node_0.log")
	f, err := os.Create(path)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := f.Write(bytes.Repeat([]byte("A"), explainLogLineMax+8)); err != nil {
		t.Fatal(err)
	}
	if _, err := f.WriteString("\npanic: survived\n[ERROR] sealed\nHTTP 501\nrpc error: code = Unavailable\nuncorrupted\nnon-fatal: ignore\ninitialized: false\n"); err != nil {
		t.Fatal(err)
	}
	if err := f.Close(); err != nil {
		t.Fatal(err)
	}
	var blob strings.Builder
	for _, hit := range scanLogSignals(path) {
		blob.WriteString(hit.line)
		blob.WriteByte('\n')
	}
	body := blob.String()
	for _, want := range []string{"panic: survived", "[ERROR] sealed", "rpc error: code = Unavailable"} {
		if !strings.Contains(body, want) {
			t.Fatalf("missing %q in:\n%s", want, body)
		}
	}
	if strings.Contains(body, "uncorrupted") || strings.Contains(body, "non-fatal") || strings.Contains(body, "AAAA") || strings.Contains(body, "HTTP 501") || strings.Contains(body, "initialized: false") {
		t.Fatalf("kept a rejected line:\n%s", body)
	}

	bundle := saveExplainBundle(t, 1, "logs", replayFacts{
		Verdict:        "FAIL",
		CheckReason:    "all_nodes_ready",
		FailureSummary: "all_nodes_ready: 1/1 nodes not ready: node_0 (down)\n",
	})
	write := func(name, body string) {
		t.Helper()
		if err := os.WriteFile(filepath.Join(bundle, name), []byte(body), 0o644); err != nil {
			t.Fatal(err)
		}
	}
	write("node_0.log", "uncorrupted\nnon-fatal: skip\nlevel=error msg=noisy\n")
	write("node_1.log", "panic: from-node-1\n")
	write("node_2.log", "[ERROR] sealed\ninitialized: false\n")
	exp, err := ExplainBundle(bundle, ExplainOptions{})
	if err != nil {
		t.Fatal(err)
	}
	var clues strings.Builder
	for _, c := range exp.LogClues {
		clues.WriteString(c.Line)
		clues.WriteByte('\n')
	}
	got := clues.String()
	if !strings.Contains(got, "panic: from-node-1") || !strings.Contains(got, "[ERROR] sealed") {
		t.Fatalf("clues:\n%s", got)
	}
	if strings.Contains(got, "uncorrupted") || strings.Contains(got, "non-fatal") || strings.Contains(got, "initialized: false") {
		t.Fatalf("harmless line became a clue:\n%s", got)
	}
	if level := strings.Index(got, "level=error"); level >= 0 && (strings.Index(got, "panic:") > level || strings.Index(got, "[ERROR]") > level) {
		t.Fatalf("level=error preceded a stronger clue:\n%s", got)
	}
}

func TestExplainFaultWindowProximity(t *testing.T) {
	const start = "2024-01-01T00:00:00Z"
	bundle := saveExplainBundle(t, 1, "window", replayFacts{
		Verdict:        "FAIL",
		CheckReason:    "all_nodes_ready",
		FailureSummary: "all_nodes_ready: 1/1 nodes not ready: node_0 (down)\n",
		HasNemesis:     true,
		Nemesis: []NemesisEvent{
			{TimestampNS: int64(10 * time.Second), Action: "kill_node", Targets: []string{"node_0"}},
		},
		Topology: []TopologyNode{{ID: "node_0", StartTime: start}},
	})
	body := strings.Join([]string{
		"2024-01-01T00:00:00Z level=warn boot noise",
		"2024-01-01T00:00:10Z level=warn during fault",
		"level=warn no timestamp",
		"",
	}, "\n")
	if err := os.WriteFile(filepath.Join(bundle, "node_0.log"), []byte(body), 0o644); err != nil {
		t.Fatal(err)
	}
	exp, err := ExplainBundle(bundle, ExplainOptions{})
	if err != nil {
		t.Fatal(err)
	}
	if len(exp.LogClues) < 2 {
		t.Fatalf("clues %+v", exp.LogClues)
	}
	if !strings.Contains(exp.LogClues[0].Line, "during fault") {
		t.Fatalf("first clue %q, want the line on the fault window", exp.LogClues[0].Line)
	}
	var got strings.Builder
	for _, c := range exp.LogClues {
		got.WriteString(c.Line)
		got.WriteByte('\n')
	}
	if strings.Contains(got.String(), "boot noise") {
		t.Fatalf("boot noise outranked the fault window:\n%s", got.String())
	}
	if !strings.Contains(got.String(), "no timestamp") {
		t.Fatalf("unparsed warning was dropped:\n%s", got.String())
	}
}

func TestExplainMissingHistory(t *testing.T) {
	dir := saveExplainBundle(t, 1, "lost", replayFacts{
		Verdict:        "LOST WRITE",
		CheckReason:    "set",
		FailureSummary: "key k: acknowledged \"v\" missing\n",
	})
	if _, err := os.Stat(filepath.Join(dir, "history.jsonl")); !os.IsNotExist(err) {
		t.Fatalf("history.jsonl err=%v, want absent", err)
	}
	exp, err := ExplainBundle(dir, ExplainOptions{NoLogs: true})
	if err != nil {
		t.Fatal(err)
	}
	text := mustText(t, exp)
	md := mustFormat(t, exp.FormatMarkdown)
	for _, out := range []string{text, md} {
		if !strings.Contains(out, "no operation history was recorded") {
			t.Fatalf("missing history note:\n%s", out)
		}
	}
	if strings.Contains(text, "(none)") {
		t.Fatalf("bare timeline:\n%s", text)
	}

	present := saveExplainBundle(t, 1, "kept", replayFacts{
		Verdict:    "PASS",
		HasHistory: true,
		History:    []history.OpRecord{{Op: history.OpPut, Key: "k", Value: "v", Status: history.StatusOK}},
	})
	exp, err = ExplainBundle(present, ExplainOptions{NoLogs: true})
	if err != nil {
		t.Fatal(err)
	}
	if strings.Contains(mustText(t, exp), "no operation history was recorded") {
		t.Fatal("present history was described as missing")
	}
}

func TestExplainReplayPOSIXQuotes(t *testing.T) {
	base := saveExplainBundle(t, 1, "quote", replayFacts{
		Verdict:    "PASS",
		HasHistory: true,
		History:    []history.OpRecord{{Op: history.OpPut, Key: "k", Value: "v", Status: history.StatusOK}},
	})
	parent := filepath.Dir(base)
	cases := []string{
		"my bundle",
		"cost$HOME",
		"a`id`b",
		"it's",
	}
	for _, name := range cases {
		t.Run(name, func(t *testing.T) {
			dest := filepath.Join(parent, name)
			if err := os.Rename(base, dest); err != nil {
				t.Fatal(err)
			}
			t.Cleanup(func() {
				if err := os.Rename(dest, base); err != nil && !os.IsNotExist(err) {
					t.Error(err)
				}
			})
			exp, err := ExplainBundle(dest, ExplainOptions{NoLogs: true})
			if err != nil {
				t.Fatal(err)
			}
			want := "fuss -replay-bundle " + shellSingleQuote(dest)
			if exp.ReplayCommand != want {
				t.Fatalf("replay %q, want %q", exp.ReplayCommand, want)
			}
			if strings.Contains(exp.ReplayCommand, "\"") {
				t.Fatalf("used Go quotes: %s", exp.ReplayCommand)
			}
		})
	}
}

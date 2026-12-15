package engine

import (
	"bytes"
	"encoding/json"
	"io"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"testing"

	"github.com/kriyanshii/fuss/history"
)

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
	if pass.ReplayCommand != "fuss -replay-bundle "+strconv.Quote(spaced) {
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

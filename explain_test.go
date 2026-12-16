package main

import (
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"io"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/kriyanshii/fuss/history"
	"github.com/kriyanshii/fuss/internal/engine"
)

func TestExplainNonlinearizableCLIFormats(t *testing.T) {
	dir := writeCLIBundle(t, cliBundle{
		verdict: "NONLINEARIZABLE",
		reason:  "nonlinearizable",
		seed:    6,
		target:  "liftbridge-partition",
		summary: "NONLINEARIZABLE key=k1\nfirst illegal: process=1 op=get key=k1 value=v3-9 target=127.0.0.1:1111 (node_9) call_ns=9350000000 return_ns=9520000000 status=ok\n",
		ops: []history.OpRecord{
			{Process: 3, Op: history.OpPut, Key: "k1", Value: "v3-25", Target: "127.0.0.1:2222", CallNS: 6_800_000_000, ReturnNS: 6_850_000_000, Status: history.StatusOK},
			{Process: 1, Op: history.OpGet, Key: "k1", Value: "v3-9", Target: "127.0.0.1:1111", CallNS: 9_350_000_000, ReturnNS: 9_520_000_000, Status: history.StatusOK},
		},
		events: []engine.NemesisEvent{{TimestampNS: 7_010_000_000, Action: "kill_node", Targets: []string{"node_1"}}},
		topology: []engine.TopologyNode{
			{I: 0, ID: "node_0", ClientProxyAddr: "127.0.0.1:2222"},
			{I: 2, ID: "node_2", ClientProxyAddr: "127.0.0.1:1111"},
		},
	})
	want := "After kill_node hit node_1 at 7.01s, a confirmed get on key k1 returned v3-9 from node_2 at 9.52s even though v3-25 had already been acknowledged at 6.85s."

	code, stdout, stderr := runExplainCapture(t, []string{dir})
	if code != 0 || stderr != "" || !strings.Contains(stdout, want) || !strings.Contains(stdout, "replay: fuss -replay-bundle "+dir) {
		t.Fatalf("text exit %d stderr %q\n%s", code, stderr, stdout)
	}
	code, stdout, stderr = runExplainCapture(t, []string{"--format", "md", dir})
	if code != 0 || stderr != "" || !strings.Contains(stdout, "# NONLINEARIZABLE") || !strings.Contains(stdout, want) || !strings.Contains(stdout, "## Timeline") || !strings.Contains(stdout, "## Replay") {
		t.Fatalf("md exit %d stderr %q\n%s", code, stderr, stdout)
	}
	code, stdout, stderr = runExplainCapture(t, []string{"--format", "json", dir})
	if code != 0 || stderr != "" {
		t.Fatalf("json exit %d stderr %q\n%s", code, stderr, stdout)
	}
	var doc engine.BundleExplanation
	if err := json.Unmarshal([]byte(stdout), &doc); err != nil {
		t.Fatalf("json: %v\n%s", err, stdout)
	}
	if doc.Verdict != "NONLINEARIZABLE" || doc.Explanation != want || doc.Seed != 6 || doc.ReplayCommand != "fuss -replay-bundle "+dir {
		t.Fatalf("json doc: %+v", doc)
	}
}

func TestExplainFailReadySetAndLegacy(t *testing.T) {
	ready := writeCLIBundle(t, cliBundle{
		verdict: "FAIL",
		reason:  "all_nodes_ready",
		seed:    1,
		target:  "demo",
		summary: "all_nodes_ready: 1/1 nodes not ready: node_0 (node process is not running)\n",
		events:  []engine.NemesisEvent{{TimestampNS: 2_000_000_000, Action: "kill_node", Targets: []string{"node_0"}}},
		logs:    map[string]string{"node_0.log": "listening\npanic: boom\npanic: boom\n"},
	})
	code, stdout, stderr := runExplainCapture(t, []string{ready})
	if code != 0 || stderr != "" || !strings.Contains(stdout, "nodes did not become ready") || !strings.Contains(stdout, "panic: boom") {
		t.Fatalf("ready exit %d stderr %q\n%s", code, stderr, stdout)
	}
	if strings.Count(stdout, "panic: boom") != 1 {
		t.Fatalf("panic line repeated:\n%s", stdout)
	}
	code, stdout, stderr = runExplainCapture(t, []string{"--no-logs", ready})
	if code != 0 || stderr != "" || strings.Contains(stdout, "panic:") || strings.Contains(stdout, "log clues:") {
		t.Fatalf("no-logs exit %d stderr %q\n%s", code, stderr, stdout)
	}

	setDir := writeCLIBundle(t, cliBundle{
		verdict: "FAIL",
		reason:  "set",
		seed:    2,
		target:  "set-target",
		summary: "LOST WRITE: key k1: acknowledged \"v3-25\" missing, read \"v0\"\n",
		ops: []history.OpRecord{
			{Process: 1, Op: history.OpPut, Key: "k1", Value: "v3-25", CallNS: 2_000_000_000, ReturnNS: 2_200_000_000, Status: history.StatusOK},
			{Process: 2, Op: history.OpGet, Key: "k1", Value: "v0", CallNS: 4_000_000_000, ReturnNS: 4_100_000_000, Status: history.StatusOK},
		},
		events: []engine.NemesisEvent{{TimestampNS: 3_000_000_000, Action: "power_cut", Targets: []string{"node_1"}}},
	})
	code, stdout, stderr = runExplainCapture(t, []string{"--format", "text", setDir})
	if code != 0 || stderr != "" || !strings.Contains(stdout, "returned v0") || !strings.Contains(stdout, "v3-25") || !strings.Contains(stdout, "[lost write]") {
		t.Fatalf("set exit %d stderr %q\n%s", code, stderr, stdout)
	}

	legacy := writeCLIBundle(t, cliBundle{
		verdict: "PASS",
		seed:    8,
		target:  "legacy",
		legacy:  true,
		ops:     []history.OpRecord{{Op: history.OpPut, Key: "k", Value: "v", Status: history.StatusOK}},
		events:  []engine.NemesisEvent{{TimestampNS: 1_500_000_000, Action: "power_cut", Targets: []string{"node_2"}}},
	})
	code, stdout, stderr = runExplainCapture(t, []string{legacy})
	if code != 0 || stderr != "" || !strings.Contains(stdout, "power_cut on node_2") {
		t.Fatalf("legacy exit %d stderr %q\n%s", code, stderr, stdout)
	}
}

func TestExplainKnownBugBanner(t *testing.T) {
	const (
		name  = "liftbridge-empty-state-panic"
		issue = "https://github.com/liftbridge-io/liftbridge/issues/569"
		want  = "known_bug: " + name + " (" + issue + ")"
		md    = "- **Known bug:** " + name + " (" + issue + ")"
	)
	dir := writeCLIBundle(t, cliBundle{
		verdict:       "FAIL",
		reason:        "all_nodes_ready",
		seed:          4,
		target:        "liftbridge",
		summary:       "all_nodes_ready: 1/1 nodes not ready: node_0\n",
		knownBug:      name,
		knownBugIssue: issue,
	})
	code, stdout, stderr := runExplainCapture(t, []string{dir})
	if code != 0 || stderr != "" || !strings.Contains(stdout, want) || !strings.Contains(stdout, "verdict: FAIL") {
		t.Fatalf("text exit %d stderr %q\n%s", code, stderr, stdout)
	}
	code, stdout, stderr = runExplainCapture(t, []string{"--format", "md", dir})
	if code != 0 || stderr != "" || !strings.Contains(stdout, md) || !strings.Contains(stdout, "- **Reason:** all_nodes_ready") {
		t.Fatalf("md exit %d stderr %q\n%s", code, stderr, stdout)
	}
	code, stdout, stderr = runExplainCapture(t, []string{"--format", "json", dir})
	if code != 0 || stderr != "" {
		t.Fatalf("json exit %d stderr %q\n%s", code, stderr, stdout)
	}
	var doc map[string]any
	if err := json.Unmarshal([]byte(stdout), &doc); err != nil {
		t.Fatalf("json: %v\n%s", err, stdout)
	}
	if doc["known_bug"] != name || doc["known_bug_issue"] != issue {
		t.Fatalf("json known bug %+v", doc)
	}

	legacy := writeCLIBundle(t, cliBundle{
		verdict: "FAIL",
		reason:  "all_nodes_ready",
		seed:    4,
		target:  "liftbridge",
		summary: "all_nodes_ready: 1/1 nodes not ready: node_0\n",
	})
	code, stdout, stderr = runExplainCapture(t, []string{legacy})
	if code != 0 || stderr != "" || strings.Contains(stdout, "known_bug:") {
		t.Fatalf("legacy text exit %d stderr %q\n%s", code, stderr, stdout)
	}
	code, stdout, stderr = runExplainCapture(t, []string{"--format", "md", legacy})
	if code != 0 || stderr != "" || strings.Contains(stdout, "Known bug:") {
		t.Fatalf("legacy md exit %d stderr %q\n%s", code, stderr, stdout)
	}
	code, stdout, stderr = runExplainCapture(t, []string{"--format", "json", legacy})
	if code != 0 || stderr != "" || strings.Contains(stdout, "known_bug") {
		t.Fatalf("legacy json exit %d stderr %q\n%s", code, stderr, stdout)
	}
}

func TestExplainCLIErrors(t *testing.T) {
	code, stdout, stderr := runExplainCapture(t, nil)
	if code != 2 || stdout != "" || !strings.Contains(stderr, "missing bundle directory") {
		t.Fatalf("missing arg exit %d stdout %q stderr %q", code, stdout, stderr)
	}
	code, stdout, stderr = runExplainCapture(t, []string{"-h"})
	if code != 0 || stdout != "" || !strings.Contains(stderr, "fuss explain") {
		t.Fatalf("help exit %d stdout %q stderr %q", code, stdout, stderr)
	}
	code, stdout, stderr = runExplainCapture(t, []string{"--help"})
	if code != 0 || stdout != "" || !strings.Contains(stderr, "usage: fuss explain") {
		t.Fatalf("long help exit %d stdout %q stderr %q", code, stdout, stderr)
	}
	code, stdout, stderr = runExplainCapture(t, []string{"--format", "yaml", "anywhere"})
	if code != 2 || stdout != "" || !strings.Contains(stderr, "unknown format") {
		t.Fatalf("format exit %d stdout %q stderr %q", code, stdout, stderr)
	}
	code, stdout, stderr = runExplainCapture(t, []string{"--max-ops", "0", "anywhere"})
	if code != 2 || stdout != "" || !strings.Contains(stderr, "max-ops") {
		t.Fatalf("max-ops exit %d stdout %q stderr %q", code, stdout, stderr)
	}
	code, stdout, stderr = runExplainCapture(t, []string{"--not-a-flag"})
	if code != 2 || stdout != "" || stderr == "" {
		t.Fatalf("bad flag exit %d stdout %q stderr %q", code, stdout, stderr)
	}
	dir := writeCLIBundle(t, cliBundle{verdict: "PASS", seed: 1, target: "demo"})
	code, stdout, stderr = runExplainCapture(t, []string{dir, "extra"})
	if code != 2 || stdout != "" || !strings.Contains(stderr, "unexpected argument") {
		t.Fatalf("extra exit %d stdout %q stderr %q", code, stdout, stderr)
	}
	code, stdout, stderr = runExplainCapture(t, []string{filepath.Join(t.TempDir(), "missing")})
	if code != 2 || stdout != "" || !strings.Contains(stderr, "fuss explain:") {
		t.Fatalf("missing dir exit %d stdout %q stderr %q", code, stdout, stderr)
	}
	broken := t.TempDir()
	if err := os.WriteFile(filepath.Join(broken, "bundle.json"), []byte("{"), 0o644); err != nil {
		t.Fatal(err)
	}
	code, stdout, stderr = runExplainCapture(t, []string{broken})
	if code != 2 || stdout != "" || !strings.Contains(stderr, "replay bundle") {
		t.Fatalf("corrupt exit %d stdout %q stderr %q", code, stdout, stderr)
	}
	tampered := writeCLIBundle(t, cliBundle{
		verdict:       "FAIL",
		seed:          1,
		target:        "demo",
		events:        []engine.NemesisEvent{{TimestampNS: 1, Action: "heal_all"}},
		tamperNemesis: true,
	})
	code, stdout, stderr = runExplainCapture(t, []string{tampered})
	if code != 2 || stdout != "" || !strings.Contains(stderr, "checksum") {
		t.Fatalf("checksum exit %d stdout %q stderr %q", code, stdout, stderr)
	}
}

func TestExplainFlagsAfterBundleDir(t *testing.T) {
	dir := writeCLIBundle(t, cliBundle{verdict: "PASS", seed: 1, target: "demo"})
	code, stdout, stderr := runExplainCapture(t, []string{dir, "--format", "json"})
	if code != 0 || stderr != "" {
		t.Fatalf("json after dir exit %d stderr %q\n%s", code, stderr, stdout)
	}
	var doc engine.BundleExplanation
	if err := json.Unmarshal([]byte(stdout), &doc); err != nil {
		t.Fatalf("json: %v\n%s", err, stdout)
	}
	if doc.Verdict != "PASS" || doc.Seed != 1 {
		t.Fatalf("json doc: %+v", doc)
	}
	code, stdout, stderr = runExplainCapture(t, []string{dir, "-format", "md"})
	if code != 0 || stderr != "" || !strings.Contains(stdout, "# PASS") {
		t.Fatalf("md after dir exit %d stderr %q\n%s", code, stderr, stdout)
	}
	code, stdout, stderr = runExplainCapture(t, []string{dir, "--no-logs"})
	if code != 0 || stderr != "" || strings.Contains(stdout, "log clues:") {
		t.Fatalf("no-logs after dir exit %d stderr %q\n%s", code, stderr, stdout)
	}
	code, stdout, stderr = runExplainCapture(t, []string{dir, "--max-ops", "1"})
	if code != 0 || stderr != "" || !strings.Contains(stdout, "verdict: PASS") {
		t.Fatalf("max-ops after dir exit %d stderr %q\n%s", code, stderr, stdout)
	}
	code, stdout, stderr = runExplainCapture(t, []string{dir, "--help"})
	if code != 0 || stdout != "" || !strings.Contains(stderr, "usage: fuss explain") {
		t.Fatalf("help after dir exit %d stdout %q stderr %q", code, stdout, stderr)
	}
	code, stdout, stderr = runExplainCapture(t, []string{"--", dir, "--format", "json"})
	if code != 2 || stdout != "" || !strings.Contains(stderr, "unexpected argument") {
		t.Fatalf("-- exit %d stdout %q stderr %q", code, stdout, stderr)
	}
}

func TestMainDispatchesExplain(t *testing.T) {
	oldArgs, oldExit, oldErr := os.Args, exitProcess, os.Stderr
	t.Cleanup(func() {
		os.Args, exitProcess, os.Stderr = oldArgs, oldExit, oldErr
	})
	r, w, err := os.Pipe()
	if err != nil {
		t.Fatal(err)
	}
	os.Stderr = w
	os.Args = []string{"fuss", "explain", "-h"}
	code := -1
	exitProcess = func(status int) { code = status }
	main()
	w.Close()
	os.Stderr = oldErr
	if _, err := io.Copy(io.Discard, r); err != nil {
		t.Fatal(err)
	}
	if code != 0 {
		t.Fatalf("explain -h via main exited %d", code)
	}

	os.Args = []string{"fuss", "-not-a-fuss-flag"}
	code = -1
	exitProcess = func(status int) { code = status }
	main()
	if code != 2 {
		t.Fatalf("unknown root flag exited %d, want 2", code)
	}
}

type cliBundle struct {
	verdict       string
	reason        string
	seed          int64
	target        string
	summary       string
	ops           []history.OpRecord
	events        []engine.NemesisEvent
	topology      []engine.TopologyNode
	logs          map[string]string
	legacy        bool
	tamperNemesis bool
	knownBug      string
	knownBugIssue string
}

func writeCLIBundle(t *testing.T, spec cliBundle) string {
	t.Helper()
	dir := t.TempDir()
	scenario := []byte("name: explain\n")
	if err := os.WriteFile(filepath.Join(dir, "scenario.yaml"), scenario, 0o644); err != nil {
		t.Fatal(err)
	}
	var nemesis []byte
	if spec.events != nil {
		body, err := json.MarshalIndent(spec.events, "", "  ")
		if err != nil {
			t.Fatal(err)
		}
		nemesis = append(body, '\n')
		if err := os.WriteFile(filepath.Join(dir, "nemesis_events.json"), nemesis, 0o644); err != nil {
			t.Fatal(err)
		}
	}
	if spec.ops != nil {
		body, err := history.WriteJSONL(spec.ops)
		if err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(filepath.Join(dir, "history.jsonl"), body, 0o644); err != nil {
			t.Fatal(err)
		}
	}
	if spec.summary != "" {
		if err := os.WriteFile(filepath.Join(dir, "summary.txt"), []byte(spec.summary), 0o644); err != nil {
			t.Fatal(err)
		}
	}
	for name, body := range spec.logs {
		if err := os.WriteFile(filepath.Join(dir, name), []byte(body), 0o644); err != nil {
			t.Fatal(err)
		}
	}
	doc := map[string]any{
		"format":          1,
		"verdict":         spec.verdict,
		"seed":            spec.seed,
		"scenario_sha256": fileSum(scenario),
		"target":          map[string]any{"name": spec.target, "binary": "bin", "checksum": "sha256:00"},
		"inputs":          map[string]any{"seed": spec.seed, "n": 1, "scenario": "scenario.yaml"},
	}
	if spec.reason != "" {
		doc["check_reason"] = spec.reason
	}
	if spec.knownBug != "" {
		doc["known_bug"] = spec.knownBug
		doc["known_bug_issue"] = spec.knownBugIssue
	}
	if len(spec.topology) > 0 {
		doc["evidence"] = map[string]any{"topology": spec.topology}
	}
	if spec.events != nil && !spec.legacy {
		doc["nemesis_events_sha256"] = fileSum(nemesis)
	}
	body, err := json.MarshalIndent(doc, "", "  ")
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(dir, "bundle.json"), append(body, '\n'), 0o644); err != nil {
		t.Fatal(err)
	}
	if spec.tamperNemesis {
		if err := os.WriteFile(filepath.Join(dir, "nemesis_events.json"), []byte("[]\n"), 0o644); err != nil {
			t.Fatal(err)
		}
	}
	return dir
}

func fileSum(body []byte) string {
	sum := sha256.Sum256(body)
	return "sha256:" + hex.EncodeToString(sum[:])
}

func runExplainCapture(t *testing.T, args []string) (code int, stdout, stderr string) {
	t.Helper()
	outR, outW, err := os.Pipe()
	if err != nil {
		t.Fatal(err)
	}
	errR, errW, err := os.Pipe()
	if err != nil {
		t.Fatal(err)
	}
	oldOut, oldErr := os.Stdout, os.Stderr
	os.Stdout, os.Stderr = outW, errW
	code = runExplain(args)
	outW.Close()
	errW.Close()
	os.Stdout, os.Stderr = oldOut, oldErr
	var outBuf, errBuf bytes.Buffer
	if _, err := io.Copy(&outBuf, outR); err != nil {
		t.Fatal(err)
	}
	if _, err := io.Copy(&errBuf, errR); err != nil {
		t.Fatal(err)
	}
	return code, outBuf.String(), errBuf.String()
}

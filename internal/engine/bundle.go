package engine

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"time"

	"github.com/kriyanshii/fuss/history"
)

// bundleCLI is set from main. saveDir writes one bundle after a single seed.
// failedDir writes one bundle per non-PASS seed, under seed-<seed>/.
// want, when set, is a saved bundle the run must reproduce.
type bundleCLI struct {
	saveDir   string
	failedDir string
	want      *replayBundle
	got       *replayFacts
	// pinNode is true when the scenario names fault.isolate.node.
	// A node_file scenario isolates whoever was leader, so the node index may change.
	pinNode bool
}

var bundleRun bundleCLI

// exportEDNPath is set from -export-edn. One seed writes a Jepsen history there.
var exportEDNPath string

// replayBundle is the portable record of one seeded run.
// format 1. scenario.yaml sits next to bundle.json.
type replayBundle struct {
	Format         int          `json:"format"`
	FussRevision   string       `json:"fuss_revision"`
	Target         bundleTarget `json:"target"`
	Seed           int64        `json:"seed"`
	Scenario       string       `json:"scenario"`
	ScenarioSHA256 string       `json:"scenario_sha256"`
	Inputs         bundleInputs `json:"inputs"`
	Ack            bundleAck    `json:"ack"`
	Cut            bundleCut    `json:"cut"`
	Read           bundleRead   `json:"read"`
	Verdict        string       `json:"verdict"`
	Minimized      bool         `json:"minimized,omitempty"`
	NoKill         bool         `json:"no_kill,omitempty"`
	CheckReason    string       `json:"check_reason,omitempty"`
}

type bundleTarget struct {
	Name     string `json:"name"`
	Binary   string `json:"binary"`
	Version  string `json:"version,omitempty"`
	Checksum string `json:"checksum"`
}

type bundleInputs struct {
	Seed     int64  `json:"seed"`
	N        int    `json:"n"`
	Scenario string `json:"scenario"`
}

type bundleAck struct {
	Line string `json:"line"`
	Key  string `json:"key,omitempty"`
}

type bundleCut struct {
	Target       string `json:"target"`
	Direction    string `json:"direction"`
	TriggerFired bool   `json:"trigger_fired"`
	LinksCut     int    `json:"links_cut"`
	LinksTotal   int    `json:"links_total"`
	CutTime      string `json:"cut_time,omitempty"`
	LeaderID     string `json:"leader_id,omitempty"`
	LeaderNode   string `json:"leader_node,omitempty"`
}

type bundleRead struct {
	Text     string `json:"text"`
	Key      string `json:"key,omitempty"`
	From     string `json:"from,omitempty"`
	OK       bool   `json:"ok"`
	Missing  bool   `json:"missing"`
	LeaderID string `json:"leader_id,omitempty"`
	Reason   string `json:"reason,omitempty"`
}

type replayFacts struct {
	Verdict        string
	Minimized      bool
	NoKill         bool
	CheckReason    string
	Ack            bundleAck
	Cut            bundleCut
	Read           bundleRead
	Version        string
	Checksum       string
	Nemesis        []NemesisEvent
	HasNemesis     bool
	History        []history.OpRecord
	HasHistory     bool
	PorcupineHTML  []byte
	FailureSummary string
	Properties     []PropertyOutcome
	// LogLines is the combined target.log, already split. writeTriage caps it.
	LogLines     []string
	LogTruncated bool
}

func fileSHA256(path string) (string, error) {
	f, err := os.Open(path)
	if err != nil {
		return "", err
	}
	defer f.Close()
	h := sha256.New()
	if _, err := io.Copy(h, f); err != nil {
		return "", err
	}
	return "sha256:" + hex.EncodeToString(h.Sum(nil)), nil
}

func fussRevision() string {
	cmd := exec.Command("git", "rev-parse", "HEAD")
	out, err := cmd.Output()
	if err != nil {
		return "unknown"
	}
	rev := strings.TrimSpace(string(out))
	dirty := exec.Command("git", "status", "--porcelain")
	if b, err := dirty.Output(); err == nil && len(bytes.TrimSpace(b)) > 0 {
		rev += "-dirty"
	}
	return rev
}

func probeVersion(bin string) string {
	for _, arg := range []string{"-version", "--version"} {
		ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		cmd := exec.CommandContext(ctx, bin, arg)
		out, err := cmd.Output()
		cancel()
		if err != nil {
			continue
		}
		line := strings.TrimSpace(string(out))
		if i := strings.IndexByte(line, '\n'); i >= 0 {
			line = strings.TrimSpace(line[:i])
		}
		if line != "" {
			return line
		}
	}
	return ""
}

func readAckLine(record string) bundleAck {
	for _, ln := range strings.Split(record, "\n") {
		ln = strings.TrimSpace(ln)
		if strings.HasPrefix(ln, "ack ") {
			return bundleAck{Line: ln, Key: strings.TrimSpace(strings.TrimPrefix(ln, "ack "))}
		}
	}
	return bundleAck{}
}

func parseReadLine(text string) bundleRead {
	r := bundleRead{Text: strings.TrimSpace(text)}
	if strings.Contains(r.Text, "after_cut=yes") &&
		(strings.HasPrefix(r.Text, "PASS ") || r.Text == "PASS" || strings.HasPrefix(r.Text, "LOST WRITE")) {
		r.OK = true
	}
	r.Missing = strings.Contains(r.Text, "value_missing=yes")
	r.From = lineField(r.Text, "read_from=")
	r.LeaderID = lineField(r.Text, "leader_id=")
	r.Key = lineField(r.Text, "key=")
	r.Reason = lineField(r.Text, "reason=")
	return r
}

// formatReplayRead is the labeled read line. status=ok means the query
// completed and was parsed. found is false when that query showed the key missing.
func formatReplayRead(r bundleRead) string {
	if !r.OK {
		return fmt.Sprintf("key=%s read_from=%s status=failed", r.Key, r.From)
	}
	found := "true"
	if r.Missing {
		found = "false"
	}
	return fmt.Sprintf("key=%s read_from=%s status=ok found=%s", r.Key, r.From, found)
}

func lineField(text, key string) string {
	i := strings.Index(text, key)
	if i < 0 {
		return ""
	}
	rest := text[i+len(key):]
	if j := strings.IndexAny(rest, " \n\t"); j >= 0 {
		rest = rest[:j]
	}
	return rest
}

func cutFromEvidence(ev map[string]any) bundleCut {
	if ev == nil {
		return bundleCut{}
	}
	c := bundleCut{
		LinksCut:   asInt(ev["links_cut"]),
		LinksTotal: asInt(ev["links_total"]),
	}
	c.Target, _ = ev["target"].(string)
	c.Direction, _ = ev["direction"].(string)
	c.TriggerFired, _ = ev["trigger_fired"].(bool)
	c.CutTime, _ = ev["cut_time"].(string)
	return c
}

func collectReplayFacts(result *adapterTrialResult, binaryPath string) replayFacts {
	ack := bundleAck{}
	if result != nil && result.dir != "" {
		b, _ := os.ReadFile(filepath.Join(result.dir, "runs.txt"))
		ack = readAckLine(string(b))
	}
	var cut bundleCut
	var read bundleRead
	var nemesis []NemesisEvent
	var hist []history.OpRecord
	var porcupineHTML []byte
	verdict, reason := "", ""
	hasNemesis := false
	hasHistory := false
	if result != nil {
		verdict, reason = result.verdict, result.reason
		cut = cutFromEvidence(result.isolate)
		if result.check != nil {
			if s, ok := result.check["out"].(string); ok {
				read = parseReadLine(s)
			}
		}
		if cut.LeaderID == "" {
			cut.LeaderID = read.LeaderID
		}
		// cut_target in the check line is the member the scenario observed as leader.
		cut.LeaderNode = lineField(read.Text, "cut_target=")
		nemesis = result.nemesis
		hasNemesis = result.nemesisRan
		hist = result.history
		hasHistory = result.hasHistory
		porcupineHTML = result.porcupineHTML
	}
	summary := ""
	if result != nil {
		summary = result.summary
	}
	sum, _ := fileSHA256(binaryPath)
	facts := replayFacts{
		Verdict:        verdict,
		CheckReason:    reason,
		Ack:            ack,
		Cut:            cut,
		Read:           read,
		Version:        probeVersion(binaryPath),
		Checksum:       sum,
		Nemesis:        nemesis,
		HasNemesis:     hasNemesis,
		History:        hist,
		HasHistory:     hasHistory,
		PorcupineHTML:  porcupineHTML,
		FailureSummary: summary,
	}
	if result != nil {
		facts.Properties = append([]PropertyOutcome(nil), result.properties...)
		if result.dir != "" {
			lines, trunc, err := readLogTail(filepath.Join(result.dir, "target.log"))
			if err == nil {
				facts.LogLines = lines
				facts.LogTruncated = trunc
			}
		}
	}
	return facts
}

// missingReplayAck is why a PASS or LOST WRITE bundle cannot be saved.
// The live verdict stays whatever the check printed. The save step is what
// fails, naming the key the read already reported.
func missingReplayAck(facts replayFacts) error {
	if facts.Verdict != "PASS" && facts.Verdict != "LOST WRITE" {
		return nil
	}
	if facts.Ack.Key != "" || facts.Read.Key == "" {
		return nil
	}
	return fmt.Errorf("cannot save replay bundle: missing acknowledgement for key %q", facts.Read.Key)
}

func writeReplayBundle(dir, scenarioPath, binaryPath, targetName string, seed int64, facts replayFacts) error {
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return err
	}
	src, err := os.ReadFile(scenarioPath)
	if err != nil {
		return fmt.Errorf("save bundle: scenario: %w", err)
	}
	scenarioCopy := filepath.Join(dir, "scenario.yaml")
	if err := os.WriteFile(scenarioCopy, src, 0o644); err != nil {
		return err
	}
	sum, err := fileSHA256(scenarioCopy)
	if err != nil {
		return err
	}
	b := replayBundle{
		Format:       1,
		FussRevision: fussRevision(),
		Target: bundleTarget{
			Name:     targetName,
			Binary:   filepath.Base(binaryPath),
			Version:  facts.Version,
			Checksum: facts.Checksum,
		},
		Seed:           seed,
		Scenario:       scenarioPath,
		ScenarioSHA256: sum,
		Inputs: bundleInputs{
			Seed:     seed,
			N:        1,
			Scenario: "scenario.yaml",
		},
		Ack:         facts.Ack,
		Cut:         facts.Cut,
		Read:        facts.Read,
		Verdict:     facts.Verdict,
		Minimized:   facts.Minimized,
		NoKill:      facts.NoKill,
		CheckReason: facts.CheckReason,
	}
	body, err := json.MarshalIndent(b, "", "  ")
	if err != nil {
		return err
	}
	body = append(body, '\n')
	if err := os.WriteFile(filepath.Join(dir, "bundle.json"), body, 0o644); err != nil {
		return err
	}
	if facts.HasNemesis {
		if err := writeNemesisEvents(dir, facts.Nemesis); err != nil {
			return err
		}
	}
	if facts.HasHistory {
		if err := writeHistoryFiles(dir, facts.History, facts.Nemesis); err != nil {
			return err
		}
	}
	if len(facts.PorcupineHTML) > 0 {
		if err := os.WriteFile(filepath.Join(dir, "porcupine.html"), facts.PorcupineHTML, 0o644); err != nil {
			return err
		}
	}
	if facts.FailureSummary != "" {
		body := facts.FailureSummary
		if !strings.HasSuffix(body, "\n") {
			body += "\n"
		}
		if err := os.WriteFile(filepath.Join(dir, "summary.txt"), []byte(body), 0o644); err != nil {
			return err
		}
	}
	if facts.Verdict != "" && facts.Verdict != "PASS" {
		if err := writeTriage(dir, scenarioPath, targetName, seed, facts); err != nil {
			return err
		}
	}
	return nil
}

// copyTrialLog adds the trial's combined stdout/stderr to a bundle directory.
func copyTrialLog(bundleDir, trialDir string) error {
	src := filepath.Join(trialDir, "target.log")
	in, err := os.Open(src)
	if err != nil {
		if os.IsNotExist(err) {
			return nil
		}
		return err
	}
	defer in.Close()
	out, err := os.Create(filepath.Join(bundleDir, "target.log"))
	if err != nil {
		return err
	}
	defer out.Close()
	_, err = io.Copy(out, in)
	return err
}

func writeHistoryFiles(dir string, ops []history.OpRecord, nemesis []NemesisEvent) error {
	body, err := history.WriteJSONL(ops)
	if err != nil {
		return err
	}
	if err := os.WriteFile(filepath.Join(dir, "history.jsonl"), body, 0o644); err != nil {
		return err
	}
	return os.WriteFile(filepath.Join(dir, "history.edn"), history.WriteEDN(ops, nemesisRecords(nemesis)), 0o644)
}

func writeEDNFile(path string, facts replayFacts) error {
	return os.WriteFile(path, history.WriteEDN(facts.History, nemesisRecords(facts.Nemesis)), 0o644)
}

func nemesisRecords(events []NemesisEvent) []history.NemesisRecord {
	out := make([]history.NemesisRecord, len(events))
	for i, e := range events {
		out[i] = history.NemesisRecord{
			TimestampNS: e.TimestampNS,
			Action:      e.Action,
			Targets:     e.Targets,
			Mode:        e.Mode,
			Direction:   e.Direction,
			Flow:        e.Flow,
			Details:     e.Details,
		}
	}
	return out
}

// writeNemesisEvents writes the trial's nemesis log. Timestamps are
// nanoseconds since the schedule started.
func writeNemesisEvents(dir string, events []NemesisEvent) error {
	if events == nil {
		events = []NemesisEvent{}
	}
	body, err := json.MarshalIndent(events, "", "  ")
	if err != nil {
		return err
	}
	body = append(body, '\n')
	return os.WriteFile(filepath.Join(dir, "nemesis_events.json"), body, 0o644)
}

func loadReplayBundle(dir string) (*replayBundle, error) {
	b, err := os.ReadFile(filepath.Join(dir, "bundle.json"))
	if err != nil {
		return nil, fmt.Errorf("replay bundle: %w", err)
	}
	var got replayBundle
	if err := json.Unmarshal(b, &got); err != nil {
		return nil, fmt.Errorf("replay bundle: %w", err)
	}
	if got.Format != 1 {
		return nil, fmt.Errorf("replay bundle: format %d is not supported", got.Format)
	}
	if _, err := os.Stat(filepath.Join(dir, "scenario.yaml")); err != nil {
		return nil, fmt.Errorf("replay bundle: scenario.yaml: %w", err)
	}
	return &got, nil
}

// replayMatches reports why a new run does not show the saved failure or pass.
// A lost-write bundle matches only when the new run recorded an acknowledgement,
// an applied partition, and a successful read that found the value missing.
// pinNode requires the same node index. Otherwise the scenario isolates the
// elected leader, and a different index still matches when that index was the leader.
func replayMatches(want *replayBundle, got replayFacts, pinNode bool) error {
	if want.Minimized {
		if got.Verdict != want.Verdict || got.CheckReason != want.CheckReason {
			return fmt.Errorf("verdict %s (%s), bundle %s (%s)", got.Verdict, got.CheckReason, want.Verdict, want.CheckReason)
		}
		return nil
	}
	var problems []string
	if got.Verdict != want.Verdict {
		problems = append(problems, fmt.Sprintf("verdict %s, bundle %s", got.Verdict, want.Verdict))
	}
	if got.Ack.Line == "" {
		problems = append(problems, "no write acknowledgement")
	} else if want.Ack.Line != "" && got.Ack.Line != want.Ack.Line {
		problems = append(problems, fmt.Sprintf("ack %q, bundle %q", got.Ack.Line, want.Ack.Line))
	}
	if !got.Cut.TriggerFired || got.Cut.LinksCut < 1 {
		problems = append(problems, "partition was not applied")
	} else if pinNode {
		if want.Cut.Target != "" && got.Cut.Target != want.Cut.Target {
			problems = append(problems, fmt.Sprintf("cut target %s, bundle %s", got.Cut.Target, want.Cut.Target))
		}
	} else if err := electedLeaderCut(got); err != nil {
		problems = append(problems, err.Error())
	}
	switch want.Verdict {
	case "LOST WRITE", "PASS":
		if !got.Read.OK {
			problems = append(problems, "read was not a successful read after the cut")
		}
		if got.Read.From == "" || !strings.HasPrefix(got.Read.From, "node_") || got.Read.From == got.Cut.Target {
			problems = append(problems, "read was not from a surviving leader")
		}
		if got.Ack.Key == "" || got.Read.Key == "" || got.Ack.Key != got.Read.Key {
			problems = append(problems, fmt.Sprintf("ack key %q, read key %q", got.Ack.Key, got.Read.Key))
		}
	}
	if want.Verdict == "LOST WRITE" && !got.Read.Missing {
		problems = append(problems, "read did not show the value missing")
	}
	if want.Verdict == "PASS" && got.Read.Missing {
		problems = append(problems, "read showed the value missing")
	}
	if len(problems) == 0 {
		return nil
	}
	return fmt.Errorf("%s", strings.Join(problems, "; "))
}

// electedLeaderCut checks that this run applied a two-way cut to the member
// it observed as leader before the cut.
func electedLeaderCut(got replayFacts) error {
	if got.Cut.Direction != "both" {
		return fmt.Errorf("cut direction %s, want both", got.Cut.Direction)
	}
	if got.Cut.LeaderNode == "" {
		return fmt.Errorf("leader before the cut was not recorded")
	}
	if got.Cut.Target != got.Cut.LeaderNode {
		return fmt.Errorf("cut %s, leader before the cut was %s", got.Cut.Target, got.Cut.LeaderNode)
	}
	return nil
}

func formatCutLine(saved string, cut bundleCut, pinNode bool) string {
	leaderID := cut.LeaderID
	if pinNode {
		line := fmt.Sprintf("cut: target=%s direction=%s links_cut=%d trigger_fired=%t",
			cut.Target, cut.Direction, cut.LinksCut, cut.TriggerFired)
		if leaderID != "" {
			line += " leader_id=" + leaderID
		}
		return line
	}
	line := fmt.Sprintf("cut: saved=%s replay=%s direction=%s links_cut=%d trigger_fired=%t",
		saved, cut.Target, cut.Direction, cut.LinksCut, cut.TriggerFired)
	if leaderID != "" {
		line += " leader_id=" + leaderID
	}
	return line
}

func printReplayReport(want *replayBundle, got *replayFacts, pinNode bool) {
	fmt.Printf("replay: seed=%d fuss_revision=%s target_version=%s target_checksum=%s\n",
		want.Seed, want.FussRevision, want.Target.Version, want.Target.Checksum)
	if got == nil {
		fmt.Println("ack:")
		fmt.Println("cut:")
		fmt.Println("read:")
		fmt.Println("verdict:")
		return
	}
	if got.Checksum != "" && got.Checksum != want.Target.Checksum {
		fmt.Printf("replay: this_target_checksum=%s\n", got.Checksum)
	}
	if got.Version != "" && got.Version != want.Target.Version {
		fmt.Printf("replay: this_target_version=%s\n", got.Version)
	}
	if want.Minimized {
		fmt.Printf("verdict: %s\n", got.Verdict)
		return
	}
	fmt.Printf("ack: key=%s\n", got.Ack.Key)
	cut := got.Cut
	if cut.LeaderID == "" {
		cut.LeaderID = got.Read.LeaderID
	}
	fmt.Println(formatCutLine(want.Cut.Target, cut, pinNode))
	fmt.Printf("read: %s\n", formatReplayRead(got.Read))
	if got.Verdict == "UNKNOWN" && got.Read.Reason != "" {
		fmt.Printf("verdict: UNKNOWN reason=%s\n", got.Read.Reason)
		return
	}
	fmt.Printf("verdict: %s\n", got.Verdict)
}

// openReplayBundle loads a directory written by -save-bundle or
// -save-failed-bundle and checks scenario.yaml against the saved checksum.
func openReplayBundle(dir string) (*replayBundle, error) {
	b, err := loadReplayBundle(dir)
	if err != nil {
		return nil, err
	}
	scenario := filepath.Join(dir, "scenario.yaml")
	sum, err := fileSHA256(scenario)
	if err != nil {
		return nil, err
	}
	if sum != b.ScenarioSHA256 {
		return nil, fmt.Errorf("scenario.yaml checksum %s, bundle says %s", sum, b.ScenarioSHA256)
	}
	return b, nil
}

func replaySavedBundle(dir, targetFlag string, json bool) int {
	b, err := openReplayBundle(dir)
	if err != nil {
		fatal(err)
	}
	scenario := filepath.Join(dir, "scenario.yaml")
	adapter, err := LoadYAMLTarget(scenario)
	if err != nil {
		fatal(err)
	}
	if b.Minimized && adapter.nemesisActive() {
		events, err := loadNemesisEvents(dir)
		if err != nil {
			fmt.Fprintln(os.Stderr, "fuss:", err)
			return exitSetup
		}
		adapter.replaySchedule = &events
	}
	jsonOut = json
	bundleRun.want = b
	bundleRun.got = nil
	bundleRun.pinNode = adapter.isolatePinsNode()
	return runAdapter(adapter, targetFlag, b.Seed, 1, !b.NoKill, "")
}

// shrinkableFaults is the event list ddmin may delete. The trailing recovery
// heal_all always runs after the window, so it is not a candidate fault.
func shrinkableFaults(events []NemesisEvent) []NemesisEvent {
	var out []NemesisEvent
	for _, ev := range events {
		if ev.Action == "heal_all" && strings.Contains(ev.Details, "recovery") {
			continue
		}
		out = append(out, ev)
	}
	return out
}

type shrinkObservation struct {
	facts         replayFacts
	dir           string
	unmountFailed bool
}

type shrinkReport struct {
	before int
	after  int
	trials int
	kept   []NemesisEvent
	out    string
}

type shrinkInput struct {
	out          string
	scenarioPath string
	binaryPath   string
	targetName   string
	seed         int64
	verdict      string
	faults       []NemesisEvent
	noKill       bool
}

func loadNemesisEvents(dir string) ([]NemesisEvent, error) {
	b, err := os.ReadFile(filepath.Join(dir, "nemesis_events.json"))
	if err != nil {
		return nil, fmt.Errorf("shrink bundle: nemesis_events.json: %w", err)
	}
	var events []NemesisEvent
	if err := json.Unmarshal(b, &events); err != nil {
		return nil, fmt.Errorf("shrink bundle: nemesis_events.json: %w", err)
	}
	return events, nil
}

func resolveShrinkOut(dir, out string) (string, error) {
	cleanDir := filepath.Clean(dir)
	if out == "" {
		out = cleanDir + "-shrunk"
	}
	absDir, err := filepath.Abs(cleanDir)
	if err != nil {
		return "", fmt.Errorf("shrink bundle: %w", err)
	}
	absOut, err := filepath.Abs(out)
	if err != nil {
		return "", fmt.Errorf("shrink bundle: %w", err)
	}
	if absOut == absDir {
		return "", fmt.Errorf("shrink bundle: -shrink-out %q cannot be the same directory as -shrink-bundle", out)
	}
	return out, nil
}

func shrinkSavedBundle(dir, out, targetFlag string, attempts int, json bool) int {
	if attempts < 1 {
		fatal(fmt.Errorf("-shrink-attempts must be at least 1"))
	}
	var err error
	out, err = resolveShrinkOut(dir, out)
	if err != nil {
		fatal(err)
	}
	dir = filepath.Clean(dir)
	b, err := openReplayBundle(dir)
	if err != nil {
		fatal(err)
	}
	if b.Verdict == "" || b.Verdict == "PASS" {
		fatal(fmt.Errorf("shrink bundle: verdict %q is not a failure", b.Verdict))
	}
	scenario := filepath.Join(dir, "scenario.yaml")
	adapter, err := LoadYAMLTarget(scenario)
	if err != nil {
		fatal(err)
	}
	var events []NemesisEvent
	if adapter.nemesisActive() || !b.Minimized {
		events, err = loadNemesisEvents(dir)
		if err != nil {
			fmt.Fprintln(os.Stderr, "fuss:", err)
			return exitSetup
		}
	}
	if err := adapter.checkCrashFSSupport(); err != nil {
		fmt.Fprintln(os.Stderr, "fuss:", err)
		return exitSetup
	}
	bin, source, err := adapter.ResolveBinary(targetFlag)
	if err != nil {
		fmt.Fprintln(os.Stderr, "fuss:", err)
		return exitSetup
	}
	fmt.Fprintf(os.Stderr, "fuss: %s = %s (from %s)\n", adapter.Name(), bin, source)
	jsonOut = json
	in := shrinkInput{
		out:          out,
		scenarioPath: scenario,
		binaryPath:   bin,
		targetName:   b.Target.Name,
		seed:         b.Seed,
		verdict:      b.Verdict,
		faults:       shrinkableFaults(events),
		noKill:       b.NoKill,
	}
	if in.targetName == "" {
		in.targetName = adapter.Name()
	}
	return withTrialSignals(func(ctx context.Context) int {
		rep, err := executeShrink(in, attempts, func(events []NemesisEvent) (string, shrinkObservation, error) {
			return adapter.runShrinkTrial(ctx, b.Seed, bin, !b.NoKill, events)
		})
		if err != nil {
			if ctx.Err() == nil {
				fmt.Fprintf(os.Stderr, "fuss: shrink: %s\n", err)
			}
			return exitFail
		}
		printShrinkReport(rep)
		return exitPass
	})
}

func autoShrinkTrial(ctx context.Context, y *YAMLAdapter, bin string, seed int64, result *adapterTrialResult, attempts int, doKill bool) (map[string]any, error) {
	out := filepath.Join(result.dir, "minimized")
	in := shrinkInput{
		out:          out,
		scenarioPath: y.path,
		binaryPath:   bin,
		targetName:   y.Name(),
		seed:         seed,
		verdict:      result.verdict,
		faults:       shrinkableFaults(result.nemesis),
		noKill:       !doKill,
	}
	rep, err := executeShrink(in, attempts, func(events []NemesisEvent) (string, shrinkObservation, error) {
		verdict, obs, err := y.runShrinkTrial(ctx, seed, bin, doKill, events)
		if obs.facts.CheckReason != result.reason {
			verdict = ""
		}
		return verdict, obs, err
	})
	if err != nil {
		return nil, err
	}
	quote := func(s string) string { return "'" + strings.ReplaceAll(s, "'", "'\\''") + "'" }
	return map[string]any{
		"seed":    seed,
		"bundle":  rep.out,
		"command": "fuss -replay-bundle " + quote(rep.out) + " -target " + quote(bin),
		"before":  rep.before,
		"after":   rep.after,
		"trials":  rep.trials,
	}, nil
}

func (y *YAMLAdapter) runShrinkTrial(ctx context.Context, seed int64, bin string, doKill bool, events []NemesisEvent) (string, shrinkObservation, error) {
	candidate := *y
	cp := append([]NemesisEvent(nil), events...)
	candidate.replaySchedule = &cp
	result, err := runAdapterTrialContext(ctx, &candidate, seed, bin, doKill)
	if err != nil {
		return "", shrinkObservation{}, err
	}
	return result.verdict, shrinkObservation{
		facts:         collectReplayFacts(result, bin),
		dir:           result.dir,
		unmountFailed: result.unmountFailed,
	}, nil
}

func executeShrink(in shrinkInput, attempts int, run func([]NemesisEvent) (string, shrinkObservation, error)) (shrinkReport, error) {
	kept, obs, trials, err := shrinkEvents(in.faults, attempts, in.verdict, run)
	defer dropShrinkDir(obs)
	if err != nil {
		return shrinkReport{}, err
	}
	obs.facts.Minimized = true
	obs.facts.NoKill = in.noKill
	if err := writeReplayBundle(in.out, in.scenarioPath, in.binaryPath, in.targetName, in.seed, obs.facts); err != nil {
		return shrinkReport{}, err
	}
	if obs.dir != "" {
		if err := copyTrialLog(in.out, obs.dir); err != nil {
			return shrinkReport{}, err
		}
	}
	return shrinkReport{before: len(in.faults), after: len(kept), trials: trials, kept: kept, out: in.out}, nil
}

func shrinkEvents(faults []NemesisEvent, attempts int, verdict string, run func([]NemesisEvent) (string, shrinkObservation, error)) ([]NemesisEvent, shrinkObservation, int, error) {
	ok, best, trials, err := shrinkTry(faults, attempts, verdict, run)
	if err != nil {
		dropShrinkDir(best)
		return nil, shrinkObservation{}, trials, err
	}
	if !ok {
		dropShrinkDir(best)
		return nil, shrinkObservation{}, trials, fmt.Errorf("original schedule did not reproduce %s in %d attempts", verdict, attempts)
	}
	current := append([]NemesisEvent(nil), faults...)
	gran := 2
	for len(current) >= 2 {
		parts := gran
		if parts > len(current) {
			parts = len(current)
		}
		chunks := splitFaults(current, parts)
		accepted := false
		for i := range chunks {
			ok, got, n, err := shrinkTry(concatExcept(chunks, i), attempts, verdict, run)
			trials += n
			if err != nil {
				dropShrinkDir(best)
				dropShrinkDir(got)
				return nil, shrinkObservation{}, trials, err
			}
			if !ok {
				dropShrinkDir(got)
				continue
			}
			dropShrinkDir(best)
			current = concatExcept(chunks, i)
			best = got
			if gran > 2 {
				gran--
			}
			accepted = true
			break
		}
		if accepted {
			continue
		}
		if parts >= len(current) {
			break
		}
		gran *= 2
	}
	if len(current) == 1 {
		ok, got, n, err := shrinkTry(nil, attempts, verdict, run)
		trials += n
		if err != nil {
			dropShrinkDir(best)
			dropShrinkDir(got)
			return nil, shrinkObservation{}, trials, err
		}
		if ok {
			dropShrinkDir(best)
			current = nil
			best = got
		} else {
			dropShrinkDir(got)
		}
	}
	return current, best, trials, nil
}

func shrinkTry(events []NemesisEvent, attempts int, verdict string, run func([]NemesisEvent) (string, shrinkObservation, error)) (bool, shrinkObservation, int, error) {
	var last shrinkObservation
	ran := 0
	var runErr error
	for i := 0; i < attempts; i++ {
		got, obs, err := run(append([]NemesisEvent(nil), events...))
		ran++
		if err != nil {
			dropShrinkDir(obs)
			if errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
				return false, last, ran, err
			}
			runErr = err
			continue
		}
		if got == verdict {
			dropShrinkDir(last)
			return true, obs, ran, nil
		}
		dropShrinkDir(last)
		last = obs
	}
	if runErr != nil && last.facts.Verdict == "" && last.dir == "" {
		return false, last, ran, runErr
	}
	return false, last, ran, nil
}

func dropShrinkDir(obs shrinkObservation) {
	if obs.dir != "" && !obs.unmountFailed {
		os.RemoveAll(obs.dir)
	}
}

func splitFaults(events []NemesisEvent, parts int) [][]NemesisEvent {
	if parts < 1 {
		parts = 1
	}
	if parts > len(events) {
		parts = len(events)
	}
	n := len(events)
	base := n / parts
	extra := n % parts
	out := make([][]NemesisEvent, 0, parts)
	i := 0
	for p := 0; p < parts; p++ {
		sz := base
		if p < extra {
			sz++
		}
		if sz == 0 {
			continue
		}
		out = append(out, events[i:i+sz])
		i += sz
	}
	return out
}

func concatExcept(chunks [][]NemesisEvent, skip int) []NemesisEvent {
	var out []NemesisEvent
	for i, chunk := range chunks {
		if i == skip {
			continue
		}
		out = append(out, chunk...)
	}
	return out
}

func printShrinkReport(rep shrinkReport) {
	say("shrunk %d faults -> %d faults in %d trials\n", rep.before, rep.after, rep.trials)
	lines := make([]string, len(rep.kept))
	for i, ev := range rep.kept {
		lines[i] = formatShrinkEvent(ev)
		say("  %s\n", lines[i])
	}
	say("wrote %s\n", rep.out)
	emit(map[string]any{
		"type":   "shrink",
		"before": rep.before,
		"after":  rep.after,
		"trials": rep.trials,
		"out":    rep.out,
		"events": lines,
	})
}

func formatShrinkEvent(ev NemesisEvent) string {
	return fmt.Sprintf("%s targets=%s mode=%s direction=%s flow=%s",
		ev.Action, strings.Join(ev.Targets, ","), ev.Mode, ev.Direction, ev.Flow)
}

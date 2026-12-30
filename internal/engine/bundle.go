package engine

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
	"time"

	"github.com/kriyanshii/fuss/history"
	"github.com/kriyanshii/fuss/pkg/elle"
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
	Format              int               `json:"format"`
	FussRevision        string            `json:"fuss_revision"`
	Target              bundleTarget      `json:"target"`
	RoleBinaries        map[string]string `json:"role_binaries,omitempty"`
	Seed                int64             `json:"seed"`
	Scenario            string            `json:"scenario"`
	ScenarioSHA256      string            `json:"scenario_sha256"`
	NemesisEventsSHA256 string            `json:"nemesis_events_sha256,omitempty"`
	Inputs              bundleInputs      `json:"inputs"`
	Ack                 bundleAck         `json:"ack"`
	Cut                 bundleCut         `json:"cut"`
	Read                bundleRead        `json:"read"`
	Verdict             string            `json:"verdict"`
	Minimized           bool              `json:"minimized,omitempty"`
	NoKill              bool              `json:"no_kill,omitempty"`
	CheckReason         string            `json:"check_reason,omitempty"`
	Label               string            `json:"label,omitempty"`
	ReproMatches        int               `json:"repro_matches,omitempty"`
	ReproAttempts       int               `json:"repro_attempts,omitempty"`
	KnownBug            string            `json:"known_bug,omitempty"`
	KnownBugIssue       string            `json:"known_bug_issue,omitempty"`
	Evidence            bundleEvidence    `json:"evidence,omitzero"`
	ListAppendAnomalies []string          `json:"list_append_anomalies,omitempty"`
}

// bundleEvidence is the topology snapshot saved with a trial. Empty on
// bundles written before proxy addresses were recorded.
type bundleEvidence struct {
	Topology []TopologyNode `json:"topology,omitempty"`
}

// TopologyNode is one node in evidence.topology. id is the same string used
// in log tails, nemesis targets, and op_excerpt node_id. Proxy addresses are
// omitted when that listener was not bound. Entries are appended for nodes
// that join and are kept after a node leaves, so an earlier op can still
// resolve.
type TopologyNode struct {
	I               int    `json:"i"`
	ID              string `json:"id,omitempty"`
	Role            string `json:"role,omitempty"`
	Sidecar         bool   `json:"sidecar,omitempty"`
	PID             int    `json:"pid"`
	Port            int    `json:"port"`
	DataDir         string `json:"data_dir"`
	StartTime       string `json:"start_time"`
	Ready           bool   `json:"ready"`
	Stop            string `json:"stop"`
	ExitStatus      *int   `json:"exit_status"`
	BackingDir      string `json:"backing_dir,omitempty"`
	ClientAddr      string `json:"client_addr,omitempty"`
	PeerAddr        string `json:"peer_addr,omitempty"`
	ClientProxyAddr string `json:"client_proxy_addr,omitempty"`
	PeerProxyAddr   string `json:"peer_proxy_addr,omitempty"`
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
	Verdict             string
	Minimized           bool
	NoKill              bool
	CheckReason         string
	Label               string
	KnownBug            string
	KnownBugIssue       string
	Ack                 bundleAck
	Cut                 bundleCut
	Read                bundleRead
	Version             string
	Checksum            string
	RoleBinaries        map[string]string
	Nemesis             []NemesisEvent
	HasNemesis          bool
	History             []history.OpRecord
	HasHistory          bool
	PorcupineHTML       []byte
	FailureSummary      string
	Properties          []PropertyOutcome
	Invariants          []InvariantResult
	Convergence         ConvergenceReport
	HasConvergence      bool
	ListAppend          ListAppendReport
	ListAppendHistory   []elle.Op
	HasListAppend       bool
	ListAppendAnomalies []string
	// LogLines is the combined target.log, already split. writeTriage caps it.
	LogLines     []string
	LogTruncated bool
	// LogUnreadable is set when target.log exists but could not be read.
	// The triage tail is then omitted.
	LogUnreadable bool
	// NodeLogs are node_<id>.log tails, sorted by id. When this is non-empty,
	// triage uses these instead of the combined target.log tail.
	NodeLogs []nodeLogTail
	// Topology is evidence.topology, captured before proxy teardown.
	Topology []TopologyNode
}

// nodeLogTail is one topology node's stdout and stderr.
type nodeLogTail struct {
	ID         int
	Name       string
	Lines      []string
	Truncated  bool
	Unreadable bool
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
	label := ""
	if result != nil {
		label = result.phase
	}
	facts := replayFacts{
		Verdict:        verdict,
		CheckReason:    reason,
		Label:          label,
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
		facts.Invariants = append([]InvariantResult(nil), result.invariants...)
		if result.convergence != nil {
			facts.Convergence = *result.convergence
			facts.HasConvergence = true
		}
		if result.listAppend != nil {
			facts.ListAppend = *result.listAppend
			facts.ListAppendHistory = append([]elle.Op(nil), result.listAppend.History...)
			facts.HasListAppend = true
			facts.ListAppendAnomalies = append([]string(nil), result.listAppend.Kinds...)
		}
		facts.Topology = append([]TopologyNode(nil), result.topology...)
		if len(result.roleBinaries) > 0 {
			facts.RoleBinaries = make(map[string]string, len(result.roleBinaries))
			for k, v := range result.roleBinaries {
				facts.RoleBinaries[k] = v
			}
		}
		if result.dir != "" {
			lines, trunc, err := readLogTail(filepath.Join(result.dir, "target.log"))
			switch {
			case err == nil:
				facts.LogLines = lines
				facts.LogTruncated = trunc
			case os.IsNotExist(err):
			default:
				facts.LogUnreadable = true
			}
			facts.NodeLogs = readNodeLogsFor(result.dir, result.topology)
		}
	}
	return facts
}

// readNodeLogsFor loads per-node log tails using topology node IDs when
// available (supporting both node_<id>.log and role-named <id>.log), falling
// back to readNodeLogs for legacy trials without topology metadata.
func readNodeLogsFor(dir string, nodes []TopologyNode) []nodeLogTail {
	if len(nodes) == 0 {
		return readNodeLogs(dir)
	}
	ordered := append([]TopologyNode(nil), nodes...)
	sort.Slice(ordered, func(i, j int) bool { return ordered[i].I < ordered[j].I })
	var out []nodeLogTail
	for _, n := range ordered {
		name := n.ID
		if name == "" {
			name = nodeName(n.I)
		}
		path := filepath.Join(dir, name+".log")
		if _, err := os.Stat(path); err != nil {
			if os.IsNotExist(err) {
				continue
			}
		}
		tail := nodeLogTail{ID: n.I, Name: name}
		lines, trunc, readErr := readLogTail(path)
		if readErr != nil {
			tail.Unreadable = true
		} else {
			tail.Lines = lines
			tail.Truncated = trunc
		}
		out = append(out, tail)
	}
	if len(out) == 0 {
		return readNodeLogs(dir)
	}
	return out
}

// readNodeLogs loads every node_<id>.log in the trial directory, sorted by id.
func readNodeLogs(dir string) []nodeLogTail {
	matches, err := filepath.Glob(filepath.Join(dir, "node_*.log"))
	if err != nil || len(matches) == 0 {
		return nil
	}
	ids := make([]int, 0, len(matches))
	for _, match := range matches {
		id, ok := nodeLogID(filepath.Base(match))
		if !ok {
			continue
		}
		ids = append(ids, id)
	}
	sort.Ints(ids)
	out := make([]nodeLogTail, 0, len(ids))
	for _, id := range ids {
		tail := nodeLogTail{ID: id}
		lines, trunc, readErr := readLogTail(filepath.Join(dir, fmt.Sprintf("node_%d.log", id)))
		if readErr != nil {
			tail.Unreadable = true
		} else {
			tail.Lines = lines
			tail.Truncated = trunc
		}
		out = append(out, tail)
	}
	return out
}

func nodeLogID(name string) (int, bool) {
	rest, ok := strings.CutPrefix(name, "node_")
	if !ok {
		return 0, false
	}
	rest, ok = strings.CutSuffix(rest, ".log")
	if !ok || rest == "" {
		return 0, false
	}
	id, err := strconv.Atoi(rest)
	if err != nil || id < 0 || strconv.Itoa(id) != rest {
		return 0, false
	}
	return id, true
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
	var nemesisSum string
	if facts.HasNemesis {
		if err := writeNemesisEvents(dir, facts.Nemesis); err != nil {
			return err
		}
		nemesisSum, err = fileSHA256(filepath.Join(dir, "nemesis_events.json"))
		if err != nil {
			return err
		}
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
		RoleBinaries:        facts.RoleBinaries,
		Seed:                seed,
		Scenario:            scenarioPath,
		ScenarioSHA256:      sum,
		NemesisEventsSHA256: nemesisSum,
		Inputs: bundleInputs{
			Seed:     seed,
			N:        1,
			Scenario: "scenario.yaml",
		},
		Ack:                 facts.Ack,
		Cut:                 facts.Cut,
		Read:                facts.Read,
		Verdict:             facts.Verdict,
		Minimized:           facts.Minimized,
		NoKill:              facts.NoKill,
		CheckReason:         facts.CheckReason,
		Label:               facts.Label,
		KnownBug:            facts.KnownBug,
		KnownBugIssue:       facts.KnownBugIssue,
		Evidence:            bundleEvidence{Topology: facts.Topology},
		ListAppendAnomalies: append([]string(nil), facts.ListAppendAnomalies...),
	}
	body, err := json.MarshalIndent(b, "", "  ")
	if err != nil {
		return err
	}
	body = append(body, '\n')
	if err := os.WriteFile(filepath.Join(dir, "bundle.json"), body, 0o644); err != nil {
		return err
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
	if len(facts.Invariants) > 0 {
		if err := writeInvariantsFile(dir, facts.Invariants); err != nil {
			return err
		}
	}
	if facts.HasConvergence {
		body, err := json.MarshalIndent(facts.Convergence, "", "  ")
		if err != nil {
			return err
		}
		body = append(body, '\n')
		if err := os.WriteFile(filepath.Join(dir, "convergence.json"), body, 0o644); err != nil {
			return err
		}
	}
	if err := writeListAppendBundle(dir, facts); err != nil {
		return err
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

// annotateBundleRepro records candidate-acceptance stability on bundle.json.
func annotateBundleRepro(dir string, matches, attempts int) error {
	if attempts <= 0 {
		return nil
	}
	meta, err := loadReplayBundle(dir)
	if err != nil {
		return err
	}
	meta.ReproMatches = matches
	meta.ReproAttempts = attempts
	body, err := json.MarshalIndent(meta, "", "  ")
	if err != nil {
		return err
	}
	body = append(body, '\n')
	return os.WriteFile(filepath.Join(dir, "bundle.json"), body, 0o644)
}

// copyTrialLog adds the trial's combined stdout/stderr and each node_<id>.log
// to a bundle directory.
func copyTrialLog(bundleDir, trialDir string) error {
	return copyTrialLogs(bundleDir, trialDir, nil)
}

// copyTrialLogs adds target.log, every node_<id>.log, and every <node.ID>.log
// named in nodes to a bundle directory.
func copyTrialLogs(bundleDir, trialDir string, nodes []TopologyNode) error {
	if err := copyNamedLog(bundleDir, trialDir, "target.log"); err != nil {
		return err
	}
	copied := map[string]bool{}
	for _, n := range nodes {
		if n.ID == "" {
			continue
		}
		name := n.ID + ".log"
		if copied[name] {
			continue
		}
		copied[name] = true
		if err := copyNamedLog(bundleDir, trialDir, name); err != nil {
			return err
		}
	}
	matches, err := filepath.Glob(filepath.Join(trialDir, "node_*.log"))
	if err != nil {
		return err
	}
	sort.Strings(matches)
	for _, src := range matches {
		name := filepath.Base(src)
		if copied[name] {
			continue
		}
		if _, ok := nodeLogID(name); !ok {
			continue
		}
		if err := copyFileTo(bundleDir, src, name); err != nil {
			return err
		}
	}
	return nil
}

func copyNamedLog(bundleDir, trialDir, name string) error {
	src := filepath.Join(trialDir, name)
	if _, err := os.Stat(src); err != nil {
		if os.IsNotExist(err) {
			return nil
		}
		return err
	}
	return copyFileTo(bundleDir, src, name)
}

func copyFileTo(bundleDir, src, name string) error {
	in, err := os.Open(src)
	if err != nil {
		return err
	}
	defer in.Close()
	out, err := os.Create(filepath.Join(bundleDir, name))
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
	if strings.TrimSpace(got.Verdict) == "" {
		return nil, fmt.Errorf("replay bundle: verdict %q is empty", got.Verdict)
	}
	if _, err := os.Stat(filepath.Join(dir, "scenario.yaml")); err != nil {
		return nil, fmt.Errorf("replay bundle: scenario.yaml: %w", err)
	}
	return &got, nil
}

// replayMatches reports why a new run does not show the saved failure or pass.
// A lost-write bundle matches only when the new run recorded an acknowledgement,
// an applied partition, and a successful read that found the value missing.
// An acknowledgement is required only when the saved bundle recorded one.
// A rules check can pass with an empty ack line. A fired cut is required only
// when the saved bundle recorded one. pinNode requires the same node index.
// Otherwise the scenario isolates the elected leader, and a different index
// still matches when that index was the leader.
func replayMatches(want *replayBundle, got replayFacts, pinNode bool) error {
	if want.Minimized || got.HasNemesis {
		if got.Verdict != want.Verdict {
			return fmt.Errorf("verdict %s (%s), bundle %s (%s)", got.Verdict, got.CheckReason, want.Verdict, want.CheckReason)
		}
		if reasonChecked(want) && got.CheckReason != want.CheckReason {
			return fmt.Errorf("verdict %s (%s), bundle %s (%s)", got.Verdict, got.CheckReason, want.Verdict, want.CheckReason)
		}
		if labelChecked(want) && got.Label != want.Label {
			return fmt.Errorf("label %s, bundle %s", got.Label, want.Label)
		}
		if want.Verdict == verdictReplicaDivergence && (!got.HasConvergence || got.Convergence.AgreeingGroups < 2) {
			return fmt.Errorf("replica divergence agreeing_groups %d, want >= 2", got.Convergence.AgreeingGroups)
		}
		if want.Verdict == verdictIsolationViolation && !overlappingAnomaly(want.ListAppendAnomalies, got.ListAppendAnomalies) {
			return fmt.Errorf("isolation violation anomalies %v, bundle %v", got.ListAppendAnomalies, want.ListAppendAnomalies)
		}
		return nil
	}
	var problems []string
	if got.Verdict != want.Verdict {
		problems = append(problems, fmt.Sprintf("verdict %s, bundle %s", got.Verdict, want.Verdict))
	}
	if want.Ack.Line != "" {
		if got.Ack.Line == "" {
			problems = append(problems, "no write acknowledgement")
		} else if got.Ack.Line != want.Ack.Line {
			problems = append(problems, fmt.Sprintf("ack %q, bundle %q", got.Ack.Line, want.Ack.Line))
		}
	}
	if want.Cut.TriggerFired {
		if !got.Cut.TriggerFired || got.Cut.LinksCut < 1 {
			problems = append(problems, "partition was not applied")
		} else if pinNode {
			if want.Cut.Target != "" && got.Cut.Target != want.Cut.Target {
				problems = append(problems, fmt.Sprintf("cut target %s, bundle %s", got.Cut.Target, want.Cut.Target))
			}
		} else if err := electedLeaderCut(got); err != nil {
			problems = append(problems, err.Error())
		}
	}
	// Partition read lines are evidence from an isolate trial. A rules check
	// or a workload without a cut records neither key, and matching that
	// bundle on the read line rejects a faithful replay.
	if want.Ack.Key != "" || want.Read.Key != "" {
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
	}
	if reasonChecked(want) && got.CheckReason != want.CheckReason {
		problems = append(problems, fmt.Sprintf("reason %s, bundle %s", got.CheckReason, want.CheckReason))
	}
	if labelChecked(want) && got.Label != want.Label {
		problems = append(problems, fmt.Sprintf("label %s, bundle %s", got.Label, want.Label))
	}
	if want.Verdict == verdictIsolationViolation && !overlappingAnomaly(want.ListAppendAnomalies, got.ListAppendAnomalies) {
		problems = append(problems, fmt.Sprintf("isolation violation anomalies %v, bundle %v", got.ListAppendAnomalies, want.ListAppendAnomalies))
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

func printReplayReport(w io.Writer, want *replayBundle, got *replayFacts, pinNode bool) {
	fmt.Fprintf(w, "replay: seed=%d fuss_revision=%s target_version=%s target_checksum=%s\n",
		want.Seed, want.FussRevision, want.Target.Version, want.Target.Checksum)
	if got == nil {
		fmt.Fprintln(w, "ack:")
		fmt.Fprintln(w, "cut:")
		fmt.Fprintln(w, "read:")
		fmt.Fprintln(w, "verdict:")
		return
	}
	if got.Checksum != "" && got.Checksum != want.Target.Checksum {
		fmt.Fprintf(w, "replay: this_target_checksum=%s\n", got.Checksum)
	}
	if len(want.RoleBinaries) > 0 && len(got.RoleBinaries) > 0 {
		roles := make([]string, 0, len(want.RoleBinaries))
		for r := range want.RoleBinaries {
			roles = append(roles, r)
		}
		sort.Strings(roles)
		for _, r := range roles {
			if cur := got.RoleBinaries[r]; cur != "" && cur != want.RoleBinaries[r] {
				fmt.Fprintf(w, "replay: this_role_checksum_%s=%s\n", r, cur)
			}
		}
	}
	if got.Version != "" && got.Version != want.Target.Version {
		fmt.Fprintf(w, "replay: this_target_version=%s\n", got.Version)
	}
	if want.Minimized || got.HasNemesis {
		fmt.Fprintf(w, "verdict: %s\n", got.Verdict)
		return
	}
	fmt.Fprintf(w, "ack: key=%s\n", got.Ack.Key)
	cut := got.Cut
	if cut.LeaderID == "" {
		cut.LeaderID = got.Read.LeaderID
	}
	fmt.Fprintln(w, formatCutLine(want.Cut.Target, cut, pinNode))
	fmt.Fprintf(w, "read: %s\n", formatReplayRead(got.Read))
	if got.Verdict == "UNKNOWN" && got.Read.Reason != "" {
		fmt.Fprintf(w, "verdict: UNKNOWN reason=%s\n", got.Read.Reason)
		return
	}
	fmt.Fprintf(w, "verdict: %s\n", got.Verdict)
}

// openReplayBundle loads a directory written by -save-bundle or
// -save-failed-bundle and verifies scenario.yaml, optional nemesis_events.json
// checksum, and optional history.jsonl syntax.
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
	if b.NemesisEventsSHA256 != "" {
		nsum, err := fileSHA256(filepath.Join(dir, "nemesis_events.json"))
		if err != nil {
			return nil, fmt.Errorf("replay bundle: nemesis_events.json: %w", err)
		}
		if nsum != b.NemesisEventsSHA256 {
			return nil, fmt.Errorf("replay bundle: nemesis_events.json checksum %s, bundle says %s", nsum, b.NemesisEventsSHA256)
		}
	}
	if err := validateBundleHistory(dir); err != nil {
		return nil, err
	}
	return b, nil
}

func validateBundleHistory(dir string) error {
	f, err := os.Open(filepath.Join(dir, "history.jsonl"))
	if err != nil {
		if os.IsNotExist(err) {
			return nil
		}
		return fmt.Errorf("replay bundle: history.jsonl: %w", err)
	}
	defer f.Close()
	if _, err := history.ReadJSONL(f); err != nil {
		return fmt.Errorf("replay bundle: history.jsonl: %w", err)
	}
	return nil
}

func replaySavedBundle(dir, targetFlag string, json bool, repeat int, strict bool, minMatches int) int {
	b, err := openReplayBundle(dir)
	if err != nil {
		fatal(err)
	}
	scenario := filepath.Join(dir, "scenario.yaml")
	adapter, err := LoadYAMLTarget(scenario)
	if err != nil {
		fatal(err)
	}
	if adapter.nemesisActive() {
		events, err := loadNemesisEvents(dir)
		if err != nil {
			fmt.Fprintf(os.Stderr, "fuss: replay bundle: %v\n", err)
			return exitSetup
		}
		adapter.replaySchedule = &events
	}
	jsonOut = json
	bundleRun.want = b
	bundleRun.got = nil
	bundleRun.pinNode = adapter.isolatePinsNode()
	if repeat > 1 {
		return replayBundleRepeated(adapter, b, targetFlag, repeat, strict, minMatches)
	}
	code := runAdapter(adapter, targetFlag, b.Seed, 1, !b.NoKill, "")
	if bundleRun.got == nil {
		return code
	}
	trust := classifyReplayTrust(b, []replayFacts{*bundleRun.got}, bundleRun.pinNode)
	trust.MinMatches = minMatches
	reportReplayTrust(trust)
	if code == exitSetup || code == exitControlBroken {
		return code
	}
	return replayTrustExit(trust, minMatches)
}

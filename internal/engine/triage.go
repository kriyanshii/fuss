package engine

import (
	"bytes"
	"encoding/json"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"unicode/utf8"

	"github.com/kriyanshii/fuss/history"
)

const (
	triageFormat      = 1
	triageMaxBytes    = 64 * 1024
	triageLogMaxBytes = 4 * 1024
	triageLogMaxLines = 200
	triageReasonMax   = 1024
)

// triageReplayCommand is run with the bundle directory as the working
// directory. A relative path still works after the bundle is downloaded.
const triageReplayCommand = "fuss -replay-bundle ."

// triageDoc is the on-disk triage.json document.
type triageDoc struct {
	Format               int               `json:"format"`
	Verdict              string            `json:"verdict"`
	Seed                 int64             `json:"seed"`
	Target               string            `json:"target"`
	ConfigPath           string            `json:"config_path"`
	ReplayCommand        string            `json:"replay_command"`
	FailedChecks         []triageCheck     `json:"failed_checks"`
	UnobservedSometimes  []triageSometimes `json:"unobserved_sometimes"`
	FaultWindow          []NemesisEvent    `json:"fault_window"`
	FaultWindowTruncated bool              `json:"fault_window_truncated"`
	OpExcerpt            []opExcerpt       `json:"op_excerpt"`
	OpExcerptTruncated   bool              `json:"op_excerpt_truncated"`
	LogTails             []triageLogTail   `json:"log_tails"`
	ReproHits            int               `json:"repro_hits,omitempty"`
	ReproAttempts        int               `json:"repro_attempts,omitempty"`
	ReproRate            string            `json:"repro_rate,omitempty"`
}

// opExcerpt is one history operation plus the node that owned its target.
// node_id is omitted when the target does not resolve to exactly one node.
type opExcerpt struct {
	history.OpRecord
	NodeID string `json:"node_id,omitempty"`
}

type triageCheck struct {
	Name   string `json:"name"`
	Kind   string `json:"kind"`
	Reason string `json:"reason"`
}

type triageSometimes struct {
	Name   string `json:"name"`
	Reason string `json:"reason"`
}

type triageLogTail struct {
	Source    string   `json:"source"`
	Node      string   `json:"node,omitempty"`
	Truncated bool     `json:"truncated"`
	Lines     []string `json:"lines"`
}

// writeTriage writes triage.json for a non-PASS bundle. summary.txt and
// nemesis_events.json are written by the caller and are left unchanged.
func writeTriage(dir, scenarioPath, targetName string, seed int64, facts replayFacts) error {
	doc := buildTriage(scenarioPath, targetName, seed, facts)
	if err := fitTriage(&doc); err != nil {
		return err
	}
	body, err := marshalTriage(doc)
	if err != nil {
		return err
	}
	return os.WriteFile(filepath.Join(dir, "triage.json"), body, 0o644)
}

func buildTriage(scenarioPath, targetName string, seed int64, facts replayFacts) triageDoc {
	failed, sometimes := triageChecks(facts)
	ops := []history.OpRecord{}
	if facts.HasHistory && len(facts.History) > 0 {
		ops = facts.History
	}
	excerpts := excerptOps(ops, facts.Topology)
	events := []NemesisEvent{}
	if facts.HasNemesis && len(facts.Nemesis) > 0 {
		events = facts.Nemesis
	}
	return triageDoc{
		Format:              triageFormat,
		Verdict:             facts.Verdict,
		Seed:                seed,
		Target:              targetName,
		ConfigPath:          scenarioPath,
		ReplayCommand:       triageReplayCommand,
		FailedChecks:        failed,
		UnobservedSometimes: sometimes,
		FaultWindow:         events,
		OpExcerpt:           excerpts,
		LogTails:            triageLogTails(facts),
	}
}

// triageLogTails is one bounded tail per topology node, sorted by id.
// A trial with no node logs keeps the combined target.log tail. A log that
// exists but cannot be read is omitted.
func triageLogTails(facts replayFacts) []triageLogTail {
	if len(facts.NodeLogs) > 0 {
		logs := append([]nodeLogTail(nil), facts.NodeLogs...)
		sort.Slice(logs, func(i, j int) bool { return logs[i].ID < logs[j].ID })
		tails := make([]triageLogTail, 0, len(logs))
		for _, n := range logs {
			if n.Unreadable {
				continue
			}
			lines, trunc := capLogLines(n.Lines)
			if n.Truncated {
				trunc = true
			}
			name := n.Name
			if name == "" {
				name = nodeName(n.ID)
			}
			tails = append(tails, triageLogTail{
				Source:    name + ".log",
				Node:      name,
				Truncated: trunc,
				Lines:     lines,
			})
		}
		return tails
	}
	if facts.LogUnreadable {
		return []triageLogTail{}
	}
	lines, trunc := capLogLines(facts.LogLines)
	if facts.LogTruncated {
		trunc = true
	}
	return []triageLogTail{{
		Source:    "target.log",
		Truncated: trunc,
		Lines:     lines,
	}}
}

// triageChecks splits property misses. failed_checks are the always and
// eventually misses that fail the trial, plus the verdict reason when no
// listed check already states it. Unobserved sometimes checks are separate
// because a miss on one seed does not fail that trial.
func triageChecks(facts replayFacts) ([]triageCheck, []triageSometimes) {
	failed := []triageCheck{}
	sometimes := []triageSometimes{}
	covered := map[string]struct{}{}
	sawTrialFailure := false
	for _, p := range facts.Properties {
		if p.Hit {
			continue
		}
		reason := boundBytes(p.Note, triageReasonMax)
		switch p.Kind {
		case "always", "eventually":
			if reason == "" {
				reason = "failed"
			}
			failed = append(failed, triageCheck{Name: p.Name, Kind: p.Kind, Reason: reason})
			covered[p.Name] = struct{}{}
			covered[reason] = struct{}{}
			sawTrialFailure = true
		case "sometimes":
			if reason == "" {
				reason = "not observed"
			}
			sometimes = append(sometimes, triageSometimes{Name: p.Name, Reason: reason})
		}
	}
	if facts.CheckReason != "" {
		reason := boundBytes(facts.CheckReason, triageReasonMax)
		if _, ok := covered[reason]; !ok {
			failed = append(failed, triageCheck{Name: reason, Kind: "verdict", Reason: reason})
			covered[reason] = struct{}{}
			sawTrialFailure = true
		}
	}
	if facts.HasListAppend {
		detail := listAppendMarkdown(facts.ListAppend.Proof, facts.ListAppend.NotModels)
		if detail != "" {
			failed = append(failed, triageCheck{
				Name:   "list_append",
				Kind:   "isolation",
				Reason: boundBytes(detail, triageReasonMax),
			})
			sawTrialFailure = true
		}
	}
	if !sawTrialFailure && facts.Verdict != "" {
		reason := facts.CheckReason
		if reason == "" {
			reason = facts.Verdict
		}
		failed = append(failed, triageCheck{
			Name:   facts.Verdict,
			Kind:   "verdict",
			Reason: boundBytes(reason, triageReasonMax),
		})
	}
	return failed, sometimes
}

func fitTriage(doc *triageDoc) error {
	for {
		body, err := marshalTriage(*doc)
		if err != nil {
			return err
		}
		if len(body) <= triageMaxBytes {
			return nil
		}
		opBytes := jsonSize(doc.OpExcerpt)
		evBytes := jsonSize(doc.FaultWindow)
		switch {
		case len(doc.OpExcerpt) > 0 && (len(doc.FaultWindow) == 0 || opBytes >= evBytes):
			n := len(doc.OpExcerpt) / 8
			if n < 1 {
				n = 1
			}
			doc.OpExcerpt = doc.OpExcerpt[n:]
			if doc.OpExcerpt == nil {
				doc.OpExcerpt = []opExcerpt{}
			}
			doc.OpExcerptTruncated = true
		case len(doc.FaultWindow) > 0:
			n := len(doc.FaultWindow) / 8
			if n < 1 {
				n = 1
			}
			doc.FaultWindow = doc.FaultWindow[n:]
			if doc.FaultWindow == nil {
				doc.FaultWindow = []NemesisEvent{}
			}
			doc.FaultWindowTruncated = true
		case shrinkLogTail(doc):
		case shrinkReasons(doc):
		default:
			return fmt.Errorf("triage.json exceeds %d bytes", triageMaxBytes)
		}
	}
}

// excerptOps resolves each target against evidence.topology once.
func excerptOps(ops []history.OpRecord, nodes []TopologyNode) []opExcerpt {
	out := make([]opExcerpt, len(ops))
	if len(ops) == 0 {
		return out
	}
	index := BuildAddrNodeIndex(nodes)
	for i, op := range ops {
		out[i] = opExcerpt{
			OpRecord: op,
			NodeID:   ResolveTargetNodeID(op.Target, index),
		}
	}
	return out
}

func shrinkLogTail(doc *triageDoc) bool {
	best := -1
	bestN := 0
	for i := range doc.LogTails {
		if n := len(doc.LogTails[i].Lines); n > bestN {
			best = i
			bestN = n
		}
	}
	if best < 0 {
		return false
	}
	lines := doc.LogTails[best].Lines
	n := len(lines) / 2
	if n < 1 {
		n = 1
	}
	doc.LogTails[best].Lines = lines[n:]
	if doc.LogTails[best].Lines == nil {
		doc.LogTails[best].Lines = []string{}
	}
	doc.LogTails[best].Truncated = true
	return true
}

func shrinkReasons(doc *triageDoc) bool {
	shrunk := false
	for i := range doc.FailedChecks {
		if len(doc.FailedChecks[i].Reason) > 64 {
			doc.FailedChecks[i].Reason = boundBytes(doc.FailedChecks[i].Reason, len(doc.FailedChecks[i].Reason)/2)
			shrunk = true
		}
	}
	for i := range doc.UnobservedSometimes {
		if len(doc.UnobservedSometimes[i].Reason) > 64 {
			doc.UnobservedSometimes[i].Reason = boundBytes(doc.UnobservedSometimes[i].Reason, len(doc.UnobservedSometimes[i].Reason)/2)
			shrunk = true
		}
	}
	return shrunk
}

// annotateTriageRepro records the final verification rate on an existing
// triage.json. A missing file is left alone so a PASS bundle stays without one.
func annotateTriageRepro(dir string, hits, attempts int) error {
	path := filepath.Join(dir, "triage.json")
	body, err := os.ReadFile(path)
	if err != nil {
		if os.IsNotExist(err) {
			return nil
		}
		return err
	}
	var doc triageDoc
	if err := json.Unmarshal(body, &doc); err != nil {
		return fmt.Errorf("triage.json: %w", err)
	}
	doc.ReproHits = hits
	doc.ReproAttempts = attempts
	doc.ReproRate = reproRate(hits, attempts)
	if err := fitTriage(&doc); err != nil {
		return err
	}
	out, err := marshalTriage(doc)
	if err != nil {
		return err
	}
	return os.WriteFile(path, out, 0o644)
}

// readTriageRepro returns the optional reproduction fields. A missing or
// unreadable triage.json, or one that omits the fields, reports attempts 0.
func readTriageRepro(dir string) (hits, attempts int, rate string) {
	body, err := os.ReadFile(filepath.Join(dir, "triage.json"))
	if err != nil {
		return 0, 0, ""
	}
	var doc triageDoc
	if err := json.Unmarshal(body, &doc); err != nil {
		return 0, 0, ""
	}
	return doc.ReproHits, doc.ReproAttempts, doc.ReproRate
}

func marshalTriage(doc triageDoc) ([]byte, error) {
	body, err := json.MarshalIndent(doc, "", "  ")
	if err != nil {
		return nil, err
	}
	return append(body, '\n'), nil
}

func jsonSize(v any) int {
	b, err := json.Marshal(v)
	if err != nil {
		return 0
	}
	return len(b)
}

// capLogLines keeps the trailing lines of a combined target log.
// The result is at most triageLogMaxLines lines and triageLogMaxBytes bytes.
func capLogLines(lines []string) ([]string, bool) {
	if len(lines) == 0 {
		return []string{}, false
	}
	truncated := false
	kept := make([]string, 0, min(len(lines), triageLogMaxLines))
	used := 0
	for i := len(lines) - 1; i >= 0; i-- {
		if len(kept) >= triageLogMaxLines {
			truncated = true
			break
		}
		room := triageLogMaxBytes - used
		if room <= 0 {
			truncated = true
			break
		}
		line := lines[i]
		if len(line) > room {
			kept = append(kept, suffixBytes(line, room))
			truncated = true
			break
		}
		kept = append(kept, line)
		used += len(line) + 1
	}
	if len(kept) < len(lines) {
		truncated = true
	}
	for i, j := 0, len(kept)-1; i < j; i, j = i+1, j-1 {
		kept[i], kept[j] = kept[j], kept[i]
	}
	return kept, truncated
}

// readLogTail reads the trailing bytes of target.log. A missing file is an
// empty tail. The byte window is what capLogLines then trims to whole lines.
func readLogTail(path string) ([]string, bool, error) {
	f, err := os.Open(path)
	if err != nil {
		if os.IsNotExist(err) {
			return []string{}, false, nil
		}
		return nil, false, err
	}
	defer f.Close()
	st, err := f.Stat()
	if err != nil {
		return nil, false, err
	}
	start := int64(0)
	cut := false
	if st.Size() > triageLogMaxBytes {
		start = st.Size() - triageLogMaxBytes
		cut = true
	}
	if _, err := f.Seek(start, io.SeekStart); err != nil {
		return nil, false, err
	}
	buf, err := io.ReadAll(io.LimitReader(f, triageLogMaxBytes))
	if err != nil {
		return nil, false, err
	}
	if cut {
		// A newline anywhere in the window, including the final byte, means
		// the first line is partial. Drop it. With no newline, the window
		// may begin on a continuation byte; skip those so the line is valid UTF-8.
		if i := bytes.IndexByte(buf, '\n'); i >= 0 {
			buf = buf[i+1:]
		} else {
			for len(buf) > 0 && !utf8.RuneStart(buf[0]) {
				buf = buf[1:]
			}
		}
	}
	text := string(buf)
	var lines []string
	if text != "" {
		lines = strings.Split(text, "\n")
		if strings.HasSuffix(text, "\n") && len(lines) > 0 {
			lines = lines[:len(lines)-1]
		}
	}
	kept, trunc := capLogLines(lines)
	if cut {
		trunc = true
	}
	return kept, trunc, nil
}

func boundBytes(s string, n int) string {
	if n < 0 {
		n = 0
	}
	if len(s) <= n {
		return s
	}
	for n > 0 && !utf8.RuneStart(s[n]) {
		n--
	}
	return s[:n]
}

func suffixBytes(s string, n int) string {
	if n <= 0 {
		return ""
	}
	if len(s) <= n {
		return s
	}
	s = s[len(s)-n:]
	for len(s) > 0 && !utf8.RuneStart(s[0]) {
		s = s[1:]
	}
	return s
}

package engine

import (
	"bufio"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math"
	"os"
	"path/filepath"
	"regexp"
	"sort"
	"strconv"
	"strings"

	"github.com/kriyanshii/fuss/history"
)

const (
	explainDefaultMaxOps = 4
	explainMaxLogClues   = 3
	explainMaxPerNode    = 2
	explainLogLineRunes  = 240
)

// ExplainOptions controls ExplainBundle. The zero value scans logs and keeps
// four preceding acknowledged writes.
type ExplainOptions struct {
	// MaxOps is how many preceding acknowledged writes on the failing key
	// appear in the timeline. Zero means 4. A negative value is an error.
	MaxOps int
	// NoLogs skips node and target log scanning.
	NoLogs bool
}

// ExplainEvent is one line in the minimal timeline. Time is schedule-relative
// seconds (the same clock as history.jsonl and nemesis_events.json). An empty
// Time is a trailing result with no timestamp, such as a readiness failure.
type ExplainEvent struct {
	TimeNS  int64  `json:"time_ns"`
	Time    string `json:"time,omitempty"`
	Kind    string `json:"kind"`
	Summary string `json:"summary"`
}

// ExplainLogClue is one high-signal log line. At most three clues are kept,
// and at most two of them come from the same node.
type ExplainLogClue struct {
	Node string `json:"node,omitempty"`
	File string `json:"file"`
	Line string `json:"line"`
}

// BundleExplanation is a plain-English reading of one saved bundle.
type BundleExplanation struct {
	Dir           string           `json:"dir"`
	Verdict       string           `json:"verdict"`
	CheckReason   string           `json:"check_reason,omitempty"`
	Target        string           `json:"target,omitempty"`
	Seed          int64            `json:"seed"`
	Explanation   string           `json:"explanation"`
	Timeline      []ExplainEvent   `json:"timeline"`
	LogClues      []ExplainLogClue `json:"log_clues"`
	ReplayCommand string           `json:"replay_command"`

	omitLogs bool
}

var (
	illegalRE   = regexp.MustCompile(`first illegal:\s*process=(\d+)\s+op=(\S+)\s+key=(\S*)\s+value=(.*?)\s+target=(.*?)\s+call_ns=(\d+)\s+return_ns=(\d+)\s+status=(\S+)`)
	nlKeyRE     = regexp.MustCompile(`NONLINEARIZABLE key=(\S+)`)
	setReasonRE = regexp.MustCompile(`key (\S+): acknowledged ("(?:[^"\\]|\\.)*") missing(?:, read ("(?:[^"\\]|\\.)*"))?`)
	nodeAnnotRE = regexp.MustCompile(`\s+\((node_\d+)\)\s*$`)
	nodeRefRE   = regexp.MustCompile(`node_\d+`)
	fatalRE     = regexp.MustCompile(`(?i)(?:^|[^a-z])fatal(?:[^a-z]|$)`)
)

// ExplainBundle reads a directory written by -save-bundle or
// -save-failed-bundle and explains the saved verdict. It uses the same
// bundle checks as replay: scenario checksum, optional nemesis_events_sha256
// (older bundles that omit it still load), history.jsonl syntax, and
// nemesis event validation.
func ExplainBundle(dir string, opts ExplainOptions) (*BundleExplanation, error) {
	if opts.MaxOps == 0 {
		opts.MaxOps = explainDefaultMaxOps
	}
	if opts.MaxOps < 1 {
		return nil, fmt.Errorf("explain: max-ops must be >= 1")
	}
	clean, err := cleanBundleDir(dir)
	if err != nil {
		return nil, err
	}
	b, err := openReplayBundle(clean)
	if err != nil {
		return nil, err
	}
	events, err := readExplainNemesis(clean, b.NemesisEventsSHA256)
	if err != nil {
		return nil, err
	}
	ops, err := readExplainHistory(clean)
	if err != nil {
		return nil, err
	}
	summary, err := readExplainSummary(clean)
	if err != nil {
		return nil, err
	}
	index := BuildAddrNodeIndex(b.Evidence.Topology)
	exp := &BundleExplanation{
		Dir:           clean,
		Verdict:       b.Verdict,
		CheckReason:   b.CheckReason,
		Target:        b.Target.Name,
		Seed:          b.Seed,
		ReplayCommand: replayCommand(clean),
		Timeline:      []ExplainEvent{},
		LogClues:      []ExplainLogClue{},
		omitLogs:      opts.NoLogs,
	}
	var focus string
	switch {
	case b.Verdict == "NONLINEARIZABLE" || (strings.Contains(summary, "NONLINEARIZABLE") && strings.Contains(summary, "first illegal:")):
		focus = fillNonlinearizable(exp, summary, ops, events, index, opts.MaxOps)
	case isSetFailure(b, summary):
		focus = fillSet(exp, summary, ops, events, index, opts.MaxOps)
	case isReadyFailure(b, summary):
		fillLiveness(exp, "all_nodes_ready", summary, events)
	case isEventuallyFailure(b, summary):
		fillLiveness(exp, "eventually_available", summary, events)
	case b.Verdict == "PASS":
		fillPass(exp, ops, events)
	default:
		fillGeneric(exp, summary, events)
	}
	if !opts.NoLogs {
		exp.LogClues = collectLogClues(clean, preferredNodes(focus, summary, events))
	}
	if exp.LogClues == nil {
		exp.LogClues = []ExplainLogClue{}
	}
	if exp.Timeline == nil {
		exp.Timeline = []ExplainEvent{}
	}
	return exp, nil
}

func cleanBundleDir(dir string) (string, error) {
	if strings.TrimSpace(dir) == "" {
		return "", fmt.Errorf("explain: missing bundle directory")
	}
	clean := filepath.Clean(dir)
	info, err := os.Stat(clean)
	if err != nil {
		return "", fmt.Errorf("explain: %s: %w", dir, err)
	}
	if !info.IsDir() {
		return "", fmt.Errorf("explain: %s is not a directory", dir)
	}
	return clean, nil
}

func readExplainNemesis(dir, checksum string) ([]NemesisEvent, error) {
	events, err := loadNemesisEvents(dir)
	if err == nil {
		return events, nil
	}
	if checksum == "" && errors.Is(err, os.ErrNotExist) {
		return nil, nil
	}
	return nil, err
}

func readExplainHistory(dir string) ([]history.OpRecord, error) {
	f, err := os.Open(filepath.Join(dir, "history.jsonl"))
	if err != nil {
		if os.IsNotExist(err) {
			return nil, nil
		}
		return nil, fmt.Errorf("explain: history.jsonl: %w", err)
	}
	defer f.Close()
	ops, err := history.ReadJSONL(f)
	if err != nil {
		return nil, fmt.Errorf("explain: history.jsonl: %w", err)
	}
	return ops, nil
}

func readExplainSummary(dir string) (string, error) {
	body, err := os.ReadFile(filepath.Join(dir, "summary.txt"))
	if err != nil {
		if os.IsNotExist(err) {
			return "", nil
		}
		return "", fmt.Errorf("explain: summary.txt: %w", err)
	}
	return string(body), nil
}

func replayCommand(dir string) string {
	if dir == "" || strings.ContainsAny(dir, " \t\n'\"\\$&;|<>*?[](){}") {
		return "fuss -replay-bundle " + strconv.Quote(dir)
	}
	return "fuss -replay-bundle " + dir
}

func fillNonlinearizable(exp *BundleExplanation, summary string, ops []history.OpRecord, events []NemesisEvent, index map[string]string, maxOps int) string {
	ill, ann, ok := parseIllegal(summary, ops)
	if !ok {
		exp.Explanation = explainUnparsedNonlinearizable(summary, latestFaultBefore(events, math.MaxInt64))
		exp.Timeline = faultTimeline(events, firstNonEmptyLine(summary))
		return ann
	}
	key := ill.Key
	if key == "" {
		if m := nlKeyRE.FindStringSubmatch(summary); m != nil {
			key = m[1]
			ill.Key = key
		}
	}
	node := ResolveTargetNodeID(ill.Target, index)
	if node == "" {
		node = ann
	}
	writes := precedingWrites(ops, key, ill, maxOps)
	var prev *history.OpRecord
	if len(writes) > 0 {
		last := writes[len(writes)-1]
		prev = &last
	}
	fault := latestFaultBefore(events, ill.CallNS)
	if fault == nil {
		fault = latestFaultBefore(events, ill.ReturnNS)
	}
	exp.Explanation = explainNonlinearizable(key, ill, node, prev, fault)
	exp.Timeline = safetyTimeline(writes, ill, "illegal", events, index, node)
	return node
}

func fillSet(exp *BundleExplanation, summary string, ops []history.OpRecord, events []NemesisEvent, index map[string]string, maxOps int) string {
	key, ackVal, readVal, absent, ok := parseSetReason(summary)
	if !ok {
		fillGeneric(exp, summary, events)
		if exp.Explanation == "" {
			exp.Explanation = "A set check failed: an acknowledged write was missing on read-back."
		}
		return ""
	}
	ack := latestAckWrite(ops, key, ackVal)
	var bad *history.OpRecord
	var badNode string
	if ack != nil {
		bad = findBadRead(ops, key, readVal, absent, ack.ReturnNS)
	}
	if bad != nil {
		badNode = ResolveTargetNodeID(bad.Target, index)
		writes := precedingWrites(ops, key, *bad, maxOps)
		if ack != nil && !writesContain(*ack, writes) {
			writes = append(writes, *ack)
			writes = trimWrites(writes, maxOps)
		}
		faultAt := bad.CallNS
		fault := latestFaultBefore(events, faultAt)
		exp.Explanation = explainSet(key, ackVal, readVal, absent, ack, badNode, fault)
		exp.Timeline = safetyTimeline(writes, *bad, "lost", events, index, badNode)
		return badNode
	}
	cutoff := history.OpRecord{Key: key, CallNS: math.MaxInt64, ReturnNS: math.MaxInt64}
	writes := precedingWrites(ops, key, cutoff, maxOps)
	if ack != nil && !writesContain(*ack, writes) {
		writes = append(writes, *ack)
		writes = trimWrites(writes, maxOps)
	}
	fault := latestFaultBefore(events, math.MaxInt64)
	exp.Explanation = explainSet(key, ackVal, readVal, absent, ack, "", fault)
	exp.Timeline = untunedSetTimeline(writes, events, index, setResultSummary(key, ackVal, readVal, absent))
	return ""
}

func fillLiveness(exp *BundleExplanation, kind, summary string, events []NemesisEvent) {
	faults := injectedFaults(events)
	exp.Explanation = explainLiveness(kind, summary, faults)
	exp.Timeline = faultTimeline(events, livenessDetail(kind, summary))
}

func fillPass(exp *BundleExplanation, ops []history.OpRecord, events []NemesisEvent) {
	acks := 0
	for _, op := range ops {
		if op.Status == history.StatusOK {
			acks++
		}
	}
	faults := injectedFaults(events)
	exp.Explanation = explainPass(acks, faults)
	exp.Timeline = faultEventsOnly(faults)
}

func fillGeneric(exp *BundleExplanation, summary string, events []NemesisEvent) {
	faults := injectedFaults(events)
	detail := firstNonEmptyLine(summary)
	if detail == "" {
		if exp.CheckReason != "" && exp.CheckReason != exp.Verdict {
			detail = fmt.Sprintf("Verdict %s (%s).", exp.Verdict, exp.CheckReason)
		} else {
			detail = fmt.Sprintf("Verdict %s.", exp.Verdict)
		}
	} else {
		detail = ensurePeriod(detail)
	}
	if len(faults) == 0 {
		exp.Explanation = detail
	} else {
		exp.Explanation = fmt.Sprintf("After %s, the trial ended as %s. %s", faultSentence(faults), exp.Verdict, detail)
	}
	exp.Timeline = faultTimeline(events, firstNonEmptyLine(summary))
	if len(exp.Timeline) == 0 && detail != "" {
		exp.Timeline = []ExplainEvent{{TimeNS: math.MaxInt64, Kind: "failure", Summary: detail}}
	}
}

func explainNonlinearizable(key string, ill history.OpRecord, node string, prev *history.OpRecord, fault *NemesisEvent) string {
	var b strings.Builder
	if fault != nil {
		fmt.Fprintf(&b, "After %s, a ", faultClause(*fault))
	} else {
		b.WriteString("A ")
	}
	if ill.Status == history.StatusOK {
		b.WriteString("confirmed ")
	}
	opName := ill.Op
	if opName == "" {
		opName = "operation"
	}
	if key == "" {
		key = ill.Key
	}
	fmt.Fprintf(&b, "%s on key %s returned %s", opName, shownValue(key), shownValue(ill.Value))
	if node != "" {
		fmt.Fprintf(&b, " from %s", node)
	}
	fmt.Fprintf(&b, " at %s", explainSecs(ill.ReturnNS))
	if prev != nil {
		fmt.Fprintf(&b, " even though %s had already been acknowledged at %s", shownValue(prev.Value), explainSecs(prev.ReturnNS))
	}
	b.WriteByte('.')
	if prev == nil {
		fmt.Fprintf(&b, " No earlier acknowledged write on %s was found.", shownValue(key))
	}
	return b.String()
}

func explainUnparsedNonlinearizable(summary string, fault *NemesisEvent) string {
	line := firstNonEmptyLine(summary)
	if line == "" {
		line = "The history was not linearizable, and the bundle did not name the first illegal operation."
	}
	line = ensurePeriod(line)
	if fault != nil {
		return fmt.Sprintf("After %s, the history was not linearizable. %s", faultClause(*fault), line)
	}
	if strings.Contains(line, "not linearizable") {
		return line
	}
	return "The history was not linearizable. " + line
}

func explainSet(key, ackVal, readVal string, absent bool, ack *history.OpRecord, node string, fault *NemesisEvent) string {
	readBit := fmt.Sprintf("a read of key %s did not show the acknowledged value", shownValue(key))
	switch {
	case absent:
		readBit = fmt.Sprintf("a read of key %s found the value missing", shownValue(key))
	case readVal != "" || ack != nil:
		if readVal != "" || !absent {
			shown := readVal
			readBit = fmt.Sprintf("a read of key %s returned %s", shownValue(key), shownValue(shown))
		}
	}
	if node != "" {
		readBit += " from " + node
	}
	ackBit := ""
	if ack != nil {
		ackBit = fmt.Sprintf(" even though %s had already been acknowledged at %s", shownValue(ack.Value), explainSecs(ack.ReturnNS))
	} else if ackVal != "" {
		ackBit = fmt.Sprintf(" even though %s had already been acknowledged", shownValue(ackVal))
	}
	if fault != nil {
		return fmt.Sprintf("After %s, %s%s.", faultClause(*fault), readBit, ackBit)
	}
	return capitalize(readBit) + ackBit + "."
}

func explainLiveness(kind, summary string, faults []NemesisEvent) string {
	detail := ensurePeriod(livenessDetail(kind, summary))
	if len(faults) == 0 {
		switch kind {
		case "all_nodes_ready":
			return "Nodes did not become ready. " + detail
		case "eventually_available":
			return "The cluster did not recover. " + detail
		default:
			return detail
		}
	}
	clause := faultSentence(faults)
	switch kind {
	case "all_nodes_ready":
		return fmt.Sprintf("After %s, nodes did not become ready. %s", clause, detail)
	case "eventually_available":
		return fmt.Sprintf("After %s, the cluster did not recover. %s", clause, detail)
	default:
		return fmt.Sprintf("After %s, the check failed. %s", clause, detail)
	}
}

func explainPass(acks int, faults []NemesisEvent) string {
	faultText := "no faults were injected"
	switch len(faults) {
	case 0:
	case 1:
		faultText = "1 fault was injected (" + shortFault(faults[0]) + ")"
	default:
		parts := make([]string, 0, len(faults))
		limit := faults
		more := ""
		if len(faults) > 4 {
			limit = faults[:3]
			more = fmt.Sprintf(", and %d more", len(faults)-3)
		}
		for _, f := range limit {
			parts = append(parts, shortFault(f))
		}
		faultText = fmt.Sprintf("%d faults were injected (%s%s)", len(faults), joinEnglish(parts), more)
	}
	return fmt.Sprintf("PASS: %d operations were acknowledged and %s.", acks, faultText)
}

func livenessDetail(kind, summary string) string {
	if line := firstNonEmptyLine(summary); line != "" {
		return line
	}
	switch kind {
	case "all_nodes_ready":
		return "all_nodes_ready failed"
	case "eventually_available":
		return "eventually_available failed"
	default:
		if kind == "" {
			return "the check failed"
		}
		return kind + " failed"
	}
}

func parseIllegal(summary string, ops []history.OpRecord) (history.OpRecord, string, bool) {
	m := illegalRE.FindStringSubmatch(summary)
	if m == nil {
		return history.OpRecord{}, "", false
	}
	process, err1 := strconv.Atoi(m[1])
	callNS, err2 := strconv.ParseInt(m[6], 10, 64)
	returnNS, err3 := strconv.ParseInt(m[7], 10, 64)
	if err1 != nil || err2 != nil || err3 != nil {
		return history.OpRecord{}, "", false
	}
	addr, ann := splitNodeAnnot(m[5])
	if found, ok := findOp(ops, process, m[2], m[3], callNS, returnNS); ok {
		return found, ann, true
	}
	return history.OpRecord{
		Process:  process,
		Op:       m[2],
		Key:      m[3],
		Value:    m[4],
		Target:   addr,
		CallNS:   callNS,
		ReturnNS: returnNS,
		Status:   m[8],
	}, ann, true
}

func parseSetReason(summary string) (key, ackVal, readVal string, absent, ok bool) {
	m := setReasonRE.FindStringSubmatch(summary)
	if m == nil {
		return "", "", "", false, false
	}
	ack, err := strconv.Unquote(m[2])
	if err != nil {
		return "", "", "", false, false
	}
	if m[3] == "" {
		return m[1], ack, "", true, true
	}
	read, err := strconv.Unquote(m[3])
	if err != nil {
		return "", "", "", false, false
	}
	return m[1], ack, read, false, true
}

func findOp(ops []history.OpRecord, process int, op, key string, callNS, returnNS int64) (history.OpRecord, bool) {
	for _, cand := range ops {
		if cand.Process == process && cand.Op == op && cand.Key == key && cand.CallNS == callNS && cand.ReturnNS == returnNS {
			return cand, true
		}
	}
	return history.OpRecord{}, false
}

func splitNodeAnnot(target string) (addr, node string) {
	target = strings.TrimSpace(target)
	if m := nodeAnnotRE.FindStringSubmatch(target); m != nil {
		return strings.TrimSpace(target[:len(target)-len(m[0])]), m[1]
	}
	return target, ""
}

func precedingWrites(ops []history.OpRecord, key string, ill history.OpRecord, maxOps int) []history.OpRecord {
	var writes []history.OpRecord
	for _, op := range ops {
		if op.Key != key || op.Status != history.StatusOK || !isAckWrite(op.Op) {
			continue
		}
		if sameOp(op, ill) {
			continue
		}
		if op.ReturnNS > ill.CallNS {
			continue
		}
		writes = append(writes, op)
	}
	return trimWrites(writes, maxOps)
}

func trimWrites(writes []history.OpRecord, maxOps int) []history.OpRecord {
	sort.SliceStable(writes, func(i, j int) bool {
		if writes[i].ReturnNS != writes[j].ReturnNS {
			return writes[i].ReturnNS < writes[j].ReturnNS
		}
		return writes[i].CallNS < writes[j].CallNS
	})
	if maxOps > 0 && len(writes) > maxOps {
		writes = writes[len(writes)-maxOps:]
	}
	return writes
}

func latestAckWrite(ops []history.OpRecord, key, value string) *history.OpRecord {
	var best *history.OpRecord
	for i := range ops {
		op := &ops[i]
		if op.Key != key || op.Status != history.StatusOK || !isAckWrite(op.Op) || op.Value != value {
			continue
		}
		if best == nil || op.ReturnNS >= best.ReturnNS {
			cp := *op
			best = &cp
		}
	}
	return best
}

func findBadRead(ops []history.OpRecord, key, readVal string, absent bool, ackReturn int64) *history.OpRecord {
	var best *history.OpRecord
	for i := range ops {
		op := &ops[i]
		if op.Key != key || op.Op != history.OpGet || op.Status != history.StatusOK {
			continue
		}
		if op.CallNS < ackReturn {
			continue
		}
		if absent {
			if op.Value != "" {
				continue
			}
		} else if op.Value != readVal {
			continue
		}
		if best == nil || op.ReturnNS >= best.ReturnNS {
			cp := *op
			best = &cp
		}
	}
	return best
}

func writesContain(op history.OpRecord, writes []history.OpRecord) bool {
	for _, w := range writes {
		if sameOp(w, op) {
			return true
		}
	}
	return false
}

func sameOp(a, b history.OpRecord) bool {
	return a.Process == b.Process && a.Op == b.Op && a.Key == b.Key && a.CallNS == b.CallNS && a.ReturnNS == b.ReturnNS
}

func isAckWrite(op string) bool {
	switch op {
	case history.OpPut, history.OpCas, history.OpVCas:
		return true
	default:
		return false
	}
}

func isSetFailure(b *replayBundle, summary string) bool {
	if b.Verdict == "LOST WRITE" {
		return true
	}
	reason := strings.ToLower(strings.TrimSpace(b.CheckReason))
	if reason == "lost_write" || reason == "set" || strings.Contains(reason, "acknowledged") {
		return true
	}
	return setReasonRE.MatchString(summary) || strings.Contains(summary, "LOST WRITE")
}

func isReadyFailure(b *replayBundle, summary string) bool {
	return b.CheckReason == "all_nodes_ready" || strings.Contains(summary, "all_nodes_ready")
}

func isEventuallyFailure(b *replayBundle, summary string) bool {
	if b.Verdict == "UNAVAILABLE" || b.CheckReason == "eventually_available" {
		return true
	}
	return strings.Contains(summary, "eventually_available") || strings.Contains(summary, "quiet streak")
}

func isInjectedFault(ev NemesisEvent) bool {
	return ev.Action != "" && ev.Action != "heal_all"
}

func injectedFaults(events []NemesisEvent) []NemesisEvent {
	var out []NemesisEvent
	for _, ev := range events {
		if isInjectedFault(ev) {
			out = append(out, ev)
		}
	}
	sort.SliceStable(out, func(i, j int) bool {
		return out[i].TimestampNS < out[j].TimestampNS
	})
	return out
}

func latestFaultBefore(events []NemesisEvent, ns int64) *NemesisEvent {
	var best *NemesisEvent
	for i := range events {
		ev := events[i]
		if !isInjectedFault(ev) || ev.TimestampNS > ns {
			continue
		}
		if best == nil || ev.TimestampNS >= best.TimestampNS {
			cp := ev
			best = &cp
		}
	}
	return best
}

func nemesisWindow(events []NemesisEvent, start, end int64) (in []NemesisEvent, prior *NemesisEvent) {
	if end < start {
		start, end = end, start
	}
	for i := range events {
		ev := events[i]
		if ev.TimestampNS >= start && ev.TimestampNS <= end {
			in = append(in, ev)
			continue
		}
		if ev.TimestampNS < start && isInjectedFault(ev) {
			if prior == nil || ev.TimestampNS >= prior.TimestampNS {
				cp := ev
				prior = &cp
			}
		}
	}
	return in, prior
}

func safetyTimeline(writes []history.OpRecord, ill history.OpRecord, kind string, events []NemesisEvent, index map[string]string, illNode string) []ExplainEvent {
	start := ill.CallNS
	if len(writes) > 0 {
		start = writes[0].CallNS
	}
	end := ill.ReturnNS
	in, prior := nemesisWindow(events, start, end)
	var tl []ExplainEvent
	if prior != nil {
		tl = append(tl, nemesisExplainEvent(*prior))
	}
	for _, op := range writes {
		tl = append(tl, opExplainEvent(op, "write", ResolveTargetNodeID(op.Target, index)))
	}
	for _, ev := range in {
		tl = append(tl, nemesisExplainEvent(ev))
	}
	if illNode == "" {
		illNode = ResolveTargetNodeID(ill.Target, index)
	}
	tl = append(tl, opExplainEvent(ill, kind, illNode))
	return sortEvents(dedupeTimeline(tl))
}

func untunedSetTimeline(writes []history.OpRecord, events []NemesisEvent, index map[string]string, result string) []ExplainEvent {
	var tl []ExplainEvent
	for _, op := range writes {
		tl = append(tl, opExplainEvent(op, "write", ResolveTargetNodeID(op.Target, index)))
	}
	for _, ev := range injectedFaults(events) {
		tl = append(tl, nemesisExplainEvent(ev))
	}
	tl = append(tl, ExplainEvent{TimeNS: math.MaxInt64, Kind: "lost", Summary: result})
	return sortEvents(dedupeTimeline(tl))
}

func faultTimeline(events []NemesisEvent, result string) []ExplainEvent {
	tl := faultEventsOnly(injectedFaults(events))
	if strings.TrimSpace(result) == "" {
		return tl
	}
	tl = append(tl, ExplainEvent{TimeNS: math.MaxInt64, Kind: "failure", Summary: strings.TrimSpace(result)})
	return tl
}

func faultEventsOnly(faults []NemesisEvent) []ExplainEvent {
	tl := make([]ExplainEvent, 0, len(faults))
	for _, ev := range faults {
		tl = append(tl, nemesisExplainEvent(ev))
	}
	return tl
}

func opExplainEvent(op history.OpRecord, kind, node string) ExplainEvent {
	return ExplainEvent{
		TimeNS:  op.ReturnNS,
		Time:    explainSecs(op.ReturnNS),
		Kind:    kind,
		Summary: opSummary(op, node),
	}
}

func nemesisExplainEvent(ev NemesisEvent) ExplainEvent {
	kind := "fault"
	if !isInjectedFault(ev) {
		kind = "nemesis"
	}
	return ExplainEvent{
		TimeNS:  ev.TimestampNS,
		Time:    explainSecs(ev.TimestampNS),
		Kind:    kind,
		Summary: faultSummary(ev),
	}
}

func opSummary(op history.OpRecord, node string) string {
	name := op.Op
	if name == "" {
		name = "op"
	}
	text := fmt.Sprintf("%s %s=%s %s", name, shownValue(op.Key), shownValue(op.Value), op.Status)
	if node != "" {
		text += " (" + node + ")"
	}
	return text
}

func faultSummary(ev NemesisEvent) string {
	var b strings.Builder
	b.WriteString(ev.Action)
	if len(ev.Targets) > 0 {
		b.WriteByte(' ')
		b.WriteString(strings.Join(ev.Targets, ","))
	}
	if ev.Mode != "" {
		b.WriteString(" mode=")
		b.WriteString(ev.Mode)
	}
	return b.String()
}

func setResultSummary(key, ackVal, readVal string, absent bool) string {
	switch {
	case absent:
		return fmt.Sprintf("read %s missing (acknowledged %s)", shownValue(key), shownValue(ackVal))
	case readVal != "":
		return fmt.Sprintf("read %s=%s (acknowledged %s)", shownValue(key), shownValue(readVal), shownValue(ackVal))
	default:
		return fmt.Sprintf("read %s lost acknowledged %s", shownValue(key), shownValue(ackVal))
	}
}

func sortEvents(in []ExplainEvent) []ExplainEvent {
	type wrap struct {
		e ExplainEvent
		i int
	}
	w := make([]wrap, len(in))
	for i, e := range in {
		w[i] = wrap{e, i}
	}
	sort.SliceStable(w, func(i, j int) bool {
		if w[i].e.TimeNS != w[j].e.TimeNS {
			return w[i].e.TimeNS < w[j].e.TimeNS
		}
		ri, rj := kindRank(w[i].e.Kind), kindRank(w[j].e.Kind)
		if ri != rj {
			return ri < rj
		}
		return w[i].i < w[j].i
	})
	out := make([]ExplainEvent, len(w))
	for i := range w {
		out[i] = w[i].e
	}
	return out
}

func kindRank(kind string) int {
	switch kind {
	case "write":
		return 0
	case "fault", "nemesis":
		return 1
	case "illegal", "lost":
		return 2
	default:
		return 3
	}
}

func dedupeTimeline(in []ExplainEvent) []ExplainEvent {
	seen := map[string]struct{}{}
	out := make([]ExplainEvent, 0, len(in))
	for _, ev := range in {
		k := ev.Kind + "\x00" + ev.Summary + "\x00" + strconv.FormatInt(ev.TimeNS, 10)
		if _, ok := seen[k]; ok {
			continue
		}
		seen[k] = struct{}{}
		out = append(out, ev)
	}
	return out
}

func faultClause(ev NemesisEvent) string {
	when := explainSecs(ev.TimestampNS)
	if len(ev.Targets) == 0 {
		return fmt.Sprintf("%s ran at %s", ev.Action, when)
	}
	return fmt.Sprintf("%s hit %s at %s", ev.Action, joinEnglish(ev.Targets), when)
}

func shortFault(ev NemesisEvent) string {
	if len(ev.Targets) == 0 {
		return ev.Action
	}
	return ev.Action + " on " + joinEnglish(ev.Targets)
}

func faultSentence(faults []NemesisEvent) string {
	if len(faults) == 0 {
		return ""
	}
	if len(faults) <= 4 {
		parts := make([]string, len(faults))
		for i, f := range faults {
			parts[i] = faultClause(f)
		}
		return joinEnglish(parts)
	}
	parts := make([]string, 3)
	for i := range parts {
		parts[i] = faultClause(faults[i])
	}
	return joinEnglish(parts) + fmt.Sprintf(", and %d more faults", len(faults)-3)
}

func joinEnglish(parts []string) string {
	switch len(parts) {
	case 0:
		return ""
	case 1:
		return parts[0]
	case 2:
		return parts[0] + " and " + parts[1]
	default:
		return strings.Join(parts[:len(parts)-1], ", ") + ", and " + parts[len(parts)-1]
	}
}

func explainSecs(ns int64) string {
	if ns < 0 {
		ns = 0
	}
	const unit = int64(10_000_000)
	const half = int64(5_000_000)
	if ns > math.MaxInt64-half {
		ns = math.MaxInt64 - half
	}
	hundredths := (ns + half) / unit
	return fmt.Sprintf("%d.%02ds", hundredths/100, hundredths%100)
}

func shownValue(v string) string {
	if v == "" || strings.ContainsAny(v, " \t\"") {
		return strconv.Quote(v)
	}
	return v
}

func ensurePeriod(s string) string {
	s = strings.TrimSpace(s)
	if s == "" {
		return s
	}
	switch s[len(s)-1] {
	case '.', '!', '?':
		return s
	default:
		return s + "."
	}
}

func firstNonEmptyLine(s string) string {
	for _, line := range strings.Split(s, "\n") {
		line = strings.TrimSpace(line)
		if line != "" {
			return line
		}
	}
	return ""
}

func capitalize(s string) string {
	if s == "" {
		return s
	}
	return strings.ToUpper(s[:1]) + s[1:]
}

func preferredNodes(focus, summary string, events []NemesisEvent) []string {
	var out []string
	seen := map[string]struct{}{}
	add := func(s string) {
		s = canonicalNodeRef(s)
		if s == "" {
			return
		}
		if _, ok := seen[s]; ok {
			return
		}
		seen[s] = struct{}{}
		out = append(out, s)
	}
	add(focus)
	for _, m := range nodeRefRE.FindAllString(summary, -1) {
		add(m)
	}
	for _, ev := range events {
		for _, t := range ev.Targets {
			add(t)
		}
	}
	return out
}

func canonicalNodeRef(s string) string {
	s = strings.TrimSpace(s)
	if nodeRefRE.FindString(s) == s {
		return s
	}
	if id, err := strconv.Atoi(s); err == nil && id >= 0 && strconv.Itoa(id) == s {
		return nodeName(id)
	}
	return ""
}

type explainSig struct {
	rank int
	idx  int
	line string
}

func collectLogClues(dir string, preferred []string) []ExplainLogClue {
	entries, err := os.ReadDir(dir)
	if err != nil {
		return []ExplainLogClue{}
	}
	prefIndex := map[string]int{}
	for i, n := range preferred {
		prefIndex[n] = i
	}
	type logFile struct {
		name string
		node string
		pref int
	}
	var files []logFile
	for _, ent := range entries {
		if ent.IsDir() {
			continue
		}
		name := ent.Name()
		if !strings.HasSuffix(name, ".log") {
			continue
		}
		node := ""
		pref := 2000
		if id, ok := nodeLogID(name); ok {
			node = nodeName(id)
			if p, ok := prefIndex[node]; ok {
				pref = p
			} else {
				pref = 100 + id
			}
		}
		files = append(files, logFile{name: name, node: node, pref: pref})
	}
	sort.Slice(files, func(i, j int) bool {
		if files[i].pref != files[j].pref {
			return files[i].pref < files[j].pref
		}
		return files[i].name < files[j].name
	})

	type clue struct {
		node, file, line string
		rank, idx, pref  int
	}
	var clues []clue
	seenLine := map[string]struct{}{}
	for _, f := range files {
		for _, hit := range scanLogSignals(filepath.Join(dir, f.name)) {
			if _, ok := seenLine[hit.line]; ok {
				continue
			}
			seenLine[hit.line] = struct{}{}
			clues = append(clues, clue{f.node, f.name, hit.line, hit.rank, hit.idx, f.pref})
		}
	}
	sort.SliceStable(clues, func(i, j int) bool {
		if clues[i].rank != clues[j].rank {
			return clues[i].rank < clues[j].rank
		}
		if clues[i].pref != clues[j].pref {
			return clues[i].pref < clues[j].pref
		}
		if clues[i].idx != clues[j].idx {
			return clues[i].idx < clues[j].idx
		}
		return clues[i].file < clues[j].file
	})
	perNode := map[string]int{}
	out := make([]ExplainLogClue, 0, explainMaxLogClues)
	for _, c := range clues {
		key := c.node
		if key == "" {
			key = c.file
		}
		if perNode[key] >= explainMaxPerNode {
			continue
		}
		if len(out) >= explainMaxLogClues {
			break
		}
		perNode[key]++
		out = append(out, ExplainLogClue{Node: c.node, File: c.file, Line: c.line})
	}
	return out
}

func scanLogSignals(path string) []explainSig {
	f, err := os.Open(path)
	if err != nil {
		return nil
	}
	defer f.Close()
	sc := bufio.NewScanner(f)
	sc.Buffer(make([]byte, 0, 64*1024), 1024*1024)
	var hits []explainSig
	perRank := map[int]int{}
	seen := map[string]struct{}{}
	idx := 0
	for sc.Scan() {
		idx++
		line := strings.TrimSpace(sc.Text())
		if line == "" {
			continue
		}
		rank := logSignalRank(line)
		if rank < 0 {
			continue
		}
		line = truncateLine(line, explainLogLineRunes)
		if _, ok := seen[line]; ok {
			continue
		}
		if perRank[rank] >= explainMaxPerNode {
			continue
		}
		seen[line] = struct{}{}
		perRank[rank]++
		hits = append(hits, explainSig{rank: rank, idx: idx, line: line})
	}
	sort.SliceStable(hits, func(i, j int) bool {
		if hits[i].rank != hits[j].rank {
			return hits[i].rank < hits[j].rank
		}
		return hits[i].idx < hits[j].idx
	})
	if len(hits) > explainMaxPerNode {
		hits = hits[:explainMaxPerNode]
	}
	return hits
}

func logSignalRank(line string) int {
	l := strings.ToLower(line)
	switch {
	case strings.Contains(l, "panic:"):
		return 0
	case fatalRE.MatchString(l):
		return 1
	case strings.Contains(l, "corrupt"):
		return 2
	case strings.Contains(l, "unrecognized name"):
		return 3
	case strings.Contains(l, "invalid subject"):
		return 4
	case strings.Contains(l, "remote error:"):
		return 5
	case strings.Contains(l, "level=error"):
		return 6
	default:
		return -1
	}
}

func truncateLine(s string, n int) string {
	r := []rune(s)
	if len(r) <= n {
		return s
	}
	if n < 1 {
		return ""
	}
	return string(r[:n-1]) + "…"
}

// FormatText writes a short plain-text explanation.
func (e BundleExplanation) FormatText(w io.Writer) error {
	var b strings.Builder
	fmt.Fprintf(&b, "verdict: %s\n", e.Verdict)
	fmt.Fprintf(&b, "seed: %d\n", e.Seed)
	if e.Target != "" {
		fmt.Fprintf(&b, "target: %s\n", e.Target)
	}
	if e.CheckReason != "" {
		fmt.Fprintf(&b, "reason: %s\n", e.CheckReason)
	}
	b.WriteByte('\n')
	b.WriteString(strings.TrimSpace(e.Explanation))
	b.WriteString("\n\ntimeline:\n")
	writeTextTimeline(&b, e.Timeline)
	if !e.omitLogs {
		b.WriteString("\nlog clues:\n")
		if len(e.LogClues) == 0 {
			b.WriteString("  (none)\n")
		} else {
			for _, c := range e.LogClues {
				if c.Node != "" {
					fmt.Fprintf(&b, "  %s %s: %s\n", c.Node, c.File, c.Line)
				} else {
					fmt.Fprintf(&b, "  %s: %s\n", c.File, c.Line)
				}
			}
		}
	}
	fmt.Fprintf(&b, "\nreplay: %s\n", e.ReplayCommand)
	_, err := io.WriteString(w, b.String())
	return err
}

func writeTextTimeline(b *strings.Builder, events []ExplainEvent) {
	if len(events) == 0 {
		b.WriteString("  (none)\n")
		return
	}
	for _, ev := range events {
		when := ev.Time
		if when == "" {
			when = "result"
		}
		fmt.Fprintf(b, "  %s  %s%s\n", when, ev.Summary, eventMark(ev.Kind))
	}
}

func eventMark(kind string) string {
	switch kind {
	case "illegal":
		return " [illegal]"
	case "lost":
		return " [lost write]"
	default:
		return ""
	}
}

// FormatMarkdown writes a short Markdown explanation.
func (e BundleExplanation) FormatMarkdown(w io.Writer) error {
	var b strings.Builder
	fmt.Fprintf(&b, "# %s\n\n", e.Verdict)
	fmt.Fprintf(&b, "- **Seed:** %d\n", e.Seed)
	if e.Target != "" {
		fmt.Fprintf(&b, "- **Target:** %s\n", e.Target)
	}
	if e.CheckReason != "" {
		fmt.Fprintf(&b, "- **Reason:** %s\n", e.CheckReason)
	}
	fmt.Fprintf(&b, "\n%s\n\n", strings.TrimSpace(e.Explanation))
	b.WriteString("## Timeline\n\n")
	if len(e.Timeline) == 0 {
		b.WriteString("(none)\n\n")
	} else {
		for _, ev := range e.Timeline {
			when := ev.Time
			if when == "" {
				when = "result"
			}
			fmt.Fprintf(&b, "- `%s` %s%s\n", when, ev.Summary, eventMarkMD(ev.Kind))
		}
		b.WriteByte('\n')
	}
	if !e.omitLogs {
		b.WriteString("## Log clues\n\n")
		if len(e.LogClues) == 0 {
			b.WriteString("(none)\n\n")
		} else {
			for _, c := range e.LogClues {
				where := "`" + c.File + "`"
				if c.Node != "" {
					where = c.Node + " " + where
				}
				fmt.Fprintf(&b, "- %s: `%s`\n", where, escapeTicks(c.Line))
			}
			b.WriteByte('\n')
		}
	}
	b.WriteString("## Replay\n\n```\n")
	b.WriteString(e.ReplayCommand)
	b.WriteString("\n```\n")
	_, err := io.WriteString(w, b.String())
	return err
}

func eventMarkMD(kind string) string {
	switch kind {
	case "illegal":
		return " **illegal**"
	case "lost":
		return " **lost write**"
	default:
		return ""
	}
}

func escapeTicks(s string) string {
	return strings.ReplaceAll(s, "`", "'")
}

// FormatJSON writes the explanation as indented JSON.
func (e BundleExplanation) FormatJSON(w io.Writer) error {
	if e.Timeline == nil {
		e.Timeline = []ExplainEvent{}
	}
	if e.LogClues == nil {
		e.LogClues = []ExplainLogClue{}
	}
	enc := json.NewEncoder(w)
	enc.SetEscapeHTML(false)
	enc.SetIndent("", "  ")
	return enc.Encode(e)
}

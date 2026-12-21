package engine

import (
	"bufio"
	"fmt"
	"os"
	"path/filepath"
	"regexp"
	"sort"
	"strings"
)

// TrialClass is the shared class of one trial. -junit-xml, the -json
// summary counts, and -strict-exit all call ClassifyTrial. Known-bug
// matching runs only after that, and only on ClassCorrectnessFail.
type TrialClass int

const (
	// ClassPass is a trial whose verdict is PASS.
	ClassPass TrialClass = iota
	// ClassCorrectnessFail is a confirmed bug or a post-fault recovery failure.
	// -junit-xml emits a <failure>. -strict-exit exits 1 when any trial has this class.
	ClassCorrectnessFail
	// ClassInconclusive means the engine could not decide.
	// -junit-xml emits an <error>. -strict-exit exits 4 when this is the only non-PASS class.
	ClassInconclusive
	// ClassKnownFail is a ClassCorrectnessFail that matched a known_bugs entry.
	// It is not a correctness failure and not inconclusive. -junit-xml emits
	// <skipped>. -auto-shrink skips it because correctnessFailure requires
	// ClassCorrectnessFail.
	ClassKnownFail
)

// knownBug is one validated known_bugs entry. Reason or Log is non-nil.
type knownBug struct {
	Name     string
	Issue    string
	Verdict  string
	Property string
	Reason   *regexp.Regexp
	Log      *regexp.Regexp
}

// knownBugMatch is the first known_bugs entry that matched a trial.
type knownBugMatch struct {
	Name  string
	Issue string
}

// knownBugLogLineMax is the longest log line log_regex will read.
// A longer line is skipped and scanning continues at the next line.
const knownBugLogLineMax = 1 << 20

// TrialFacts is the trial state ClassifyTrial reads.
type TrialFacts struct {
	Verdict string
	Reason  string
	// StartedReady is true when every node passed the initial ready check
	// before any fault.
	StartedReady bool
	// FaultsRan is true when a nemesis fault action actually fired. Skipped,
	// errored, and no-op events do not count.
	FaultsRan bool
	// FromInvariants is true when the trial result came from check.kind: invariants.
	// Built-in vacuous FAIL reasons (bank_no_transfers, no_acknowledged_writes,
	// pre-fault all_nodes_ready) do not downgrade an invariant failure.
	FromInvariants bool
}

// ClassifyTrial maps one trial onto ClassPass, ClassCorrectnessFail, or
// ClassInconclusive.
//
// A post-fault eventually_available miss is a correctness failure: the
// cluster started ready, a nemesis fault fired, and the quiet-window
// threshold was missed. The same UNAVAILABLE verdict without that recovery
// context is inconclusive. Post-fault all_nodes_ready is FAIL after a healthy
// start. all_nodes_ready before the cluster became ready, and a vacuous FAIL
// (bank_no_transfers, no_acknowledged_writes), are inconclusive.
func ClassifyTrial(f TrialFacts) TrialClass {
	if f.Verdict == "PASS" {
		return ClassPass
	}
	if vacuousOrPreFaultFailure(f) {
		return ClassInconclusive
	}
	if postFaultRecoveryFailure(f) {
		return ClassCorrectnessFail
	}
	switch f.Verdict {
	case "", "UNKNOWN", "UNAVAILABLE", "porcupine_timeout", verdictIsolationUnknown:
		return ClassInconclusive
	case "CONVERGENCE TIMEOUT":
		if f.Reason == "convergence_timeout_fail" {
			return ClassCorrectnessFail
		}
		return ClassInconclusive
	default:
		return ClassCorrectnessFail
	}
}

// vacuousOrPreFaultFailure is a FAIL that does not confirm a bug: the
// workload produced no evidence, or all_nodes_ready fired before the cluster
// passed its initial ready check.
func vacuousOrPreFaultFailure(f TrialFacts) bool {
	if f.Verdict != "FAIL" || f.FromInvariants {
		return false
	}
	switch f.Reason {
	case "bank_no_transfers", "no_acknowledged_writes":
		return true
	case "all_nodes_ready":
		return !f.StartedReady
	default:
		return false
	}
}

// postFaultRecoveryFailure is an eventually_available miss after a healthy
// start and a fault that actually fired. all_nodes_ready does not use this
// path: a post-fault miss is FAIL with StartedReady set, and a pre-fault
// miss is handled by vacuousOrPreFaultFailure.
func postFaultRecoveryFailure(f TrialFacts) bool {
	if !f.StartedReady || !f.FaultsRan {
		return false
	}
	return f.Verdict == "UNAVAILABLE" && f.Reason == "eventually_available"
}

// nemesisFaultsRan reports whether a fault action actually fired.
// Skipped, errored, and no-op events stay false, matching nemesisActionFired.
func nemesisFaultsRan(events []NemesisEvent, ran bool) bool {
	if !ran {
		return false
	}
	for _, ev := range events {
		if isFaultAction(ev.Action) && nemesisActionFired(ev) {
			return true
		}
	}
	return false
}

func factsFromResult(result *adapterTrialResult) TrialFacts {
	if result == nil {
		return TrialFacts{}
	}
	return TrialFacts{
		Verdict:        result.verdict,
		Reason:         result.reason,
		StartedReady:   result.startedReady,
		FaultsRan:      nemesisFaultsRan(result.nemesis, result.nemesisRan),
		FromInvariants: len(result.invariants) > 0,
	}
}

func trialFacts(tr junitTrial) TrialFacts {
	return TrialFacts{
		Verdict:        tr.Verdict,
		Reason:         tr.Reason,
		StartedReady:   tr.StartedReady,
		FaultsRan:      tr.FaultsRan,
		FromInvariants: tr.FromInvariants,
	}
}

// liveKnownBugs is the rule list for a live sweep. Replay, -no-known-bugs,
// a non-YAML adapter, and a scenario with no entries all return nil so the
// summary and JUnit stay identical to a run without known_bugs.
func liveKnownBugs(adapter Adapter, disabled, replay bool) []knownBug {
	if disabled || replay || adapter == nil {
		return nil
	}
	y, ok := adapter.(*YAMLAdapter)
	if !ok || len(y.knownBugs) == 0 {
		return nil
	}
	return y.knownBugs
}

// classifyKnown classifies one trial and, only when that class is
// ClassCorrectnessFail, applies known_bugs in declaration order.
// ClassPass and ClassInconclusive are never rewritten.
func classifyKnown(result *adapterTrialResult, rules []knownBug) (TrialClass, knownBugMatch) {
	class := ClassifyTrial(factsFromResult(result))
	if class != ClassCorrectnessFail || len(rules) == 0 || result == nil {
		return class, knownBugMatch{}
	}
	if match, ok := matchKnownBug(rules, result); ok {
		return ClassKnownFail, match
	}
	return class, knownBugMatch{}
}

// matchKnownBug returns the first rule whose every non-empty constraint
// matches. A rule with neither regex is ignored. For check.kind: invariants
// trials with failed always/eventually properties, every failed property must
// be matched by at least one rule so a known bug cannot silently mask a second
// novel invariant failure in the same trial.
func matchKnownBug(rules []knownBug, result *adapterTrialResult) (knownBugMatch, bool) {
	if result == nil {
		return knownBugMatch{}, false
	}
	if len(result.invariants) > 0 {
		if match, handled, ok := matchKnownBugInvariants(rules, result); handled {
			return match, ok
		}
	}
	detail := knownBugDetail(result)
	for i := range rules {
		if knownBugRuleMatches(&rules[i], result, detail) {
			return knownBugMatch{Name: rules[i].Name, Issue: rules[i].Issue}, true
		}
	}
	return knownBugMatch{}, false
}

func matchKnownBugInvariants(rules []knownBug, result *adapterTrialResult) (knownBugMatch, bool, bool) {
	var failed []PropertyOutcome
	for _, prop := range result.properties {
		if prop.Kind != "sometimes" && !prop.Hit {
			failed = append(failed, prop)
		}
	}
	if len(failed) == 0 {
		return knownBugMatch{}, false, false
	}
	bestIdx := -1
	for _, prop := range failed {
		invDetail := prop.Name
		if prop.Note != "" {
			invDetail += "\n" + prop.Note
		}
		matched := false
		for i := range rules {
			if knownBugRuleMatchesProperty(&rules[i], result, prop.Name, invDetail) {
				matched = true
				if bestIdx < 0 || i < bestIdx {
					bestIdx = i
				}
				break
			}
		}
		if !matched {
			return knownBugMatch{}, true, false
		}
	}
	if bestIdx < 0 {
		return knownBugMatch{}, true, false
	}
	return knownBugMatch{Name: rules[bestIdx].Name, Issue: rules[bestIdx].Issue}, true, true
}

func knownBugRuleMatchesProperty(rule *knownBug, result *adapterTrialResult, propName, propDetail string) bool {
	if rule == nil || (rule.Reason == nil && rule.Log == nil) {
		return false
	}
	if rule.Verdict != "" && result.verdict != rule.Verdict {
		return false
	}
	if rule.Property != "" && propName != rule.Property {
		return false
	}
	if rule.Reason != nil && !rule.Reason.MatchString(propDetail) {
		return false
	}
	if rule.Log != nil && !knownBugLogMatchFor(result.dir, result.topology, rule.Log) {
		return false
	}
	return true
}

func knownBugRuleMatches(rule *knownBug, result *adapterTrialResult, detail string) bool {
	if rule == nil || (rule.Reason == nil && rule.Log == nil) {
		return false
	}
	if rule.Verdict != "" && result.verdict != rule.Verdict {
		return false
	}
	if rule.Property != "" && !knownBugPropertyMatches(rule.Property, result) {
		return false
	}
	if rule.Reason != nil && !rule.Reason.MatchString(detail) {
		return false
	}
	if rule.Log != nil && !knownBugLogMatchFor(result.dir, result.topology, rule.Log) {
		return false
	}
	return true
}

// knownBugPropertyMatches is an exact match on the check reason or on a
// failed always/eventually property name.
func knownBugPropertyMatches(property string, result *adapterTrialResult) bool {
	if result.reason == property {
		return true
	}
	for _, prop := range result.properties {
		if prop.Name == property && !prop.Hit && prop.Kind != "sometimes" {
			return true
		}
	}
	return false
}

// knownBugDetail is the text reason_regex searches: the checker summary,
// the check reason, problem text, captured check values, and failed
// property names.
func knownBugDetail(result *adapterTrialResult) string {
	var b strings.Builder
	writeKnownBugDetail(&b, result.summary)
	writeKnownBugDetail(&b, result.reason)
	for _, p := range result.problems {
		if p != nil {
			writeKnownBugDetail(&b, p.Error())
		}
	}
	if len(result.check) > 0 {
		keys := make([]string, 0, len(result.check))
		for k := range result.check {
			keys = append(keys, k)
		}
		sort.Strings(keys)
		for _, k := range keys {
			writeKnownBugDetail(&b, fmt.Sprint(result.check[k]))
		}
	}
	for _, prop := range result.properties {
		if prop.Hit || prop.Kind == "sometimes" {
			continue
		}
		writeKnownBugDetail(&b, prop.Name)
	}
	return b.String()
}

func writeKnownBugDetail(b *strings.Builder, s string) {
	if s == "" {
		return
	}
	b.WriteString(s)
	if !strings.HasSuffix(s, "\n") {
		b.WriteByte('\n')
	}
}

// knownBugLogMatch reports whether re matches a line of a node log or a
// coordinator log. Lines longer than knownBugLogLineMax are skipped.
func knownBugLogMatch(dir string, re *regexp.Regexp) bool {
	return knownBugLogMatchFor(dir, nil, re)
}

func knownBugLogMatchFor(dir string, nodes []TopologyNode, re *regexp.Regexp) bool {
	if re == nil {
		return false
	}
	for _, path := range knownBugLogFilesFor(dir, nodes) {
		if knownBugFileMatch(path, re) {
			return true
		}
	}
	return false
}

// knownBugLogFiles is node_<id>.log in the trial directory, sorted by id,
// then coordinator.log and coordinator/coordinator.log when those files exist.
// target.log is not scanned.
func knownBugLogFiles(dir string) []string {
	return knownBugLogFilesFor(dir, nil)
}

func knownBugLogFilesFor(dir string, topoNodes []TopologyNode) []string {
	if dir == "" {
		return nil
	}
	seen := map[string]bool{}
	var out []string
	if len(topoNodes) > 0 {
		ordered := append([]TopologyNode(nil), topoNodes...)
		sort.Slice(ordered, func(i, j int) bool { return ordered[i].I < ordered[j].I })
		for _, n := range ordered {
			if n.ID == "" {
				continue
			}
			p := filepath.Join(dir, n.ID+".log")
			st, err := os.Stat(p)
			if err != nil || st.IsDir() {
				continue
			}
			if !seen[p] {
				seen[p] = true
				out = append(out, p)
			}
		}
	}
	matches, err := filepath.Glob(filepath.Join(dir, "node_*.log"))
	if err != nil {
		matches = nil
	}
	nodes := make([]string, 0, len(matches))
	for _, p := range matches {
		if seen[p] {
			continue
		}
		if _, ok := nodeLogID(filepath.Base(p)); ok {
			nodes = append(nodes, p)
		}
	}
	sort.Slice(nodes, func(i, j int) bool {
		idi, _ := nodeLogID(filepath.Base(nodes[i]))
		idj, _ := nodeLogID(filepath.Base(nodes[j]))
		if idi != idj {
			return idi < idj
		}
		return nodes[i] < nodes[j]
	})
	out = append(out, nodes...)
	for _, rel := range []string{"coordinator.log", filepath.Join("coordinator", "coordinator.log")} {
		p := filepath.Join(dir, rel)
		st, err := os.Stat(p)
		if err != nil || st.IsDir() {
			continue
		}
		if !seen[p] {
			seen[p] = true
			out = append(out, p)
		}
	}
	return out
}

func knownBugFileMatch(path string, re *regexp.Regexp) bool {
	f, err := os.Open(path)
	if err != nil {
		return false
	}
	defer f.Close()
	r := bufio.NewReaderSize(f, 64*1024)
	for {
		raw, tooLong, readErr := readLogLine(r, knownBugLogLineMax)
		if !tooLong && raw != "" && re.MatchString(raw) {
			return true
		}
		if readErr != nil {
			return false
		}
	}
}

// trialExitCode is the status of a finished live sweep.
// Signals, setup errors, and a broken control are decided before this runs.
// An unmet sometimes check exits 1 in both modes.
func trialExitCode(strict bool, nonPass, correctness, inconclusive int, unmet bool) int {
	code := exitPass
	if !strict {
		if nonPass > 0 {
			code = exitFail
		}
	} else {
		switch {
		case correctness > 0:
			code = exitFail
		case inconclusive > 0:
			code = exitInconclusive
		}
	}
	if unmet && code != exitFail {
		code = exitFail
	}
	return code
}

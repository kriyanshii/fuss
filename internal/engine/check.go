package engine

import (
	"encoding/json"
	"fmt"
	"maps"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
	"text/tabwriter"
	"time"

	"github.com/kriyanshii/fuss/history"
	"github.com/kriyanshii/fuss/internal/s3check"
	"github.com/kriyanshii/fuss/internal/s3client"
)

func s3CheckConfig(spec coreSpec) s3check.CheckConfig {
	return s3check.CheckConfig{
		StrictETagMatch: spec.s3StrictETag,
		Timeout:         spec.porcupineTimeout,
	}
}

// coreSpec is one trial's history, the quiet window, and which checkers are on.
// htmlPath is the -save-bundle directory; an empty path skips the file write.
type coreSpec struct {
	ops              []history.OpRecord
	obs              []history.Observation
	quietStart       int64
	quietEnd         int64
	porcupine        bool
	porcupineTimeout time.Duration
	s3               bool
	s3StrictETag     bool
	set              bool
	verifyAcks       bool
	bank             *yamlBankCheck
	bankFinalReads   []history.OpRecord
	eventually       *yamlEventuallyCheck
	htmlPath         string
	nemesis          []NemesisEvent
	nodes            []TopologyNode
}

// runCoreChecks applies porcupine, set, bank, and eventually_available.
// An illegal history wins over a lost write, and a lost write wins over a
// liveness miss. A porcupine timeout still keeps its HTML trace.
func runCoreChecks(spec coreSpec) (CheckResult, []byte) {
	var problems []error
	var html []byte
	var summary string
	porcupineKind := ""
	s3Reason := ""
	s3Detail := ""
	if spec.s3 {
		res := history.CheckS3(spec.ops, s3CheckConfig(spec))
		switch {
		case res.Timeout || res.Reason == "porcupine_timeout":
			porcupineKind = history.PorcupineTimeout
		case res.Reason == "empty_history":
			porcupineKind = history.PorcupineEmpty
		case !res.Pass:
			porcupineKind = history.PorcupineIllegal
			s3Reason = res.Reason
			s3Detail = res.Detail
			if s3Detail == "" {
				s3Detail = res.Reason
			}
		default:
			porcupineKind = history.PorcupinePass
		}
		if !res.Pass {
			problems = append(problems, fmt.Errorf("s3check: %s", s3Detail))
		}
	} else if spec.porcupine {
		report := history.CheckPorcupine(spec.ops, spec.porcupineTimeout)
		porcupineKind = report.Kind
		html = report.HTML
		if report.Err != nil {
			problems = append(problems, report.Err)
		}
		if report.Kind == history.PorcupineIllegal || report.Kind == history.PorcupineTimeout {
			if spec.htmlPath != "" {
				if err := report.WriteHTML(filepath.Join(spec.htmlPath, "porcupine.html")); err != nil {
					problems = append(problems, err)
				}
			}
		}
		if report.Kind == history.PorcupineIllegal {
			summary = formatFailureSummary(spec.ops, report, spec.nemesis, BuildAddrNodeIndex(spec.nodes))
		}
	}
	setKind, setReason := "pass", ""
	noWrites := spec.set && len(history.LatestOK(spec.ops)) == 0
	if spec.set && !noWrites {
		setKind, setReason = history.CheckSet(spec.ops, spec.obs)
	}
	evKind, evReason := "pass", ""
	if e := spec.eventually; e != nil {
		evKind, evReason = history.CheckEventuallyWithThresholds(spec.ops, spec.quietStart, spec.quietEnd, e.N, e.MinOK)
	}
	bank := checkBankHistory(spec)
	verdict, reason := "PASS", ""
	switch {
	case spec.s3 && porcupineKind == history.PorcupineIllegal:
		verdict, reason = s3Verdict(s3Reason)
		if s3Detail != "" {
			summary = s3Detail + "\n"
		}
	case porcupineKind == history.PorcupineIllegal:
		verdict, reason = "NONLINEARIZABLE", "nonlinearizable"
		problems = append(problems, fmt.Errorf("porcupine: history is not linearizable"))
	case spec.set && setKind == "fail":
		verdict, reason = "LOST WRITE", "lost_write"
		problems = append(problems, fmt.Errorf("set: %s", setReason))
		summary = fmt.Sprintf("LOST WRITE: %s\n", setReason)
	case bank.Verdict == "FAIL":
		verdict, reason, summary = bank.Verdict, bank.Reason, bank.Summary
		problems = append(problems, bank.Problems...)
	case noWrites:
		verdict, reason = "FAIL", "no_acknowledged_writes"
		problems = append(problems, fmt.Errorf("set: no write succeeded"))
	case evKind == "fail":
		verdict, reason = "UNAVAILABLE", "eventually_available"
		problems = append(problems, fmt.Errorf("eventually_available: %s", evReason))
	case bank.Verdict != "":
		verdict, reason, summary = bank.Verdict, bank.Reason, bank.Summary
		problems = append(problems, bank.Problems...)
	case porcupineKind == history.PorcupineTimeout:
		verdict, reason = "UNKNOWN", "porcupine_timeout"
		problems = append(problems, fmt.Errorf("porcupine: timed out"))
	case porcupineKind == history.PorcupineEmpty:
		verdict, reason = "UNKNOWN", "empty_history"
		problems = append(problems, fmt.Errorf("porcupine: no completed operations"))
	case spec.set && setKind == "unknown":
		verdict, reason = "UNKNOWN", "read_back"
		problems = append(problems, fmt.Errorf("set: %s", setReason))
	case evKind == "unknown":
		verdict, reason = "UNKNOWN", "eventually_available"
		problems = append(problems, fmt.Errorf("eventually_available: %s", evReason))
	}
	if verdict == "PASS" && spec.s3 && !s3HistoryHasAckedMutation(spec.ops) {
		verdict, reason = "UNKNOWN", "no_acknowledged_writes"
		problems = append(problems, fmt.Errorf("no acknowledged writes"))
	}
	if verdict == "PASS" && !spec.s3 && !spec.set && !spec.verifyAcks && spec.bank == nil && kvHistoryWithoutAck(spec.ops) {
		verdict, reason = "UNKNOWN", "no_acknowledged_writes"
		problems = append(problems, fmt.Errorf("no acknowledged writes"))
	}
	if setKind == "fail" && verdict != "LOST WRITE" && setReason != "" {
		problems = append(problems, fmt.Errorf("set: %s", setReason))
	}
	if evKind == "fail" && verdict != "UNAVAILABLE" && evReason != "" {
		problems = append(problems, fmt.Errorf("eventually_available: %s", evReason))
	}
	evidence := 0
	for _, op := range spec.ops {
		if op.Status == history.StatusOK {
			evidence++
		}
	}
	return CheckResult{Verdict: verdict, Reason: reason, Problems: problems, Evidence: evidence, Summary: summary}, html
}

func s3Verdict(reason string) (string, string) {
	switch reason {
	case s3check.ReasonLinearizability:
		return "NONLINEARIZABLE", reason
	case s3check.ReasonIndeterminateOverflow, s3check.ReasonTimeout, s3check.ReasonEmptyHistory:
		return "UNKNOWN", reason
	default:
		return "FAIL", reason
	}
}

// s3HistoryHasAckedMutation reports whether the S3 history contains at least
// one acknowledged mutation. GET-only and all-writes-failed histories are
// vacuous even when the per-key model would otherwise accept them.
func s3HistoryHasAckedMutation(ops []history.OpRecord) bool {
	for _, op := range ops {
		if op.S3 == nil || op.S3.OutcomeClass != string(s3client.OutcomeOK) {
			continue
		}
		switch op.Op {
		case history.OpPut, history.OpPutIfAbsent, history.OpPutIfMatch, history.OpDelete:
			return true
		}
	}
	return false
}

// kvHistoryWithoutAck reports a KV history that completed at least one
// put/get/cas/vcas and has no acknowledged write.
func kvHistoryWithoutAck(ops []history.OpRecord) bool {
	kv := false
	for _, op := range ops {
		switch op.Op {
		case history.OpPut, history.OpGet, history.OpCas, history.OpVCas:
			kv = true
		}
	}
	return kv && len(history.LatestOK(ops)) == 0
}

func checkBankHistory(spec coreSpec) CheckResult {
	if spec.bank == nil {
		return CheckResult{}
	}
	if v := history.CheckBank(spec.ops, spec.bank.Accounts, *spec.bank.InitialBalance, spec.bank.AllowNegative); v != nil {
		var b strings.Builder
		fmt.Fprintf(&b, "FAIL reason=%s observed_sum=%s expected_sum=%s observed_accounts=%d expected_accounts=%d",
			v.Reason, v.ObservedSum, v.ExpectedSum, len(v.Op.Balances), spec.bank.Accounts)
		if v.NegativeAccount != nil {
			fmt.Fprintf(&b, " negative_account=%q", *v.NegativeAccount)
		}
		fmt.Fprintf(&b, "\nfirst violation: %s\n", formatBankRead(v.Op))
		formatNemesisSummary(&b, overlappingNemesis(spec.nemesis, []history.OpRecord{v.Op}))
		return CheckResult{
			Verdict: "FAIL", Reason: v.Reason, Summary: b.String(),
			Problems: []error{fmt.Errorf("%s: read_all at %s violated a bank invariant", v.Reason, v.Op.Target)},
		}
	}
	var first, failed *history.OpRecord
	for i := range spec.bankFinalReads {
		op := &spec.bankFinalReads[i]
		if op.Status != history.StatusOK {
			failed = op
			continue
		}
		if first == nil {
			first = op
			continue
		}
		if !maps.Equal(first.Balances, op.Balances) {
			var b strings.Builder
			fmt.Fprintf(&b, "FAIL reason=bank_agreement\n%s\n%s\n", formatBankRead(*first), formatBankRead(*op))
			formatNemesisSummary(&b, overlappingNemesis(spec.nemesis, []history.OpRecord{*first, *op}))
			return CheckResult{
				Verdict: "FAIL", Reason: "bank_agreement", Summary: b.String(),
				Problems: []error{fmt.Errorf("bank_agreement: final read_all disagreed between %s and %s", first.Target, op.Target)},
			}
		}
	}
	if failed != nil || first == nil {
		problem := fmt.Errorf("bank_read_back: no final read_all was recorded")
		if failed != nil {
			problem = fmt.Errorf("bank_read_back: final read_all at %s returned %s", failed.Target, failed.Status)
		}
		return CheckResult{Verdict: "UNKNOWN", Reason: "bank_read_back", Problems: []error{problem}}
	}
	transfersOK := false
	for _, op := range spec.ops {
		if op.Op == history.OpTransfer && op.Status == history.StatusOK {
			transfersOK = true
			break
		}
	}
	if !transfersOK {
		return CheckResult{
			Verdict:  "FAIL",
			Reason:   "bank_no_transfers",
			Summary:  "FAIL reason=bank_no_transfers\n",
			Problems: []error{fmt.Errorf("bank_no_transfers: no transfer succeeded")},
		}
	}
	return CheckResult{}
}

func formatBankRead(op history.OpRecord) string {
	balances, _ := json.Marshal(op.Balances)
	return fmt.Sprintf("process=%d op=%s target=%s call_ns=%d return_ns=%d status=%s balances=%s",
		op.Process, op.Op, op.Target, op.CallNS, op.ReturnNS, op.Status, balances)
}

// formatFailureSummary is the compact nonlinearizable slice: the failing
// key, the operation that cannot extend the longest partial linearization,
// the surrounding put and get ops, and nemesis events active in that window.
func formatFailureSummary(ops []history.OpRecord, report history.PorcupineReport, events []NemesisEvent, index map[string]string) string {
	w, ok := report.FailureWindow(ops)
	if !ok || len(w.Ops) == 0 || w.Illegal < 0 || w.Illegal >= len(w.Ops) {
		return ""
	}
	var b strings.Builder
	fmt.Fprintf(&b, "NONLINEARIZABLE key=%s\n", w.Key)
	illegal := w.Ops[w.Illegal]
	fmt.Fprintf(&b, "first illegal: %s\n", formatOpFields(illegal, ResolveTargetNodeID(illegal.Target, index)))
	b.WriteString("ops:\n")
	tw := tabwriter.NewWriter(&b, 0, 0, 2, ' ', 0)
	fmt.Fprintln(tw, "\tprocess\top\tkey\tvalue\ttarget\tcall_ns\treturn_ns\tstatus")
	for i, op := range w.Ops {
		mark := ""
		if i == w.Illegal {
			mark = "*"
		}
		fmt.Fprintf(tw, "%s\t%d\t%s\t%s\t%s\t%s\t%d\t%d\t%s%s\n",
			mark, op.Process, op.Op, op.Key, op.Value, op.Target, op.CallNS, op.ReturnNS, op.Status, formatVersionFields(op))
	}
	_ = tw.Flush()
	formatNemesisSummary(&b, overlappingNemesis(events, w.Ops))
	return b.String()
}

func formatNemesisSummary(b *strings.Builder, events []NemesisEvent) {
	b.WriteString("nemesis:\n")
	if len(events) == 0 {
		b.WriteString("(none)\n")
	} else {
		for _, ev := range events {
			fmt.Fprintf(b, "timestamp_ns=%d action=%s targets=%s mode=%s direction=%s",
				ev.TimestampNS, ev.Action, strings.Join(ev.Targets, ","), ev.Mode, ev.Direction)
			if ev.Action == "power_cut" {
				beforeErr, errDetail, hasErr := strings.Cut(ev.Details, "error=")
				if scope := nemesisDetail(beforeErr, "scope"); scope != "" {
					fmt.Fprintf(b, " scope=%s", scope)
				}
				if files := nemesisDetail(beforeErr, "dropped_files"); files != "" {
					fmt.Fprintf(b, " dropped_files=%s", files)
				}
				if bytes := nemesisDetail(beforeErr, "dropped_bytes"); bytes != "" {
					fmt.Fprintf(b, " dropped_bytes=%s", bytes)
				}
				if ops := nemesisDetail(beforeErr, "dropped_dir_ops"); ops != "" {
					fmt.Fprintf(b, " dropped_dir_ops=%s", ops)
				}
				if removed := nemesisDetail(beforeErr, "removed_inodes"); removed != "" {
					fmt.Fprintf(b, " removed_inodes=%s", removed)
				}
				if nodes := nemesisDetail(beforeErr, "nodes_cut"); nodes != "" {
					fmt.Fprintf(b, " nodes_cut=%s", nodes)
				}
				if fenced := nemesisDetail(beforeErr, "fenced_ops_dropped"); fenced != "" {
					fmt.Fprintf(b, " fenced_ops_dropped=%s", fenced)
				}
				if files := nemesisDetail(beforeErr, "torn_files"); files != "" {
					fmt.Fprintf(b, " torn_files=%s", files)
				}
				if nbytes := nemesisDetail(beforeErr, "torn_bytes"); nbytes != "" {
					fmt.Fprintf(b, " torn_bytes=%s", nbytes)
				}
				if hasErr && errDetail != "" {
					fmt.Fprintf(b, " error=%s", errDetail)
				}
			}
			if ev.Action == "pause_node" {
				beforeErr, errDetail, hasErr := strings.Cut(ev.Details, "error=")
				if scope := nemesisDetail(beforeErr, "scope"); scope != "" {
					fmt.Fprintf(b, " scope=%s", scope)
				}
				if dur := nemesisDetail(beforeErr, "pause_duration"); dur != "" {
					fmt.Fprintf(b, " pause_duration=%s", dur)
				}
				if paused := nemesisDetail(beforeErr, "paused"); paused != "" {
					fmt.Fprintf(b, " paused=%s", paused)
				}
				if hasErr && errDetail != "" {
					fmt.Fprintf(b, " error=%s", errDetail)
				}
			}
			b.WriteByte('\n')
		}
	}
}

func formatOpFields(op history.OpRecord, nodeID string) string {
	target := op.Target
	if nodeID != "" {
		target += " (" + nodeID + ")"
	}
	return fmt.Sprintf("process=%d op=%s key=%s value=%s target=%s call_ns=%d return_ns=%d status=%s%s",
		op.Process, op.Op, op.Key, op.Value, target, op.CallNS, op.ReturnNS, op.Status, formatVersionFields(op))
}

func formatVersionFields(op history.OpRecord) string {
	var b strings.Builder
	if op.ExpectedVersion != nil {
		fmt.Fprintf(&b, " expected_version=%d", *op.ExpectedVersion)
	}
	if op.Version != nil {
		fmt.Fprintf(&b, " version=%d", *op.Version)
	}
	return b.String()
}

// overlappingNemesis returns events inside the op window and faults that
// were still active when the window opened. A fault stays active until the
// next heal_all. Events that did not fire are ignored. Equal timestamps keep
// the order they were recorded.
func overlappingNemesis(events []NemesisEvent, ops []history.OpRecord) []NemesisEvent {
	if len(events) == 0 || len(ops) == 0 {
		return nil
	}
	start, end := ops[0].CallNS, ops[0].ReturnNS
	for _, op := range ops[1:] {
		if op.CallNS < start {
			start = op.CallNS
		}
		if op.ReturnNS > end {
			end = op.ReturnNS
		}
	}
	sorted := append([]NemesisEvent(nil), events...)
	sort.SliceStable(sorted, func(i, j int) bool {
		return sorted[i].TimestampNS < sorted[j].TimestampNS
	})
	var active []NemesisEvent
	var out []NemesisEvent
	flushed := false
	for _, ev := range sorted {
		if !nemesisActionExecuted(ev) {
			continue
		}
		if ev.TimestampNS < start {
			if ev.Action == "heal_all" {
				active = nil
				continue
			}
			if isFaultAction(ev.Action) {
				active = append(active, ev)
			}
			continue
		}
		if ev.TimestampNS > end {
			break
		}
		if !flushed {
			out = append(out, active...)
			flushed = true
		}
		out = append(out, ev)
	}
	if !flushed {
		out = append(out, active...)
	}
	return out
}

// faultDuringInflight reports whether a real fault timestamp fell inside a
// client operation. The closed interval is call_ns <= timestamp_ns <= return_ns.
// heal_all is excluded: the recovery heal always runs while workers are still
// in flight, so counting it would make the assertion true on every workload trial.
func faultDuringInflight(ops []history.OpRecord, events []NemesisEvent) bool {
	for _, ev := range events {
		if !isFaultAction(ev.Action) || !nemesisActionFired(ev) {
			continue
		}
		for _, op := range ops {
			if op.ReturnNS < op.CallNS {
				continue
			}
			if op.CallNS <= ev.TimestampNS && ev.TimestampNS <= op.ReturnNS {
				return true
			}
		}
	}
	return false
}

func isFaultAction(action string) bool {
	switch action {
	case "isolate_node", "isolate_client", "isolate_object_store", "partition_halves", "cut_link", "kill_node", "graceful_stop", "power_cut", "pause_node", "disk_error", "slow_disk", "corrupt_read":
		return true
	default:
		return false
	}
}

func powerCutCount(details, key string) (int, bool) {
	beforeErr, _, _ := strings.Cut(details, "error=")
	raw := nemesisDetail(beforeErr, key)
	if raw == "" {
		return 0, false
	}
	count, err := strconv.Atoi(raw)
	if err != nil || count < 0 {
		return 0, false
	}
	return count, true
}

func pauseNodePartialCount(details string) (int, bool) {
	beforeErr, _, _ := strings.Cut(details, "error=")
	raw := nemesisDetail(beforeErr, "paused")
	if raw == "" {
		return 0, false
	}
	n, err := strconv.Atoi(raw)
	if err != nil || n <= 0 {
		return 0, false
	}
	return n, true
}

// nemesisActionExecuted is false when the action was skipped or failed before
// running. It includes power_cut events that cut at least one node and ran
// DropDirty (recording dropped_files), even when dropped_files == 0 or another
// target in the same power_cut errored, so summary.txt still records the cut.
// It also includes multi-node pause_node events that paused at least one node.
// run_command counts only a successful inject (or legacy empty phase).
func nemesisActionExecuted(ev NemesisEvent) bool {
	if ev.Action == "" {
		return false
	}
	if ev.Action == "run_command" {
		return runCommandInjectSucceeded(ev)
	}
	d := ev.Details
	if ev.Action == "power_cut" {
		if len(ev.Targets) == 0 {
			return false
		}
		_, filesOK := powerCutCount(d, "dropped_files")
		_, dirsOK := powerCutCount(d, "dropped_dir_ops")
		if filesOK || dirsOK {
			return true
		}
		return !strings.Contains(d, "error=")
	}
	if ev.Action == "pause_node" {
		if _, ok := pauseNodePartialCount(d); ok {
			return true
		}
	}
	if strings.Contains(d, "error=") ||
		strings.Contains(d, "no peer links") ||
		strings.Contains(d, "no client link") ||
		strings.Contains(d, "no object store link") ||
		strings.Contains(d, "skipped single node") {
		return false
	}
	return true
}

// nemesisActionFired is false when the action was skipped, failed, or was a
// no-op for SOMETIMES coverage. run_command fires only on a successful inject.
// A power_cut fires when it dropped or tore data, or when nodes_cut says the
// kill, unmount, rollback, remount, and restart completed for at least one
// node. Zero dropped_files, dropped_dir_ops, and torn_files still fire in that
// second case. cut_incomplete, an error, a missing or zero nodes_cut, and
// fenced_ops_dropped alone do not.
func nemesisActionFired(ev NemesisEvent) bool {
	if !nemesisActionExecuted(ev) {
		return false
	}
	if ev.Action == "power_cut" {
		if strings.Contains(ev.Details, "cut_incomplete=true") {
			return false
		}
		files, _ := powerCutCount(ev.Details, "dropped_files")
		ops, _ := powerCutCount(ev.Details, "dropped_dir_ops")
		torn, _ := powerCutCount(ev.Details, "torn_files")
		if files > 0 || ops > 0 || torn > 0 {
			return true
		}
		if strings.Contains(ev.Details, "error=") {
			return false
		}
		nodes, ok := powerCutCount(ev.Details, "nodes_cut")
		return ok && nodes >= 1
	}
	return true
}

// runCommandInjectSucceeded is true when a run_command inject (or a legacy
// event with no phase) exited with a code in expect_exit (default [0])
// without timing out. Heal phases and failed or timed-out injects are
// vacuous for SOMETIMES fault_action_fired.
func runCommandInjectSucceeded(ev NemesisEvent) bool {
	if ev.Phase != "" && ev.Phase != "inject" {
		return false
	}
	return ev.ExitCode != nil && exitExpected(*ev.ExitCode, ev.ExpectExit) && !ev.TimedOut
}

func infoOpsObserved(ops []history.OpRecord) bool {
	for _, op := range ops {
		if op.Status == history.StatusInfo {
			return true
		}
	}
	return false
}

func faultActionFired(events []NemesisEvent, action string) bool {
	for _, ev := range events {
		if ev.Action == action && nemesisActionFired(ev) {
			return true
		}
		if action != "run_command" && ev.Action == "run_command" && ev.Name == action && nemesisActionFired(ev) {
			return true
		}
	}
	return false
}

// leaderChanged is true when the sampled node_file values are not all equal.
// "" is a sample: a missing file that later names a leader is a change, and a
// file that stays missing is not.
func leaderChanged(samples []string) bool {
	if len(samples) == 0 {
		return false
	}
	first := samples[0]
	for _, s := range samples[1:] {
		if s != first {
			return true
		}
	}
	return false
}

func verdictRank(v string) int {
	switch v {
	case "NONLINEARIZABLE":
		return 5
	case "LOST WRITE":
		return 4
	case "FAIL", "REPLICA DIVERGENCE", verdictIsolationViolation:
		return 3
	case "UNAVAILABLE":
		return 2
	case "UNKNOWN", "CONVERGENCE TIMEOUT", verdictIsolationUnknown:
		return 1
	default:
		return 0
	}
}

func propertyNote(cr CheckResult) string {
	if len(cr.Problems) > 0 && cr.Problems[0] != nil {
		return cr.Problems[0].Error()
	}
	if cr.Reason != "" {
		return cr.Reason
	}
	return cr.Verdict
}

func (y *YAMLAdapter) finishCheck(t *BaseTrial, base CheckResult) CheckResult {
	invOutcomes, _ := t.Data()["invariant_properties"].([]PropertyOutcome)
	if !y.propertiesActive() {
		if len(invOutcomes) > 0 {
			t.Data()["properties"] = append([]PropertyOutcome(nil), invOutcomes...)
		}
		if y.cfg.Check.Kind == "invariants" {
			return applyWorkloadAcks(t, base)
		}
		return base
	}
	outcomes, prop := y.evalProperties(t)
	if len(invOutcomes) > 0 {
		outcomes = mergePropertyOutcomes(outcomes, invOutcomes)
	}
	t.Data()["properties"] = outcomes
	var result CheckResult
	switch {
	// Safety failures outrank both liveness (UNAVAILABLE) and an
	// inconclusive trial (UNKNOWN, including nodes_not_ready).
	case (base.Verdict == "UNAVAILABLE" || base.Verdict == "UNKNOWN") && verdictRank(prop.Verdict) >= verdictRank("FAIL"):
		result = prop
		result.Problems = append(result.Problems, base.Problems...)
	case base.Verdict != "" && base.Verdict != "PASS":
		result = base
	case prop.Verdict != "" && prop.Verdict != "PASS":
		result = prop
	default:
		if base.Verdict == "" {
			base.Verdict = "PASS"
		}
		if base.Evidence < 1 {
			base.Evidence = 1
		}
		result = base
	}
	return applyWorkloadAcks(t, result)
}

func mergePropertyOutcomes(base, extra []PropertyOutcome) []PropertyOutcome {
	out := make([]PropertyOutcome, 0, len(base)+len(extra))
	seen := make(map[string]struct{}, len(base))
	for _, o := range base {
		out = append(out, o)
		seen[o.Name] = struct{}{}
	}
	for _, o := range extra {
		if _, dup := seen[o.Name]; dup {
			continue
		}
		out = append(out, o)
		seen[o.Name] = struct{}{}
	}
	return out
}

// applyWorkloadAcks replaces the placeholder evidence on a workload trial
// with the number of completed ok operations. Zero ok operations stay at
// evidence 0 so verdictFromCheck turns a vacuous PASS into UNKNOWN. Rule
// checks without a history log are left alone.
func applyWorkloadAcks(t *BaseTrial, cr CheckResult) CheckResult {
	n, ok := okOpCount(t)
	if !ok {
		return cr
	}
	cr.Evidence = n
	return cr
}

func okOpCount(t *BaseTrial) (int, bool) {
	if t == nil {
		return 0, false
	}
	log, ok := t.Data()["history"].(*history.Log)
	if !ok || log == nil {
		return 0, false
	}
	n := 0
	for _, op := range log.Snapshot() {
		if op.Status == history.StatusOK {
			n++
		}
	}
	return n, true
}

func (y *YAMLAdapter) propertiesNeedReadBack() bool {
	for _, p := range y.cfg.Properties.Always {
		if p.Porcupine != nil || p.Set != nil {
			return true
		}
	}
	return false
}

func (y *YAMLAdapter) maybeReadBack(t *BaseTrial) {
	if y.cfg.Workload.Driver == "s3_kv" {
		t.Data()["read_back_done"] = true
		return
	}
	if !y.propertiesNeedReadBack() {
		return
	}
	if _, done := t.Data()["read_back_done"]; done {
		return
	}
	log, _ := t.Data()["history"].(*history.Log)
	if log == nil {
		t.Data()["read_back_done"] = true
		return
	}
	targets, _ := t.Data()["workload_targets"].([]string)
	obs := y.readBack(t, log, targets)
	t.Data()["read_back_obs"] = obs
	t.Data()["read_back_done"] = true
}

func (y *YAMLAdapter) evalProperties(t *BaseTrial) ([]PropertyOutcome, CheckResult) {
	y.maybeReadBack(t)
	var ops []history.OpRecord
	if log, ok := t.Data()["history"].(*history.Log); ok && log != nil {
		ops = log.Snapshot()
	}
	events := trialNemesisEvents(t)
	samples, _ := t.Data()["leader_samples"].(map[string][]string)
	vars := y.vars(t, "")
	var outcomes []PropertyOutcome
	worst := CheckResult{Verdict: "PASS", Evidence: 1}
	consider := func(o PropertyOutcome, cr CheckResult) {
		outcomes = append(outcomes, o)
		if o.Kind == "sometimes" || o.Hit {
			return
		}
		if verdictRank(cr.Verdict) > verdictRank(worst.Verdict) {
			if cr.Evidence < 1 {
				cr.Evidence = 1
			}
			worst = cr
		}
	}
	for _, p := range y.cfg.Properties.Always {
		hit, note, cr := y.evalDeclared(t, p, ops)
		consider(PropertyOutcome{Name: p.Name, Kind: "always", Hit: hit, Note: note}, cr)
	}
	for _, p := range y.cfg.Properties.Eventually {
		hit, note, cr := y.evalDeclared(t, p, ops)
		consider(PropertyOutcome{Name: p.Name, Kind: "eventually", Hit: hit, Note: note}, cr)
	}
	for _, p := range y.cfg.Properties.Sometimes {
		path := ""
		if p.LeaderChanged != nil {
			path = expandTemplates(p.LeaderChanged.NodeFile, vars)
		}
		hit := evalSometimes(p, ops, events, samples, path)
		note := ""
		if !hit {
			note = "not observed"
		}
		consider(PropertyOutcome{Name: p.Name, Kind: "sometimes", Hit: hit, Note: note}, CheckResult{})
	}
	return outcomes, worst
}

func trialNemesisEvents(t *BaseTrial) []NemesisEvent {
	rt, ok := t.Data()["topology"].(*topologyRuntime)
	if !ok || rt == nil {
		return nil
	}
	ev, _ := rt.nemesisEvents()
	return ev
}

func evalSometimes(p yamlProperty, ops []history.OpRecord, events []NemesisEvent, samples map[string][]string, nodeFile string) bool {
	switch {
	case p.FaultDuringInflight.enabled():
		return faultDuringInflight(ops, events)
	case p.InfoOpsObserved.enabled():
		return infoOpsObserved(ops)
	case p.FaultActionFired != nil:
		return faultActionFired(events, p.FaultActionFired.Action)
	case p.LeaderChanged != nil:
		return leaderChanged(samples[nodeFile])
	default:
		return false
	}
}

func (y *YAMLAdapter) allNodesReadyEnabled() bool {
	if y.cfg.Check.AllNodesReady.enabled() {
		return true
	}
	for _, p := range y.cfg.Properties.Eventually {
		if p.AllNodesReady.enabled() {
			return true
		}
	}
	return false
}

func (y *YAMLAdapter) evalAllNodesReady(t *BaseTrial) CheckResult {
	rt, _ := t.Data()["topology"].(*topologyRuntime)
	if rt == nil {
		msg := "all_nodes_ready: topology runtime not available"
		return CheckResult{
			Verdict:  "FAIL",
			Reason:   "all_nodes_ready",
			Evidence: 1,
			Problems: []error{fmt.Errorf("%s", msg)},
			Summary:  msg + "\n",
		}
	}
	// A pre-fault startup miss, an aborted schedule, or a nemesis that never
	// finished is already UNKNOWN. Re-probing here would spend another
	// topology.ready.timeout and let finishCheck replace that UNKNOWN with FAIL.
	if !rt.AllReady {
		return CheckResult{
			Verdict:  "UNKNOWN",
			Reason:   "nodes_not_ready",
			Evidence: 1,
			Problems: []error{fmt.Errorf("topology: a node was not ready in time")},
		}
	}
	if rt.Nemesis != nil && rt.Nemesis.AbortReason != "" {
		return CheckResult{
			Verdict:  "UNKNOWN",
			Reason:   rt.Nemesis.AbortReason,
			Evidence: 1,
			Problems: []error{fmt.Errorf("%s", rt.Nemesis.AbortReason)},
		}
	}
	if y.nemesisActive() && (rt.Nemesis == nil || !rt.Nemesis.Done) {
		return CheckResult{
			Verdict:  "UNKNOWN",
			Reason:   "nemesis_not_finished",
			Evidence: 1,
			Problems: []error{fmt.Errorf("nemesis: schedule did not finish")},
		}
	}
	var failures []nodeReadyFailure
	if checked, _ := t.Data()["all_nodes_ready_checked"].(bool); checked {
		failures, _ = t.Data()["all_nodes_ready_failures"].([]nodeReadyFailure)
	} else {
		rt.mu.Lock()
		alreadyChecked := rt.Nemesis != nil && rt.Nemesis.ReadyChecked
		if alreadyChecked {
			failures = append([]nodeReadyFailure(nil), rt.Nemesis.ReadyFailures...)
		}
		rt.mu.Unlock()
		if !alreadyChecked {
			timeout := parseYAMLDuration(y.cfg.Topology.Ready.Timeout, 5*time.Second)
			failures = y.waitAllNodesReady(t, rt, timeout)
		}
		t.Data()["all_nodes_ready_checked"] = true
		t.Data()["all_nodes_ready_failures"] = failures
	}
	if len(failures) == 0 {
		return CheckResult{Verdict: "PASS", Evidence: 1}
	}
	rt.mu.Lock()
	totalNodes := len(rt.Nodes)
	rt.mu.Unlock()
	parts := make([]string, 0, len(failures))
	for _, f := range failures {
		parts = append(parts, fmt.Sprintf("%s (%s)", f.NodeID, f.Err))
	}
	var msg string
	if totalNodes == 0 {
		msg = "all_nodes_ready: " + strings.Join(parts, "; ")
	} else {
		msg = fmt.Sprintf("all_nodes_ready: %d/%d nodes not ready: %s", len(failures), totalNodes, strings.Join(parts, "; "))
	}
	return CheckResult{
		Verdict:  "FAIL",
		Reason:   "all_nodes_ready",
		Evidence: 1,
		Problems: []error{fmt.Errorf("%s", msg)},
		Summary:  msg + "\n",
	}
}

func (y *YAMLAdapter) applyCheckAllNodesReady(t *BaseTrial, base CheckResult) CheckResult {
	if !y.cfg.Check.AllNodesReady.enabled() {
		return base
	}
	conv := y.evalAllNodesReady(t)
	if conv.Verdict == "PASS" {
		return base
	}
	if verdictRank(conv.Verdict) > verdictRank(base.Verdict) {
		conv.Problems = append(conv.Problems, base.Problems...)
		if base.Evidence > conv.Evidence {
			conv.Evidence = base.Evidence
		}
		return conv
	}
	base.Problems = append(base.Problems, conv.Problems...)
	return base
}

func (y *YAMLAdapter) applyS3SweepError(t *BaseTrial, cr CheckResult) CheckResult {
	if y.cfg.Workload.Driver != "s3_kv" {
		return cr
	}
	errText, _ := t.Data()["s3_sweep_error"].(string)
	if errText == "" {
		return cr
	}
	switch cr.Verdict {
	case "NONLINEARIZABLE", "FAIL", "LOST WRITE":
		return cr
	}
	return CheckResult{
		Verdict:  "FAIL",
		Reason:   "s3_durability_sweep",
		Evidence: 1,
		Problems: []error{fmt.Errorf("s3 durability sweep: %s", errText)},
		Summary:  errText + "\n",
	}
}

func (y *YAMLAdapter) evalDeclared(t *BaseTrial, p yamlProperty, ops []history.OpRecord) (bool, string, CheckResult) {
	if p.hasRuleCheck() {
		cr := y.evalRules(t, p.yamlCheck, false)
		if cr.Verdict == "PASS" {
			return true, "", cr
		}
		return false, propertyNote(cr), cr
	}
	if p.AllNodesReady.enabled() {
		cr := y.evalAllNodesReady(t)
		if cr.Verdict == "PASS" {
			return true, "", cr
		}
		return false, propertyNote(cr), cr
	}
	if !p.hasAlwaysChecker() && p.Eventually == nil {
		cr := CheckResult{Verdict: "FAIL", Evidence: 1, Problems: []error{fmt.Errorf("%s: no checker", p.Name)}}
		return false, cr.Problems[0].Error(), cr
	}
	if _, ok := t.Data()["history"].(*history.Log); !ok {
		cr := CheckResult{
			Verdict:  "UNKNOWN",
			Reason:   "no_history",
			Evidence: 1,
			Problems: []error{fmt.Errorf("%s: workload history was not recorded", p.Name)},
		}
		return false, cr.Problems[0].Error(), cr
	}
	qs, _ := t.Data()["quiet_start_ns"].(int64)
	qe, _ := t.Data()["quiet_end_ns"].(int64)
	timeout := 5 * time.Second
	if p.Porcupine != nil && p.Porcupine.timeout > 0 {
		timeout = p.Porcupine.timeout
	}
	var obs []history.Observation
	if p.Porcupine != nil || p.Set != nil {
		obs, _ = t.Data()["read_back_obs"].([]history.Observation)
	}
	var bank *yamlBankCheck
	var finalReads []history.OpRecord
	if p.Type == "bank" {
		bank = &p.yamlBankCheck
		finalReads, _ = t.Data()["bank_final_reads"].([]history.OpRecord)
	}
	cr, html := runCoreChecks(coreSpec{
		ops:              ops,
		obs:              obs,
		quietStart:       qs,
		quietEnd:         qe,
		porcupine:        p.Porcupine != nil,
		porcupineTimeout: timeout,
		s3:               y.cfg.Workload.Driver == "s3_kv",
		s3StrictETag:     y.cfg.Workload.S3.strictETag(),
		set:              p.Set != nil,
		verifyAcks:       p.VerifyAcks.enabled(),
		bank:             bank,
		bankFinalReads:   finalReads,
		eventually:       p.Eventually,
		htmlPath:         bundleRun.saveDir,
		nemesis:          trialNemesisEvents(t),
		nodes:            trialTopologyNodes(t),
	})
	if len(html) > 0 {
		t.Data()["porcupine_html"] = html
	}
	cr = y.applyS3SweepError(t, cr)
	if cr.Verdict == "PASS" {
		return true, "", cr
	}
	return false, propertyNote(cr), cr
}

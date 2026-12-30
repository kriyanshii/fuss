package history

import (
	"bytes"
	"fmt"
	"math"
	"math/big"
	"os"
	"path/filepath"
	"sort"
	"strconv"
	"time"

	"github.com/anishathalye/porcupine"
)

// BankViolation describes the first successful read that breaks a bank invariant.
type BankViolation struct {
	Reason          string   `json:"reason"`
	Op              OpRecord `json:"op"`
	ObservedSum     *big.Int `json:"observed_sum"`
	ExpectedSum     *big.Int `json:"expected_sum"`
	NegativeAccount *string  `json:"negative_account,omitempty"`
}

// CheckBank checks the account count, total balance, and overdrafts of
// each successful read_all. It returns nil when every observed read passes.
func CheckBank(ops []OpRecord, accounts int, initialBalance int64, allowNegative bool) *BankViolation {
	expected := new(big.Int).Mul(big.NewInt(int64(accounts)), big.NewInt(initialBalance))
	for _, op := range ops {
		if op.Op != OpReadAll || op.Status != StatusOK {
			continue
		}
		var total, term big.Int
		var negative *string
		for account, balance := range op.Balances {
			total.Add(&total, term.SetInt64(balance))
			if !allowNegative && balance < 0 && (negative == nil || account < *negative) {
				negative = &account
			}
		}
		var reason string
		switch {
		case len(op.Balances) != accounts || total.Cmp(expected) != 0:
			reason = "bank_conservation"
		case negative != nil:
			reason = "bank_negative"
		default:
			continue
		}
		return &BankViolation{
			Reason: reason, Op: op, ObservedSum: &total, ExpectedSum: expected, NegativeAccount: negative,
		}
	}
	return nil
}

const (
	PorcupinePass    = "pass"
	PorcupineIllegal = "illegal"
	PorcupineTimeout = "timeout"
	PorcupineEmpty   = "empty"
)

// PorcupineReport is the linearizability result. HTML is set when the
// history is illegal or the checker times out. WriteHTML calls
// porcupine.VisualizePath.
type PorcupineReport struct {
	Kind      string
	HTML      []byte
	Err       error
	info      porcupine.LinearizationInfo
	visualize func(path string) error
}

// FailureWindow is the short slice of a nonlinearizable history.
// Illegal is the index in Ops of the completed operation that cannot
// extend the longest partial linearization.
type FailureWindow struct {
	Key     string
	Ops     []OpRecord
	Illegal int
}

// WriteHTML saves the trace. A pass, or a report with nothing to draw,
// does not create a file.
func (p PorcupineReport) WriteHTML(path string) error {
	if path == "" || p.visualize == nil {
		return nil
	}
	if dir := filepath.Dir(path); dir != "" && dir != "." {
		if err := os.MkdirAll(dir, 0o755); err != nil {
			return err
		}
	}
	return p.visualize(path)
}

type kvIn struct {
	Op              string
	Key             string
	Value           string
	Old             string
	ExpectedVersion *int64
}

type kvOut struct {
	Value   string
	Absent  bool
	Unknown bool
	Version *int64
}

// reg is one key. The zero value is absence. It is comparable so the
// porcupine model can use ==.
type reg struct {
	Exists bool
	Value  string
}

// CheckPorcupine runs the KV model (put, get, cas, vcas). Histories with
// versioned operations track a revision as well as a value for each key.
// status fail is omitted: the server rejected the call before it could take
// effect. status info keeps its call time and has its return extended to the
// end of the history, because a client timeout is not the moment the write
// landed or was abandoned. A history with no status ok operation is empty,
// even when status info operations are present: those calls never completed,
// so a pass would be vacuous.
func CheckPorcupine(ops []OpRecord, timeout time.Duration) PorcupineReport {
	ok := 0
	for _, op := range ops {
		if op.Status == StatusOK {
			ok++
		}
	}
	if ok == 0 {
		return PorcupineReport{Kind: PorcupineEmpty}
	}
	versioned := historyVersioned(ops)
	pop := porcupineOps(ops, versioned)
	if len(pop) == 0 {
		return PorcupineReport{Kind: PorcupineEmpty}
	}
	model := kvModel(versioned)
	res, info := porcupine.CheckOperationsVerbose(model, pop, timeout)
	report := PorcupineReport{info: info}
	switch res {
	case porcupine.Ok:
		return PorcupineReport{Kind: PorcupinePass}
	case porcupine.Illegal:
		report.Kind = PorcupineIllegal
	default:
		report.Kind = PorcupineTimeout
	}
	var buf bytes.Buffer
	if err := porcupine.Visualize(model, info, &buf); err != nil {
		report.Err = err
	} else {
		report.HTML = buf.Bytes()
	}
	report.visualize = func(path string) error {
		return porcupine.VisualizePath(model, info, path)
	}
	return report
}

type timedOp struct {
	rec  OpRecord
	call int64
	ret  int64
}

func historyVersioned(ops []OpRecord) bool {
	for _, op := range ops {
		if op.Op == OpVCas || op.Version != nil {
			return true
		}
	}
	return false
}

func porcupineOps(ops []OpRecord, versioned bool) []porcupine.Operation {
	out, _ := expandPorcupine(ops, versioned)
	return out
}

func expandPorcupine(ops []OpRecord, versioned bool) ([]porcupine.Operation, []timedOp) {
	var end int64
	for _, op := range ops {
		if op.CallNS > end {
			end = op.CallNS
		}
		if op.ReturnNS > end {
			end = op.ReturnNS
		}
	}
	hasCAS := make(map[string]bool)
	observedGetVals := make(map[string]map[string]struct{})
	for _, op := range ops {
		if op.Op == OpCas || op.Op == OpVCas {
			hasCAS[op.Key] = true
		}
		if op.Status == StatusOK && op.Op == OpGet && !op.IsAbsent() {
			vals := observedGetVals[op.Key]
			if vals == nil {
				vals = make(map[string]struct{})
				observedGetVals[op.Key] = vals
			}
			vals[op.Value] = struct{}{}
		}
	}
	out := make([]porcupine.Operation, 0, len(ops))
	kept := make([]timedOp, 0, len(ops))
	for _, op := range ops {
		if op.Status != StatusOK && op.Status != StatusInfo {
			continue
		}
		if op.Op == OpTransfer || op.Op == OpReadAll {
			continue
		}
		if op.Status == StatusInfo && op.Op == OpGet {
			continue
		}
		if op.Status == StatusInfo && op.Op == OpPut && !versioned && !hasCAS[op.Key] {
			if _, seen := observedGetVals[op.Key][op.Value]; !seen {
				continue
			}
		}
		ret := op.ReturnNS
		unknown := op.Status == StatusInfo
		if unknown && end > ret {
			ret = end
		}
		if ret < op.CallNS {
			ret = op.CallNS
		}
		absent := op.Op == OpGet && op.Status == StatusOK && op.IsAbsent()
		val := op.Value
		if absent {
			val = ""
		}
		out = append(out, porcupine.Operation{
			ClientId: op.Process,
			Input:    kvIn{Op: op.Op, Key: op.Key, Value: op.Value, Old: op.OldValue, ExpectedVersion: op.ExpectedVersion},
			Call:     op.CallNS,
			Output:   kvOut{Value: val, Absent: absent, Unknown: unknown, Version: op.Version},
			Return:   ret,
			Metadata: op.Status,
		})
		kept = append(kept, timedOp{rec: op, call: op.CallNS, ret: ret})
	}
	return out, kept
}

func kvModel(versioned bool) porcupine.Model {
	nm := porcupine.NondeterministicModel{
		Partition: partitionKV,
		Init: func() []interface{} {
			return []interface{}{reg{}}
		},
		Step:              stepKV,
		DescribeOperation: describeKV,
		DescribeState:     describeReg,
		DescribeOperationMetadata: func(info interface{}) string {
			s, _ := info.(string)
			return s
		},
	}
	if versioned {
		nm.Init = func() []interface{} { return []interface{}{versionedReg{VersionExact: true}} }
		nm.Step = stepVersionedKV
		nm.DescribeState = func(state interface{}) string {
			st := state.(versionedReg)
			if !st.Exists {
				return "<absent>"
			}
			if !st.VersionExact {
				return fmt.Sprintf("%q version>%d", st.Value, st.Version)
			}
			return fmt.Sprintf("%q version=%d", st.Value, st.Version)
		}
	}
	return nm.ToModel()
}

func partitionKV(history []porcupine.Operation) [][]porcupine.Operation {
	groups := map[string][]porcupine.Operation{}
	var keys []string
	for _, op := range history {
		key := ""
		if in, ok := op.Input.(kvIn); ok {
			key = in.Key
		}
		if _, seen := groups[key]; !seen {
			keys = append(keys, key)
		}
		groups[key] = append(groups[key], op)
	}
	sort.Strings(keys)
	out := make([][]porcupine.Operation, 0, len(keys))
	for _, k := range keys {
		out = append(out, groups[k])
	}
	return out
}

func stepKV(state, input, output interface{}) []interface{} {
	st, ok := state.(reg)
	if !ok {
		return nil
	}
	in, ok := input.(kvIn)
	if !ok {
		return nil
	}
	out, ok := output.(kvOut)
	if !ok {
		return nil
	}
	switch in.Op {
	case OpPut:
		next := reg{Exists: true, Value: in.Value}
		if out.Unknown {
			return []interface{}{st, next}
		}
		return []interface{}{next}
	case OpGet:
		if out.Unknown {
			return []interface{}{st}
		}
		if out.Absent {
			if st.Exists {
				return nil
			}
			return []interface{}{st}
		}
		if st.Exists && st.Value == out.Value {
			return []interface{}{st}
		}
		return nil
	case OpCas:
		matched := (st.Exists && st.Value == in.Old) || (!st.Exists && in.Old == "")
		next := reg{Exists: true, Value: in.Value}
		if out.Unknown {
			if matched {
				return []interface{}{st, next}
			}
			return []interface{}{st}
		}
		if !matched {
			return nil
		}
		return []interface{}{next}
	default:
		return nil
	}
}

type versionedReg struct {
	Exists       bool
	Value        string
	Version      int64 // Exclusive lower bound when VersionExact is false.
	VersionExact bool
}

func (st versionedReg) matchesVersion(version int64) bool {
	if st.VersionExact {
		return version == st.Version
	}
	return version > st.Version
}

func stepVersionedKV(state, input, output interface{}) []interface{} {
	st := state.(versionedReg)
	in := input.(kvIn)
	out := output.(kvOut)
	if in.Op == OpGet {
		if out.Unknown {
			return []interface{}{st}
		}
		// expandPorcupine sets Absent from OpRecord.IsAbsent(), so a found
		// empty string stays distinct from a missing key.
		if out.Absent {
			if st.Exists {
				return nil
			}
			return []interface{}{st}
		}
		if !st.Exists || st.Value != out.Value {
			return nil
		}
		if out.Version != nil {
			if !st.matchesVersion(*out.Version) {
				return nil
			}
			st.Version, st.VersionExact = *out.Version, true
		}
		return []interface{}{st}
	}
	var next []interface{}
	if out.Unknown {
		next = []interface{}{st}
	}
	lower := st.Version
	if !st.VersionExact {
		if lower == math.MaxInt64 {
			return next
		}
		lower++
	}
	switch in.Op {
	case OpVCas:
		if in.ExpectedVersion == nil || !st.matchesVersion(*in.ExpectedVersion) {
			return next
		}
		lower = *in.ExpectedVersion
	case OpCas:
		matched := (st.Exists && st.Value == in.Old) || (!st.Exists && in.Old == "")
		if !matched {
			return next
		}
	case OpPut:
	default:
		return nil
	}
	if lower == math.MaxInt64 {
		return next
	}
	written := versionedReg{Exists: true, Value: in.Value, Version: lower}
	if out.Version != nil {
		if *out.Version <= lower {
			return next
		}
		written.Version, written.VersionExact = *out.Version, true
	}
	return append(next, written)
}

func describeKV(input, output interface{}) string {
	in, _ := input.(kvIn)
	out, _ := output.(kvOut)
	description := describeKVValue(in, out)
	if in.ExpectedVersion != nil {
		description += fmt.Sprintf(" expected_version=%d", *in.ExpectedVersion)
	}
	if out.Version != nil {
		description += fmt.Sprintf(" version=%d", *out.Version)
	}
	return description
}

func describeKVValue(in kvIn, out kvOut) string {
	switch in.Op {
	case OpGet:
		if out.Unknown {
			return "get " + in.Key + " ?"
		}
		if out.Absent {
			return "get " + in.Key + " -> <absent>"
		}
		return "get " + in.Key + " -> " + out.Value
	case OpCas:
		if out.Unknown {
			return fmt.Sprintf("cas %s %s -> %s ?", in.Key, in.Old, in.Value)
		}
		return fmt.Sprintf("cas %s %s -> %s", in.Key, in.Old, in.Value)
	case OpVCas:
		if out.Unknown {
			return fmt.Sprintf("vcas %s %s ?", in.Key, in.Value)
		}
		return fmt.Sprintf("vcas %s %s", in.Key, in.Value)
	default:
		if out.Unknown {
			return fmt.Sprintf("put %s %s ?", in.Key, in.Value)
		}
		return fmt.Sprintf("put %s %s", in.Key, in.Value)
	}
}

func describeReg(state interface{}) string {
	st, ok := state.(reg)
	if !ok {
		return fmt.Sprint(state)
	}
	if !st.Exists {
		return "<absent>"
	}
	return strconv.Quote(st.Value)
}

// Observation is one post-quiet read of a key.
type Observation struct {
	Key    string
	Value  string
	Absent bool
	Status string
}

// LatestOK is the acknowledged write with the greatest return time
// for each key. An earlier ok write was superseded.
func LatestOK(ops []OpRecord) map[string]OpRecord {
	best := map[string]OpRecord{}
	idx := map[string]int{}
	for i, op := range ops {
		if op.Status != StatusOK || !isWriteOp(op.Op) {
			continue
		}
		prev, ok := best[op.Key]
		if !ok || op.ReturnNS > prev.ReturnNS || (op.ReturnNS == prev.ReturnNS && i > idx[op.Key]) {
			best[op.Key] = op
			idx[op.Key] = i
		}
	}
	return best
}

// CheckSet fails when a definitive read-back does not show the latest
// acknowledged value. A status info write may have committed any time from
// its call until the end of the history, so it can replace that value even
// when its recorded return is earlier. An older acknowledged value, or an
// absent read, is still a lost write: an info write does not delete.
func CheckSet(ops []OpRecord, obs []Observation) (kind, reason string) {
	latest := LatestOK(ops)
	if len(latest) == 0 {
		return "pass", ""
	}
	if len(obs) == 0 {
		return "unknown", "no read-back"
	}
	seen := map[string]bool{}
	for _, ob := range obs {
		lw, ok := latest[ob.Key]
		if !ok || ob.Status != StatusOK {
			continue
		}
		if ob.Absent {
			return "fail", fmt.Sprintf("key %s: acknowledged %q missing", ob.Key, lw.Value)
		}
		if ob.Value == lw.Value {
			seen[ob.Key] = true
			continue
		}
		if infoCouldOverwrite(ops, ob.Key, ob.Value) {
			seen[ob.Key] = true
			continue
		}
		return "fail", fmt.Sprintf("key %s: acknowledged %q missing, read %q", ob.Key, lw.Value, ob.Value)
	}
	for key := range latest {
		if !seen[key] {
			return "unknown", fmt.Sprintf("key %s: read-back indeterminate", key)
		}
	}
	return "pass", ""
}

// infoCouldOverwrite reports whether an indeterminate write of value on key
// can linearize after the latest acknowledged write started. A status info
// write's possible commit interval runs from its call to the end of the
// history, matching CheckPorcupine, so the recorded return time does not
// limit it.
func infoCouldOverwrite(ops []OpRecord, key, value string) bool {
	for _, op := range ops {
		if op.Key != key || op.Status != StatusInfo {
			continue
		}
		if !isWriteOp(op.Op) {
			continue
		}
		if op.Value == value {
			return true
		}
	}
	return false
}

// mutatingOutcome reports whether op can change a register. Reads, transfers,
// and bank reads are ignored. Failed CAS is StatusFail in this package, so
// callers that keep only StatusOK and StatusInfo already drop it.
func mutatingOutcome(op OpRecord) bool {
	return isWriteOp(op.Op)
}

// CheckFinalValues fails when a definitive read-back is not a legal final
// register value. A StatusOK write is legal when it returned at or after the
// latest StatusOK call on that key: overlapping acknowledged writes may each
// linearize last. A StatusOK write that returned before that call is
// superseded. Every mutating StatusInfo write stays legal, because its commit
// can land at the end of the history, and it does not advance the StatusOK
// frontier. Absence is legal only when the key has no mutating StatusOK write.
func CheckFinalValues(ops []OpRecord, obs []Observation) (kind, reason string) {
	maxOKCall := map[string]int64{}
	hasOK := map[string]bool{}
	keys := map[string]struct{}{}
	for _, op := range ops {
		if !mutatingOutcome(op) || (op.Status != StatusOK && op.Status != StatusInfo) {
			continue
		}
		keys[op.Key] = struct{}{}
		if op.Status != StatusOK {
			continue
		}
		hasOK[op.Key] = true
		if prev, ok := maxOKCall[op.Key]; !ok || op.CallNS > prev {
			maxOKCall[op.Key] = op.CallNS
		}
	}
	if len(keys) == 0 {
		return "pass", ""
	}
	allowed := map[string]map[string]struct{}{}
	for _, op := range ops {
		if !mutatingOutcome(op) || (op.Status != StatusOK && op.Status != StatusInfo) {
			continue
		}
		if op.Status == StatusOK && op.ReturnNS < maxOKCall[op.Key] {
			continue
		}
		if allowed[op.Key] == nil {
			allowed[op.Key] = map[string]struct{}{}
		}
		allowed[op.Key][op.Value] = struct{}{}
	}
	if len(obs) == 0 {
		if len(hasOK) == 0 {
			return "pass", ""
		}
		return "unknown", "no read-back"
	}
	seen := map[string]bool{}
	for _, ob := range obs {
		if _, ok := keys[ob.Key]; !ok || ob.Status != StatusOK {
			continue
		}
		if ob.Absent {
			if hasOK[ob.Key] {
				return "fail", fmt.Sprintf("key %s: acknowledged write missing", ob.Key)
			}
			seen[ob.Key] = true
			continue
		}
		if _, ok := allowed[ob.Key][ob.Value]; ok {
			seen[ob.Key] = true
			continue
		}
		return "fail", fmt.Sprintf("key %s: read %q is not a legal final value", ob.Key, ob.Value)
	}
	for key := range hasOK {
		if !seen[key] {
			return "unknown", fmt.Sprintf("key %s: read-back indeterminate", key)
		}
	}
	return "pass", ""
}

// CheckEventually requires n consecutive ok operations whose calls fall in
// [quietStart, quietEnd). n <= 0 means one. The window is the quiet period
// after heal and restart.
func CheckEventually(ops []OpRecord, quietStart, quietEnd int64, n int) (kind, reason string) {
	return CheckEventuallyWithThresholds(ops, quietStart, quietEnd, max(1, n), 0)
}

// CheckEventuallyWithThresholds checks the longest consecutive ok streak
// and the total number of ok operations whose calls fall in
// [quietStart, quietEnd). A nonpositive threshold is disabled.
func CheckEventuallyWithThresholds(ops []OpRecord, quietStart, quietEnd int64, n, minOK int) (kind, reason string) {
	n, minOK = max(n, 0), max(minOK, 0)
	if n == 0 && minOK == 0 {
		return "unknown", "n or min_ok must be positive"
	}
	if quietEnd < quietStart {
		return "unknown", "quiet window is inverted"
	}
	window := make([]OpRecord, 0, len(ops))
	for _, op := range ops {
		if op.CallNS >= quietStart && op.CallNS < quietEnd {
			window = append(window, op)
		}
	}
	sort.Slice(window, func(i, j int) bool {
		if window[i].CallNS != window[j].CallNS {
			return window[i].CallNS < window[j].CallNS
		}
		if window[i].ReturnNS != window[j].ReturnNS {
			return window[i].ReturnNS < window[j].ReturnNS
		}
		return window[i].Process < window[j].Process
	})
	streak, best, totalOK := 0, 0, 0
	for _, op := range window {
		if op.Status == StatusOK {
			totalOK++
			streak++
			if streak > best {
				best = streak
			}
			continue
		}
		streak = 0
	}
	if best >= n && totalOK >= minOK {
		return "pass", ""
	}
	return "fail", fmt.Sprintf("quiet streak %d (n=%d), total ok %d (min_ok=%d)", best, n, totalOK, minOK)
}

// FailureWindow uses the checker's partial linearizations to name the key
// that is not linearizable and the completed operation that cannot extend
// the longest partial linearization. When several keys are illegal, the
// window is the one whose first illegal operation has the earliest return_ns.
// Ops is that operation plus the immediately preceding and overlapping put
// and get operations on the key, at most six.
func (p PorcupineReport) FailureWindow(ops []OpRecord) (FailureWindow, bool) {
	if p.Kind != PorcupineIllegal {
		return FailureWindow{}, false
	}
	_, kept := expandPorcupine(ops, historyVersioned(ops))
	keys, groups := groupTimed(kept)
	partials := p.info.PartialLinearizations()
	if len(keys) == 0 || len(partials) == 0 {
		return FailureWindow{}, false
	}
	fail := -1
	var bestReturn, bestCall int64
	var bestProc int
	for i := range keys {
		if i >= len(partials) {
			break
		}
		if !partitionIllegal(partials[i], len(groups[i])) {
			continue
		}
		group := groups[i]
		idx := firstIllegalIndex(group, bestPartial(partials[i], group))
		if idx < 0 && len(group) > 0 {
			idx = len(group) - 1
		}
		if idx < 0 {
			continue
		}
		op := group[idx].rec
		if fail < 0 || earlierIllegal(op.ReturnNS, op.CallNS, op.Process, i, bestReturn, bestCall, bestProc, fail) {
			fail = i
			bestReturn = op.ReturnNS
			bestCall = op.CallNS
			bestProc = op.Process
		}
	}
	if fail < 0 || fail >= len(partials) {
		return FailureWindow{}, false
	}
	group := groups[fail]
	best := bestPartial(partials[fail], group)
	idx := firstIllegalIndex(group, best)
	if idx < 0 && len(group) > 0 {
		idx = len(group) - 1
	}
	if idx < 0 {
		return FailureWindow{}, false
	}
	window, illegalPos := selectFailureOps(group, best, idx)
	if len(window) == 0 || illegalPos < 0 || illegalPos >= len(window) {
		return FailureWindow{}, false
	}
	return FailureWindow{Key: keys[fail], Ops: window, Illegal: illegalPos}, true
}

func partitionIllegal(partials [][]int, n int) bool {
	longest := 0
	for _, lin := range partials {
		if len(lin) > longest {
			longest = len(lin)
		}
	}
	return longest < n
}

// earlierIllegal reports whether the candidate's first illegal operation
// happened before the current best. return_ns decides; call_ns, process,
// then partition index break ties.
func earlierIllegal(ret, call int64, proc, idx int, bestRet, bestCall int64, bestProc, bestIdx int) bool {
	if ret != bestRet {
		return ret < bestRet
	}
	if call != bestCall {
		return call < bestCall
	}
	if proc != bestProc {
		return proc < bestProc
	}
	return idx < bestIdx
}

func groupTimed(ops []timedOp) (keys []string, groups [][]timedOp) {
	buckets := map[string][]timedOp{}
	for _, op := range ops {
		key := op.rec.Key
		if _, ok := buckets[key]; !ok {
			keys = append(keys, key)
		}
		buckets[key] = append(buckets[key], op)
	}
	sort.Strings(keys)
	groups = make([][]timedOp, len(keys))
	for i, k := range keys {
		groups[i] = buckets[k]
	}
	return keys, groups
}

func bestPartial(partials [][]int, group []timedOp) []int {
	var best []int
	have := false
	for _, lin := range partials {
		if !validLin(lin, len(group)) {
			continue
		}
		if !have || partialBetter(lin, best, group) {
			cp := append([]int(nil), lin...)
			best = cp
			have = true
		}
	}
	return best
}

func validLin(lin []int, n int) bool {
	seen := make([]bool, n)
	for _, id := range lin {
		if id < 0 || id >= n || seen[id] {
			return false
		}
		seen[id] = true
	}
	return true
}

// partialBetter prefers a longer linearization, then the one that starts
// earlier, so a tied length keeps the prefix of the history rather than a
// later operation linearized alone.
func partialBetter(a, b []int, group []timedOp) bool {
	if len(a) != len(b) {
		return len(a) > len(b)
	}
	for i := 0; i < len(a); i++ {
		ao, bo := group[a[i]], group[b[i]]
		if ao.call != bo.call {
			return ao.call < bo.call
		}
		if ao.ret != bo.ret {
			return ao.ret < bo.ret
		}
		if ao.rec.Process != bo.rec.Process {
			return ao.rec.Process < bo.rec.Process
		}
	}
	return false
}

// firstIllegalIndex is the completed operation that could come next after
// lin (its call is before every other excluded return) but is not in lin.
// Status ok is preferred over info. The earliest return wins.
func firstIllegalIndex(group []timedOp, lin []int) int {
	included := make([]bool, len(group))
	for _, id := range lin {
		if id >= 0 && id < len(group) {
			included[id] = true
		}
	}
	minEnd := int64(0)
	found := false
	for i, op := range group {
		if included[i] {
			continue
		}
		if !found || op.ret < minEnd {
			minEnd = op.ret
			found = true
		}
	}
	if !found {
		return -1
	}
	best := -1
	consider := func(i int) {
		if best < 0 || illegalEarlier(group[i], group[best]) {
			best = i
		}
	}
	for i, op := range group {
		if included[i] || op.call >= minEnd {
			continue
		}
		consider(i)
	}
	if best >= 0 {
		return best
	}
	for i := range group {
		if !included[i] {
			consider(i)
		}
	}
	return best
}

func illegalEarlier(a, b timedOp) bool {
	aOK := a.rec.Status == StatusOK
	bOK := b.rec.Status == StatusOK
	if aOK != bOK {
		return aOK
	}
	if a.ret != b.ret {
		return a.ret < b.ret
	}
	if a.call != b.call {
		return a.call < b.call
	}
	return a.rec.Process < b.rec.Process
}

func selectFailureOps(group []timedOp, lin []int, illegal int) ([]OpRecord, int) {
	if illegal < 0 || illegal >= len(group) {
		return nil, 0
	}
	chosen := map[int]int{illegal: 0}
	tail := lin
	if len(tail) > 4 {
		tail = tail[len(tail)-4:]
	}
	for _, id := range tail {
		if id < 0 || id >= len(group) || id == illegal {
			continue
		}
		if _, ok := chosen[id]; !ok {
			chosen[id] = 1
		}
	}
	ill := group[illegal].rec
	for i, op := range group {
		if _, ok := chosen[i]; ok {
			continue
		}
		if rangesOverlap(op.rec.CallNS, op.rec.ReturnNS, ill.CallNS, ill.ReturnNS) {
			chosen[i] = 2
		}
	}
	if len(chosen) < 6 {
		type pair struct {
			i    int
			ret  int64
			call int64
		}
		var prev []pair
		for i, op := range group {
			if _, ok := chosen[i]; ok {
				continue
			}
			if op.rec.ReturnNS <= ill.CallNS {
				prev = append(prev, pair{i, op.rec.ReturnNS, op.rec.CallNS})
			}
		}
		sort.Slice(prev, func(a, b int) bool {
			if prev[a].ret != prev[b].ret {
				return prev[a].ret > prev[b].ret
			}
			if prev[a].call != prev[b].call {
				return prev[a].call > prev[b].call
			}
			return prev[a].i > prev[b].i
		})
		for _, p := range prev {
			chosen[p.i] = 3
			if len(chosen) >= 6 {
				break
			}
		}
	}
	if len(chosen) > 6 {
		type item struct {
			i    int
			pri  int
			dist int64
		}
		var items []item
		for i, pri := range chosen {
			if i == illegal {
				continue
			}
			items = append(items, item{i, pri, abs64(group[i].rec.CallNS - ill.CallNS)})
		}
		sort.Slice(items, func(a, b int) bool {
			if items[a].pri != items[b].pri {
				return items[a].pri < items[b].pri
			}
			if items[a].dist != items[b].dist {
				return items[a].dist < items[b].dist
			}
			return items[a].i < items[b].i
		})
		next := map[int]int{illegal: 0}
		for _, it := range items {
			if len(next) >= 6 {
				break
			}
			next[it.i] = it.pri
		}
		chosen = next
	}
	idxs := make([]int, 0, len(chosen))
	for i := range chosen {
		idxs = append(idxs, i)
	}
	sort.Slice(idxs, func(a, b int) bool {
		oa, ob := group[idxs[a]].rec, group[idxs[b]].rec
		if oa.CallNS != ob.CallNS {
			return oa.CallNS < ob.CallNS
		}
		if oa.ReturnNS != ob.ReturnNS {
			return oa.ReturnNS < ob.ReturnNS
		}
		if oa.Process != ob.Process {
			return oa.Process < ob.Process
		}
		return idxs[a] < idxs[b]
	})
	out := make([]OpRecord, len(idxs))
	illegalPos := 0
	for i, id := range idxs {
		out[i] = group[id].rec
		if id == illegal {
			illegalPos = i
		}
	}
	return out, illegalPos
}

func rangesOverlap(a0, a1, b0, b1 int64) bool {
	if a1 < a0 {
		a1 = a0
	}
	if b1 < b0 {
		b1 = b0
	}
	return a0 <= b1 && b0 <= a1
}

func abs64(n int64) int64 {
	if n < 0 {
		return -n
	}
	return n
}

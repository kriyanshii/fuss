package engine

import (
	"context"
	"errors"
	"fmt"
	"math/rand"
	"os"
	"os/exec"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"
	"unicode/utf8"
)

const (
	runCommandNotFound       = "run_command_not_found"
	runCommandFailed         = "run_command_failed"
	runCommandDefaultTimeout = 10 * time.Second
	runCommandOutputCap      = 2 * 1024
)

var fussEnvKeys = []string{
	"FUSS_PHASE",
	"FUSS_TARGET_ID",
	"FUSS_TARGET_INDEX",
	"FUSS_TARGET_CLIENT_ADDR",
	"FUSS_TARGET_CLIENT_PROXY_ADDR",
	"FUSS_TARGET_PEER_ADDR",
	"FUSS_TARGET_DATA_DIR",
	"FUSS_ALL_CLIENT_ADDRS",
	"FUSS_OTHER_CLIENT_ADDRS",
	"FUSS_OTHER_CLIENT_ADDR",
}

// runCommandSlot is one inject waiting for its paired heal_cmd.
type runCommandSlot struct {
	pair   string
	name   string
	target int
	action yamlNemesisAction
	healed bool
	timer  *time.Timer
	// healWait is closed when the AfterFunc callback returns. Teardown
	// waits on it only after releasing rt.mu.
	healWait chan struct{}
}

// stopHealTimerLocked cancels a heal timer. The caller holds rt.mu.
// A timer that has not fired is stopped and its wait channel is closed.
// A timer that already fired returns the channel the callback closes when
// the heal command goroutine finishes.
func (slot *runCommandSlot) stopHealTimerLocked() <-chan struct{} {
	if slot == nil {
		return nil
	}
	if slot.timer != nil {
		timer := slot.timer
		slot.timer = nil
		if timer.Stop() {
			slot.finishHealWaitLocked()
			return nil
		}
	}
	return slot.healWait
}

func (slot *runCommandSlot) finishHealWaitLocked() {
	if slot == nil || slot.healWait == nil {
		return
	}
	close(slot.healWait)
	slot.healWait = nil
}

// pendingHealWaitsLocked stops every pending run_command heal timer.
// The caller holds rt.mu and must wait on the returned channels only
// after releasing it.
func (rt *topologyRuntime) pendingHealWaitsLocked() []<-chan struct{} {
	if rt == nil || rt.Nemesis == nil {
		return nil
	}
	var waits []<-chan struct{}
	seen := make(map[<-chan struct{}]bool)
	for _, slot := range rt.Nemesis.pending {
		ch := slot.stopHealTimerLocked()
		if ch == nil || seen[ch] {
			continue
		}
		seen[ch] = true
		waits = append(waits, ch)
	}
	return waits
}

type runCommandResult struct {
	Started  bool
	ExitCode int
	TimedOut bool
	NotFound bool
	Duration time.Duration
	Stdout   string
	Stderr   string
	Err      error
}

func (r runCommandResult) failed() bool {
	return r.failedExpect(nil)
}

func (r runCommandResult) failedExpect(expect []int) bool {
	if r.NotFound || r.TimedOut {
		return true
	}
	if !r.Started {
		return r.Err != nil
	}
	return !exitExpected(r.ExitCode, expect)
}

func defaultExpectExit() []int { return []int{0} }

func cloneExpectExit(in []int) []int {
	if len(in) == 0 {
		return defaultExpectExit()
	}
	return append([]int(nil), in...)
}

func exitExpected(code int, expect []int) bool {
	if len(expect) == 0 {
		expect = defaultExpectExit()
	}
	for _, want := range expect {
		if code == want {
			return true
		}
	}
	return false
}

func validateExpectExit(path string, a *yamlNemesisAction) error {
	if a.ExpectExit == nil {
		a.expectExit = defaultExpectExit()
		return nil
	}
	if len(a.ExpectExit) == 0 {
		return fmt.Errorf("target-config %s: run_command expect_exit is empty", path)
	}
	seen := map[int]bool{}
	out := make([]int, 0, len(a.ExpectExit))
	for _, code := range a.ExpectExit {
		if code < 0 || code > 255 {
			return fmt.Errorf("target-config %s: run_command expect_exit %d is outside 0-255", path, code)
		}
		if seen[code] {
			continue
		}
		seen[code] = true
		out = append(out, code)
	}
	a.expectExit = out
	return nil
}

type commandTally struct {
	Attempted int `json:"attempted"`
	Landed    int `json:"landed"`
	TimedOut  int `json:"timed_out"`
}

func tallyRunCommands(events []NemesisEvent) map[string]commandTally {
	var out map[string]commandTally
	for _, ev := range events {
		if ev.Action != "run_command" {
			continue
		}
		if ev.Phase != "" && ev.Phase != "inject" {
			continue
		}
		name := ev.Name
		if name == "" {
			name = "run_command"
		}
		if out == nil {
			out = map[string]commandTally{}
		}
		tally := out[name]
		tally.Attempted++
		if ev.TimedOut {
			tally.TimedOut++
		}
		if runCommandInjectSucceeded(ev) {
			tally.Landed++
		}
		out[name] = tally
	}
	return out
}

// buildFussCommandEnv inherits base (os.Environ when nil) and sets the FUSS_*
// keys from the live topology. target < 0 is target: none. Client lists use
// direct client addresses, in node-index order.
func buildFussCommandEnv(base []string, nodes []TopologyNode, target int, phase string) []string {
	ordered := append([]TopologyNode(nil), nodes...)
	slices.SortStableFunc(ordered, func(a, b TopologyNode) int { return a.I - b.I })
	var found *TopologyNode
	if target >= 0 {
		for i := range ordered {
			if ordered[i].I == target {
				found = &ordered[i]
				break
			}
		}
	}
	id, index, client, proxyAddr, peer, data := "", "", "", "", "", ""
	if found != nil {
		id = found.ID
		if id == "" {
			id = nodeName(found.I)
		}
		index = strconv.Itoa(found.I)
		client = found.ClientAddr
		proxyAddr = found.ClientProxyAddr
		peer = found.PeerAddr
		data = found.DataDir
	}
	var all, other []string
	for _, n := range ordered {
		if n.Sidecar || n.ClientAddr == "" {
			continue
		}
		all = append(all, n.ClientAddr)
		nid := n.ID
		if nid == "" {
			nid = nodeName(n.I)
		}
		if target < 0 || nid != id {
			other = append(other, n.ClientAddr)
		}
	}
	otherFirst := ""
	if len(other) > 0 {
		otherFirst = other[0]
	}
	vals := map[string]string{
		"FUSS_PHASE":                    phase,
		"FUSS_TARGET_ID":                id,
		"FUSS_TARGET_INDEX":             index,
		"FUSS_TARGET_CLIENT_ADDR":       client,
		"FUSS_TARGET_CLIENT_PROXY_ADDR": proxyAddr,
		"FUSS_TARGET_PEER_ADDR":         peer,
		"FUSS_TARGET_DATA_DIR":          data,
		"FUSS_ALL_CLIENT_ADDRS":         strings.Join(all, ","),
		"FUSS_OTHER_CLIENT_ADDRS":       strings.Join(other, ","),
		"FUSS_OTHER_CLIENT_ADDR":        otherFirst,
	}
	if base == nil {
		base = os.Environ()
	}
	drop := make(map[string]bool, len(fussEnvKeys))
	for _, k := range fussEnvKeys {
		drop[k] = true
	}
	out := make([]string, 0, len(base)+len(fussEnvKeys))
	for _, entry := range base {
		key, _, ok := strings.Cut(entry, "=")
		if ok && drop[key] {
			continue
		}
		out = append(out, entry)
	}
	for _, key := range fussEnvKeys {
		out = append(out, key+"="+vals[key])
	}
	return out
}

// runFussCommand execs argv directly. timeout and a cancelled ctx both SIGKILL
// the process group started with Setpgid.
func runFussCommand(ctx context.Context, argv, env []string, timeout time.Duration) runCommandResult {
	res := runCommandResult{ExitCode: -1}
	if len(argv) == 0 || strings.TrimSpace(argv[0]) == "" {
		res.Err = fmt.Errorf("empty command")
		res.NotFound = true
		return res
	}
	if timeout <= 0 {
		timeout = runCommandDefaultTimeout
	}
	if ctx == nil {
		ctx = context.Background()
	}
	cctx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()
	cmd := trialCommand(cctx, argv[0], argv[1:]...)
	cmd.Env = env
	stdout := &tailWriter{limit: runCommandOutputCap}
	stderr := &tailWriter{limit: runCommandOutputCap}
	cmd.Stdout = stdout
	cmd.Stderr = stderr
	start := time.Now()
	if err := cmd.Start(); err != nil {
		res.Duration = time.Since(start)
		res.Err = err
		res.NotFound = errors.Is(err, exec.ErrNotFound) || errors.Is(err, os.ErrNotExist)
		res.Stdout = stdout.tail()
		res.Stderr = stderr.tail()
		return res
	}
	res.Started = true
	pid := cmd.Process.Pid
	waitErr := waitTrialCommand(cmd)
	res.Duration = time.Since(start)
	if cmd.ProcessState != nil {
		res.ExitCode = cmd.ProcessState.ExitCode()
	}
	if cctx.Err() != nil || ctx.Err() != nil || diedOfKill(cmd) {
		_ = kill(cmd)
		_ = waitProcessGroupGone(pid, 2*time.Second)
	}
	res.Stdout = stdout.tail()
	res.Stderr = stderr.tail()
	res.Err = waitErr
	if ctx.Err() == nil && errors.Is(cctx.Err(), context.DeadlineExceeded) {
		res.TimedOut = true
	}
	return res
}

type tailWriter struct {
	mu    sync.Mutex
	buf   []byte
	limit int
}

func (w *tailWriter) Write(p []byte) (int, error) {
	w.mu.Lock()
	defer w.mu.Unlock()
	if w.limit <= 0 {
		w.limit = runCommandOutputCap
	}
	keep := w.limit + utf8.UTFMax
	w.buf = append(w.buf, p...)
	if len(w.buf) > keep {
		w.buf = append([]byte(nil), w.buf[len(w.buf)-keep:]...)
	}
	return len(p), nil
}

func (w *tailWriter) tail() string {
	w.mu.Lock()
	defer w.mu.Unlock()
	limit := w.limit
	if limit <= 0 {
		limit = runCommandOutputCap
	}
	return suffixBytes(string(w.buf), limit)
}

func beginNemesisSchedule(t *BaseTrial) (context.Context, context.CancelFunc) {
	parent := context.Background()
	if t != nil && t.Context() != nil {
		parent = t.Context()
	}
	ctx, cancel := context.WithCancel(parent)
	if t != nil {
		t.Data()["nemesis_cancel"] = cancel
	}
	return ctx, cancel
}

func (y *YAMLAdapter) markNemesisAborted(rt *topologyRuntime) {
	rt.mu.Lock()
	defer rt.mu.Unlock()
	if rt.Nemesis == nil {
		rt.Nemesis = &nemesisRun{}
	}
	rt.Nemesis.Done = true
	rt.Nemesis.ReadyOK = true
}

func contextDone(t *BaseTrial) bool {
	return t != nil && t.Context() != nil && t.Context().Err() != nil
}

func (y *YAMLAdapter) fireRunCommand(t *BaseTrial, rt *topologyRuntime, action yamlNemesisAction, rng *rand.Rand, origin time.Time) {
	n := 0
	if rt != nil {
		n = len(rt.Nodes)
	}
	target, err := y.runCommandTarget(t, action, n, rng)
	if err != nil {
		if rt != nil {
			y.recordRunEvent(rt, origin, action, -1, "inject", "", runCommandResult{Err: err, Stderr: err.Error()})
		}
		y.abortRunCommand(t, rt, runCommandFailed+": "+err.Error())
		return
	}
	normalizeRunAction(&action)
	pair := ""
	if rt != nil {
		pair = rt.nextRunPair()
	}
	if reason := y.execRunPhase(t, rt, action, target, "inject", pair, origin); reason != "" {
		y.abortRunCommand(t, rt, reason)
		return
	}
	if contextDone(t) || len(action.HealCmd) == 0 || rt == nil {
		return
	}
	y.armRunHeal(t, rt, action, target, pair, origin, true)
}

func (y *YAMLAdapter) replayRunCommand(t *BaseTrial, rt *topologyRuntime, ev NemesisEvent, origin time.Time) {
	action, target := actionFromRunEventFor(ev, y.cfg.Topology)
	phase := ev.Phase
	if phase == "" {
		phase = "inject"
	}
	pair := ev.Pair
	if phase == "heal" {
		y.runPairedHeal(t, rt, action, target, pair, origin)
		return
	}
	if pair == "" && rt != nil {
		pair = rt.nextRunPair()
	}
	if reason := y.execRunPhase(t, rt, action, target, "inject", pair, origin); reason != "" {
		y.abortRunCommand(t, rt, reason)
		return
	}
	if contextDone(t) || len(action.HealCmd) == 0 || rt == nil {
		return
	}
	y.armRunHeal(t, rt, action, target, pair, origin, false)
}

func (y *YAMLAdapter) runCommandTarget(t *BaseTrial, action yamlNemesisAction, n int, rng *rand.Rand) (int, error) {
	if strings.TrimSpace(action.Target) == "none" {
		return -1, nil
	}
	return y.nemesisTarget(t, action, n, rng)
}

func normalizeRunAction(action *yamlNemesisAction) {
	if strings.TrimSpace(action.Name) == "" {
		action.Name = "run_command"
	}
	if strings.TrimSpace(action.OnError) == "" {
		action.OnError = "record"
	}
	if action.cmdTimeout <= 0 {
		action.cmdTimeout = runCommandDefaultTimeout
	}
	if len(action.expectExit) == 0 {
		action.expectExit = cloneExpectExit(action.ExpectExit)
	}
}

func (y *YAMLAdapter) execRunPhase(t *BaseTrial, rt *topologyRuntime, action yamlNemesisAction, target int, phase, pair string, origin time.Time) string {
	if contextDone(t) {
		return ""
	}
	normalizeRunAction(&action)
	var nodes []TopologyNode
	if rt != nil {
		nodes = rt.evidence()
	}
	env := buildFussCommandEnv(os.Environ(), nodes, target, phase)
	argv := action.Cmd
	if phase == "heal" {
		argv = action.HealCmd
	}
	ctx := context.Background()
	if t != nil && t.Context() != nil {
		ctx = t.Context()
	}
	res := runFussCommand(ctx, y.anchorArgv(argv), env, action.cmdTimeout)
	if rt != nil {
		y.recordRunEvent(rt, origin, action, target, phase, pair, res)
	}
	if ctx.Err() != nil {
		return ""
	}
	if res.NotFound {
		bin := ""
		if len(argv) > 0 {
			bin = argv[0]
		}
		return runCommandNotFound + ": " + bin
	}
	if action.OnError == "fail_trial" && res.failedExpect(action.expectExit) {
		if res.TimedOut {
			return runCommandFailed + ": " + phase + " timed out"
		}
		return fmt.Sprintf("%s: %s exit %d", runCommandFailed, phase, res.ExitCode)
	}
	return ""
}

func (y *YAMLAdapter) recordRunEvent(rt *topologyRuntime, origin time.Time, action yamlNemesisAction, target int, phase, pair string, res runCommandResult) {
	when := time.Now()
	ev := NemesisEvent{
		Action:     "run_command",
		Name:       action.Name,
		Phase:      phase,
		Cmd:        cloneArgs(action.Cmd),
		HealCmd:    cloneArgs(action.HealCmd),
		TimeoutMS:  action.cmdTimeout.Milliseconds(),
		OnError:    action.OnError,
		ExpectExit: cloneExpectExit(action.expectExit),
		DurationMS: res.Duration.Milliseconds(),
		TimedOut:   res.TimedOut,
		StdoutTail: res.Stdout,
		StderrTail: res.Stderr,
		Pair:       pair,
	}
	if ev.Name == "" {
		ev.Name = "run_command"
	}
	if ev.OnError == "" {
		ev.OnError = "record"
	}
	if res.Started {
		ev.ExitCode = intPtr(res.ExitCode)
	}
	if phase == "" || phase == "inject" {
		ev.Landed = runCommandInjectSucceeded(ev)
	}
	if target >= 0 {
		ev.TargetNodeID = rt.nodeID(target)
		ev.TargetIndex = intPtr(target)
		ev.Targets = []string{ev.TargetNodeID}
	}
	at := when.Sub(origin)
	if at < 0 {
		at = 0
	}
	ev.AtMS = at.Milliseconds()
	rt.recordNemesisAt(origin, when, ev)
}

func (y *YAMLAdapter) armRunHeal(t *BaseTrial, rt *topologyRuntime, action yamlNemesisAction, target int, pair string, origin time.Time, scheduleTimer bool) {
	action.Cmd = cloneArgs(action.Cmd)
	action.HealCmd = cloneArgs(action.HealCmd)
	slot := &runCommandSlot{
		pair:   pair,
		name:   action.Name,
		target: target,
		action: action,
	}
	if !rt.trackRunInject(slot) {
		return
	}
	if !scheduleTimer || action.holdFor <= 0 {
		return
	}
	rt.mu.Lock()
	defer rt.mu.Unlock()
	if rt.Stopped || slot.healed || (rt.Nemesis != nil && rt.Nemesis.suppressHeal) {
		return
	}
	slot.healWait = make(chan struct{})
	slot.timer = time.AfterFunc(action.holdFor, func() {
		defer func() {
			rt.mu.Lock()
			slot.finishHealWaitLocked()
			rt.mu.Unlock()
		}()
		if contextDone(t) {
			return
		}
		y.runPairedHeal(t, rt, action, target, pair, origin)
	})
}

func (y *YAMLAdapter) runPairedHeal(t *BaseTrial, rt *topologyRuntime, fallback yamlNemesisAction, fallbackTarget int, pair string, origin time.Time) {
	if contextDone(t) || rt.healSuppressed() {
		return
	}
	action, target, run := rt.takeRunHeal(pair)
	if !run {
		return
	}
	if len(action.HealCmd) == 0 {
		action = fallback
		target = fallbackTarget
	}
	if reason := y.execRunPhase(t, rt, action, target, "heal", pair, origin); reason != "" {
		y.abortRunCommand(t, rt, reason)
	}
}

func (y *YAMLAdapter) healPendingRunCommands(t *BaseTrial, rt *topologyRuntime, origin time.Time) {
	if contextDone(t) || rt == nil || rt.healSuppressed() {
		return
	}
	rt.mu.Lock()
	var due []*runCommandSlot
	if rt.Nemesis != nil && !rt.Nemesis.suppressHeal {
		if rt.Nemesis.donePairs == nil {
			rt.Nemesis.donePairs = map[string]bool{}
		}
		for _, slot := range rt.Nemesis.pending {
			_ = slot.stopHealTimerLocked()
			if slot.healed || rt.Nemesis.donePairs[slot.pair] {
				slot.healed = true
				continue
			}
			slot.healed = true
			rt.Nemesis.donePairs[slot.pair] = true
			due = append(due, slot)
		}
	}
	rt.mu.Unlock()
	for _, slot := range due {
		if contextDone(t) {
			return
		}
		if reason := y.execRunPhase(t, rt, slot.action, slot.target, "heal", slot.pair, origin); reason != "" {
			y.abortRunCommand(t, rt, reason)
			return
		}
	}
}

func (rt *topologyRuntime) nextRunPair() string {
	rt.mu.Lock()
	defer rt.mu.Unlock()
	if rt.Nemesis == nil {
		rt.Nemesis = &nemesisRun{}
	}
	rt.Nemesis.runSeq++
	return strconv.Itoa(rt.Nemesis.runSeq)
}

func (rt *topologyRuntime) trackRunInject(slot *runCommandSlot) bool {
	rt.mu.Lock()
	defer rt.mu.Unlock()
	if rt.Nemesis == nil {
		rt.Nemesis = &nemesisRun{}
	}
	if rt.Nemesis.donePairs == nil {
		rt.Nemesis.donePairs = map[string]bool{}
	}
	if rt.Nemesis.donePairs[slot.pair] || rt.Nemesis.suppressHeal {
		slot.healed = true
		rt.Nemesis.pending = append(rt.Nemesis.pending, slot)
		return false
	}
	rt.Nemesis.pending = append(rt.Nemesis.pending, slot)
	return true
}

// takeRunHeal reports whether the caller should run heal_cmd. A zero action
// means there was no waiting slot and the caller uses its own command.
func (rt *topologyRuntime) takeRunHeal(pair string) (yamlNemesisAction, int, bool) {
	rt.mu.Lock()
	defer rt.mu.Unlock()
	if rt.Nemesis == nil {
		rt.Nemesis = &nemesisRun{}
	}
	if rt.Nemesis.suppressHeal {
		return yamlNemesisAction{}, -1, false
	}
	if rt.Nemesis.donePairs == nil {
		rt.Nemesis.donePairs = map[string]bool{}
	}
	if rt.Nemesis.donePairs[pair] {
		return yamlNemesisAction{}, -1, false
	}
	for _, slot := range rt.Nemesis.pending {
		if slot.pair != pair {
			continue
		}
		if slot.healed {
			return yamlNemesisAction{}, -1, false
		}
		slot.healed = true
		_ = slot.stopHealTimerLocked()
		rt.Nemesis.donePairs[pair] = true
		return slot.action, slot.target, true
	}
	rt.Nemesis.donePairs[pair] = true
	return yamlNemesisAction{}, -1, true
}

func (rt *topologyRuntime) healSuppressed() bool {
	if rt == nil {
		return true
	}
	rt.mu.Lock()
	defer rt.mu.Unlock()
	return rt.Nemesis != nil && rt.Nemesis.suppressHeal
}

func (y *YAMLAdapter) abortRunCommand(t *BaseTrial, rt *topologyRuntime, reason string) {
	if rt != nil {
		rt.mu.Lock()
		if rt.Nemesis == nil {
			rt.Nemesis = &nemesisRun{}
		}
		if rt.Nemesis.AbortReason == "" {
			rt.Nemesis.AbortReason = reason
		}
		rt.Nemesis.suppressHeal = true
		for _, slot := range rt.Nemesis.pending {
			_ = slot.stopHealTimerLocked()
		}
		rt.mu.Unlock()
	}
	if t == nil {
		return
	}
	if cancel, ok := t.Data()["nemesis_cancel"].(context.CancelFunc); ok {
		cancel()
	}
}

func actionFromRunEvent(ev NemesisEvent) (yamlNemesisAction, int) {
	return actionFromRunEventFor(ev, yamlTopology{})
}

func actionFromRunEventFor(ev NemesisEvent, topo yamlTopology) (yamlNemesisAction, int) {
	action := yamlNemesisAction{
		Type:       "run_command",
		Name:       ev.Name,
		Cmd:        cloneArgs(ev.Cmd),
		HealCmd:    cloneArgs(ev.HealCmd),
		OnError:    ev.OnError,
		ExpectExit: cloneExpectExit(ev.ExpectExit),
		Target:     "none",
		cmdTimeout: runCommandDefaultTimeout,
		expectExit: cloneExpectExit(ev.ExpectExit),
	}
	if ev.TimeoutMS > 0 {
		action.cmdTimeout = time.Duration(ev.TimeoutMS) * time.Millisecond
	}
	normalizeRunAction(&action)
	resolve := func(raw string) (int, error) {
		if topo.isRoleBased() {
			return topo.resolveNodeID(raw)
		}
		return parseNodeRef(raw)
	}
	target := -1
	switch {
	case ev.TargetIndex != nil:
		target = *ev.TargetIndex
	case ev.TargetNodeID != "":
		if idx, err := resolve(ev.TargetNodeID); err == nil {
			target = idx
		}
	case len(ev.Targets) == 1:
		if idx, err := resolve(ev.Targets[0]); err == nil {
			target = idx
		}
	}
	if target >= 0 {
		action.Target = topo.nodeID(target)
	}
	return action, target
}

func cloneArgs(in []string) []string {
	if in == nil {
		return nil
	}
	return append([]string(nil), in...)
}

func intPtr(n int) *int {
	return &n
}

package engine

import (
	"context"
	"fmt"
	"math/rand"
	"os"
	"slices"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"time"

	"github.com/kriyanshii/fuss/internal/crashfs"
	"github.com/kriyanshii/fuss/proxy"
)

// nemesisRun is the schedule for one trial: the event log and the recovery clock.
type nemesisRun struct {
	Events        []NemesisEvent
	Done          bool
	ReadyChecked  bool
	ReadyOK       bool
	ReadyFailures []nodeReadyFailure
	Err           string
	QuietStarted  time.Time
	QuietFinished time.Time
	QuietStartNS  int64
	QuietEndNS    int64
	CheckStarted  time.Time
	// AbortReason stops the trial as UNKNOWN. suppressHeal blocks a paired
	// heal_cmd after fail_trial, a missing executable, or cancellation.
	AbortReason  string
	suppressHeal bool
	pending      []*runCommandSlot
	donePairs    map[string]bool
	runSeq       int
}

func (rt *topologyRuntime) nemesisEvents() (events []NemesisEvent, ran bool) {
	rt.mu.Lock()
	defer rt.mu.Unlock()
	if rt.Nemesis == nil {
		return nil, false
	}
	out := make([]NemesisEvent, len(rt.Nemesis.Events))
	copy(out, rt.Nemesis.Events)
	return out, true
}

func (rt *topologyRuntime) recordNemesis(origin time.Time, e NemesisEvent) {
	rt.recordNemesisAt(origin, time.Now(), e)
}

func (rt *topologyRuntime) recordNemesisAt(origin, when time.Time, e NemesisEvent) {
	e.TimestampNS = when.Sub(origin).Nanoseconds()
	if e.TimestampNS < 0 {
		e.TimestampNS = 0
	}
	rt.mu.Lock()
	if rt.Nemesis == nil {
		rt.Nemesis = &nemesisRun{}
	}
	rt.Nemesis.Events = append(rt.Nemesis.Events, e)
	rt.mu.Unlock()
}

// runNemesis drives the schedule from the trial RNG, then heals, restarts
// dead nodes, waits quiet_period, and re-checks ready before the caller checks.
func (y *YAMLAdapter) runNemesis(t *BaseTrial, rng *rand.Rand) error {
	rt, ok := t.Data()["topology"].(*topologyRuntime)
	if !ok || rt == nil {
		return fmt.Errorf("nemesis: topology is not running")
	}
	if fixed, ok := t.Data()["nemesis_fixed"].([]NemesisEvent); ok {
		return y.runFixedNemesis(t, rt, rng, fixed)
	}
	spec := y.cfg.Nemesis
	workloadRNG := deriveRand(rng)
	var listRNG *rand.Rand
	if y.listAppendEnabled() {
		listRNG = deriveRand(rng)
	}
	weights := make([]int, len(spec.Actions))
	for i, a := range spec.Actions {
		weights[i] = a.Weight
	}
	fires := nemesisFireCount(spec.duration, spec.interval)
	picks := make([]int, fires)
	for i := range picks {
		picks[i] = pickWeighted(rng, weights)
	}
	rt.mu.Lock()
	if rt.Nemesis == nil {
		rt.Nemesis = &nemesisRun{}
	}
	rt.mu.Unlock()
	// origin is scheduleStart for both nemesis_events.json and history.jsonl.
	origin := time.Now()
	rt.nemesisOrigin = origin
	t.Data()["schedule_start"] = origin
	if watch := y.startLeaderWatch(t); watch != nil {
		defer func() {
			t.Data()["leader_samples"] = watch.finish()
		}()
	}
	var stop func()
	if y.workloadActive() {
		var err error
		stop, err = y.startWorkload(t, rt, workloadRNG, origin)
		if err != nil {
			return err
		}
		defer stop()
	}
	var stopList func()
	if y.listAppendEnabled() {
		var err error
		stopList, err = y.startListAppend(t, listRNG)
		if err != nil {
			return err
		}
		defer stopList()
	}
	schedCtx, schedCancel := beginNemesisSchedule(t)
	defer schedCancel()
	if pool, _ := t.Data()["pipe_pool"].(*pipePool); pool != nil {
		pool.setTrialCancel(schedCancel)
	}
	quietStart, quietEnd := scheduleNemesis(schedCtx, spec.warmup, spec.duration, spec.interval, spec.quiet, fires, func(i int) {
		if i < 0 || i >= len(picks) {
			return
		}
		at := spec.warmup + time.Duration(i)*spec.interval
		rt.setCorruptAt(at.Nanoseconds())
		y.fireNemesis(t, rt, spec.Actions[picks[i]], rng, origin)
	}, func() {
		if stopList != nil {
			stopList()
		}
		y.nemesisRecover(t, rt, origin)
	}, func() {
		if stop != nil {
			stop()
		}
		y.nemesisReady(t, rt)
	})
	if err := t.Context().Err(); err != nil {
		return err
	}
	if err := pipePoolFatal(t); err != nil {
		return err
	}
	if rt.Nemesis != nil && rt.Nemesis.AbortReason != "" {
		y.markNemesisAborted(rt)
		return nil
	}
	startNS := quietStart.Sub(origin).Nanoseconds()
	endNS := quietEnd.Sub(origin).Nanoseconds()
	if startNS < 0 {
		startNS = 0
	}
	if endNS < startNS {
		endNS = startNS
	}
	rt.mu.Lock()
	rt.Nemesis.QuietStarted = quietStart
	rt.Nemesis.QuietFinished = quietEnd
	rt.Nemesis.QuietStartNS = startNS
	rt.Nemesis.QuietEndNS = endNS
	rt.Nemesis.Done = true
	rt.mu.Unlock()
	t.Data()["quiet_start_ns"] = startNS
	t.Data()["quiet_end_ns"] = endNS
	return nil
}

// leaderWatch polls node_file values for leader_changed. Samples include a
// missing file as "", so empty then a leader counts as a change, and a file
// that never exists does not.
type leaderWatch struct {
	mu      sync.Mutex
	once    sync.Once
	samples map[string][]string
	paths   []string
	stop    chan struct{}
	done    chan struct{}
}

func (y *YAMLAdapter) startLeaderWatch(t *BaseTrial) *leaderWatch {
	var paths []string
	seen := map[string]bool{}
	vars := y.vars(t, "")
	for _, p := range y.cfg.Properties.Sometimes {
		if p.LeaderChanged == nil {
			continue
		}
		path := expandTemplates(p.LeaderChanged.NodeFile, vars)
		if path == "" || seen[path] {
			continue
		}
		seen[path] = true
		paths = append(paths, path)
	}
	if len(paths) == 0 {
		return nil
	}
	w := &leaderWatch{
		samples: map[string][]string{},
		paths:   paths,
		stop:    make(chan struct{}),
		done:    make(chan struct{}),
	}
	w.sample()
	go w.run()
	return w
}

func (w *leaderWatch) sample() {
	w.mu.Lock()
	defer w.mu.Unlock()
	for _, path := range w.paths {
		v := readLeaderValue(path)
		seq := w.samples[path]
		if len(seq) == 0 || seq[len(seq)-1] != v {
			w.samples[path] = append(seq, v)
		}
	}
}

func readLeaderValue(path string) string {
	b, err := os.ReadFile(path)
	if err != nil {
		return ""
	}
	if i := strings.IndexAny(string(b), "\r\n"); i >= 0 {
		return strings.TrimSpace(string(b)[:i])
	}
	return strings.TrimSpace(string(b))
}

func (w *leaderWatch) run() {
	defer close(w.done)
	tick := time.NewTicker(10 * time.Millisecond)
	defer tick.Stop()
	for {
		select {
		case <-w.stop:
			w.sample()
			return
		case <-tick.C:
			w.sample()
		}
	}
}

func (w *leaderWatch) finish() map[string][]string {
	w.once.Do(func() { close(w.stop) })
	<-w.done
	w.mu.Lock()
	defer w.mu.Unlock()
	out := make(map[string][]string, len(w.samples))
	for k, v := range w.samples {
		out[k] = append([]string(nil), v...)
	}
	return out
}

// runFixedNemesis fires events at their recorded timestamp_ns. The weighted
// table is not drawn. warmup is already inside those timestamps. Recovery,
// restarts, quiet_period, and the seeded workload still run.
func (y *YAMLAdapter) runFixedNemesis(t *BaseTrial, rt *topologyRuntime, rng *rand.Rand, events []NemesisEvent) error {
	workloadRNG := deriveRand(rng)
	var listRNG *rand.Rand
	if y.listAppendEnabled() {
		listRNG = deriveRand(rng)
	}
	rt.mu.Lock()
	if rt.Nemesis == nil {
		rt.Nemesis = &nemesisRun{}
	}
	rt.mu.Unlock()
	origin := time.Now()
	rt.nemesisOrigin = origin
	t.Data()["schedule_start"] = origin
	if watch := y.startLeaderWatch(t); watch != nil {
		defer func() {
			t.Data()["leader_samples"] = watch.finish()
		}()
	}
	var stop func()
	if y.workloadActive() {
		var err error
		stop, err = y.startWorkload(t, rt, workloadRNG, origin)
		if err != nil {
			return err
		}
		defer stop()
	}
	var stopList func()
	if y.listAppendEnabled() {
		var err error
		stopList, err = y.startListAppend(t, listRNG)
		if err != nil {
			return err
		}
		defer stopList()
	}
	spec := y.cfg.Nemesis
	windowEnd := spec.warmup + spec.duration
	schedCtx, schedCancel := beginNemesisSchedule(t)
	defer schedCancel()
	if pool, _ := t.Data()["pipe_pool"].(*pipePool); pool != nil {
		pool.setTrialCancel(schedCancel)
	}
	quietStart, quietEnd := scheduleFixedNemesis(schedCtx, origin, windowEnd, spec.quiet, shrinkableFaults(events), func(ev NemesisEvent) {
		y.replayNemesisEvent(t, rt, ev, rng, origin)
	}, func() {
		if stopList != nil {
			stopList()
		}
		y.nemesisRecover(t, rt, origin)
	}, func() {
		if stop != nil {
			stop()
		}
		y.nemesisReady(t, rt)
	})
	if err := t.Context().Err(); err != nil {
		return err
	}
	if err := pipePoolFatal(t); err != nil {
		return err
	}
	if rt.Nemesis != nil && rt.Nemesis.AbortReason != "" {
		y.markNemesisAborted(rt)
		return nil
	}
	startNS := quietStart.Sub(origin).Nanoseconds()
	endNS := quietEnd.Sub(origin).Nanoseconds()
	if startNS < 0 {
		startNS = 0
	}
	if endNS < startNS {
		endNS = startNS
	}
	rt.mu.Lock()
	rt.Nemesis.QuietStarted = quietStart
	rt.Nemesis.QuietFinished = quietEnd
	rt.Nemesis.QuietStartNS = startNS
	rt.Nemesis.QuietEndNS = endNS
	rt.Nemesis.Done = true
	rt.mu.Unlock()
	t.Data()["quiet_start_ns"] = startNS
	t.Data()["quiet_end_ns"] = endNS
	return nil
}

// replayNemesisEvent fires one recorded event at the nodes it names.
// partition_halves uses the minority list in details. Other actions use
// the recorded targets so a random draw is not repeated.
func (y *YAMLAdapter) replayNemesisEvent(t *BaseTrial, rt *topologyRuntime, ev NemesisEvent, rng *rand.Rand, origin time.Time) {
	if ev.Action == "run_command" {
		y.replayRunCommand(t, rt, ev, origin)
		return
	}
	action := y.actionForReplay(ev)
	if ev.Action == "partition_halves" {
		if minor, ok := minorityFromDetailsFor(ev.Details, y.cfg.Topology); ok {
			targets, details := y.partitionMinority(rt, action, rng, minor)
			rt.recordNemesis(origin, NemesisEvent{
				Action:    action.Type,
				Targets:   targets,
				Mode:      action.Mode,
				Direction: action.Direction,
				Flow:      action.Flow,
				Details:   actionDetails(action, details),
			})
			return
		}
	}
	if ev.Action == "power_cut" && len(ev.Targets) > 0 {
		indices, err := parseTargetIndicesFor(ev.Targets, len(rt.Nodes), y.cfg.Topology)
		when := time.Now()
		replayEv := NemesisEvent{
			Action:  action.Type,
			Targets: append([]string(nil), ev.Targets...),
		}
		if err != nil {
			replayEv.Details = actionDetails(action, "error="+err.Error())
		} else {
			replayEv.Details = actionDetails(action, y.powerCutNodesFor(t, rt, indices, action.restartDelay, cutOptions(t, rt, action)))
		}
		rt.recordNemesisAt(origin, when, replayEv)
		return
	}
	if ev.Action == "pause_node" && len(ev.Targets) > 0 {
		indices, err := parseTargetIndicesFor(ev.Targets, len(rt.Nodes), y.cfg.Topology)
		replayEv := NemesisEvent{
			Action:  action.Type,
			Targets: append([]string(nil), ev.Targets...),
		}
		if err != nil {
			replayEv.Details = actionDetails(action, "error="+err.Error())
		} else {
			replayEv.Details = actionDetails(action, y.pauseNodesFor(rt, indices, action.pauseFor))
		}
		rt.recordNemesis(origin, replayEv)
		return
	}
	if ev.Action == "kill_node" {
		at := ev.TimestampNS
		if raw := nemesisDetail(ev.Details, "corrupt_at"); raw != "" {
			if parsed, err := strconv.ParseInt(raw, 10, 64); err == nil {
				at = parsed
			}
		}
		rt.setCorruptAt(at)
	}
	y.fireNemesis(t, rt, action, rng, origin)
}

func parseTargetIndices(targets []string, n int) ([]int, error) {
	return parseTargetIndicesFor(targets, n, yamlTopology{Nodes: n})
}

func parseTargetIndicesFor(targets []string, n int, topo yamlTopology) ([]int, error) {
	indices := make([]int, 0, len(targets))
	seen := make(map[int]bool, len(targets))
	for _, name := range targets {
		var (
			idx int
			err error
		)
		if topo.isRoleBased() {
			idx, err = topo.resolveNodeID(name)
		} else {
			idx, err = parseNodeRef(name)
		}
		if err != nil {
			return nil, err
		}
		if idx < 0 || idx >= n {
			return nil, fmt.Errorf("node %d outside 0..%d", idx, n-1)
		}
		if !seen[idx] {
			seen[idx] = true
			indices = append(indices, idx)
		}
	}
	return indices, nil
}

func (y *YAMLAdapter) actionForReplay(ev NemesisEvent) yamlNemesisAction {
	var found *yamlNemesisAction
	for i := range y.cfg.Nemesis.Actions {
		a := &y.cfg.Nemesis.Actions[i]
		if a.Type != ev.Action {
			continue
		}
		if found == nil {
			found = a
		}
		if ev.Mode != "" && a.Mode == ev.Mode {
			found = a
			break
		}
	}
	var match yamlNemesisAction
	if found != nil {
		match = *found
	} else {
		match = yamlNemesisAction{Type: ev.Action, Mode: ev.Mode, Direction: ev.Direction, Flow: ev.Flow}
	}
	if ev.Mode != "" {
		match.Mode = ev.Mode
	}
	if ev.Direction != "" {
		match.Direction = ev.Direction
	}
	if ev.Flow != "" {
		match.Flow = ev.Flow
	}
	if ev.Action == "kill_node" {
		if raw := nemesisDetail(ev.Details, "restart_delay"); raw != "" {
			if delay, err := time.ParseDuration(raw); err == nil && delay >= 0 {
				match.RestartDelay = raw
				match.restartDelay = delay
			}
		} else if slices.Contains(strings.Fields(ev.Details), "restarted") {
			match.RestartDelay = ""
			match.restartDelay = 0
		}
		if mode := nemesisDetail(ev.Details, "corrupt_mode"); mode != "" {
			match.Corrupt = &yamlCorruptSpec{Mode: mode, Glob: nemesisDetail(ev.Details, "corrupt_glob")}
		} else {
			match.Corrupt = nil
		}
	}
	if ev.Action == "graceful_stop" {
		if raw := nemesisDetail(ev.Details, "restart_delay"); raw != "" {
			if delay, err := time.ParseDuration(raw); err == nil && delay >= 0 {
				match.RestartDelay = raw
				match.restartDelay = delay
			}
		} else if slices.Contains(strings.Fields(ev.Details), "restarted") {
			match.RestartDelay = ""
			match.restartDelay = 0
		}
		if raw := nemesisDetail(ev.Details, "grace_timeout"); raw != "" {
			if dur, err := time.ParseDuration(raw); err == nil && dur >= 0 {
				match.GraceTimeout = raw
				match.graceFor = dur
			}
		}
		if match.graceFor == 0 && strings.TrimSpace(match.GraceTimeout) == "" {
			match.GraceTimeout = "2s"
			match.graceFor = 2 * time.Second
		}
	}
	if ev.Action == "power_cut" {
		beforeErr, _, _ := strings.Cut(ev.Details, "error=")
		if scope := nemesisDetail(beforeErr, "scope"); scope != "" {
			match.Scope = scope
		} else if match.Scope == "" {
			match.Scope = "single"
		}
		if delay, err := time.ParseDuration(nemesisDetail(beforeErr, "restart_delay")); err == nil && delay >= 0 {
			match.restartDelay = delay
		}
		if raw := nemesisDetail(beforeErr, "torn_seed"); raw != "" {
			if n, err := strconv.ParseInt(raw, 10, 64); err == nil {
				match.tornSeed = n
				match.tornSeedSet = true
				match.TornWrites = true
				if rawSector := nemesisDetail(beforeErr, "sector_size"); rawSector != "" {
					if s, err := strconv.Atoi(rawSector); err == nil && validSectorSize(s) {
						match.SectorSize = s
					}
				}
			} else {
				match.TornWrites = false
				match.SectorSize = 0
				match.tornSeed = 0
				match.tornSeedSet = false
			}
		} else {
			match.TornWrites = false
			match.SectorSize = 0
			match.tornSeed = 0
			match.tornSeedSet = false
		}
	}
	if ev.Action == "pause_node" {
		if scope := nemesisDetail(ev.Details, "scope"); scope != "" {
			match.Scope = scope
		} else {
			match.Scope = "single"
		}
		if raw := nemesisDetail(ev.Details, "pause_duration"); raw != "" {
			if dur, err := time.ParseDuration(raw); err == nil && dur > 0 {
				match.PauseDuration = raw
				match.pauseFor = dur
			}
		}
		if match.pauseFor <= 0 {
			match.PauseDuration = "2s"
			match.pauseFor = 2 * time.Second
		}
	}
	if ev.Action == "disk_error" {
		if code := nemesisDetail(ev.Details, "disk_error_code"); code != "" {
			match.Error = code
		}
		if ops := nemesisDetail(ev.Details, "disk_error_ops"); ops != "" {
			match.Ops = strings.Split(ops, ",")
		}
		if raw := nemesisDetail(ev.Details, "disk_error_duration"); raw != "" {
			if dur, err := time.ParseDuration(raw); err == nil && dur > 0 {
				match.Duration = raw
				match.diskErrorFor = dur
			}
		}
		if strings.Contains(ev.Details, "disk_error_glob=") {
			match.Glob = nemesisDetail(ev.Details, "disk_error_glob")
		}
	}
	if ev.Action == "slow_disk" {
		if ops := nemesisDetail(ev.Details, "slow_disk_ops"); ops != "" {
			match.Ops = strings.Split(ops, ",")
		}
		if raw := nemesisDetail(ev.Details, "slow_disk_duration"); raw != "" {
			if dur, err := time.ParseDuration(raw); err == nil && dur > 0 {
				match.Duration = raw
				match.slowDiskFor = dur
			}
		}
		if strings.Contains(ev.Details, "slow_disk_glob=") {
			match.Glob = nemesisDetail(ev.Details, "slow_disk_glob")
		}
		if raw := nemesisDetail(ev.Details, "slow_disk_latency"); raw != "" {
			if lat, err := time.ParseDuration(raw); err == nil && lat > 0 {
				match.Latency = raw
				match.latency = lat
			}
		}
		if raw := nemesisDetail(ev.Details, "slow_disk_jitter"); raw != "" {
			if jit, err := time.ParseDuration(raw); err == nil && jit >= 0 {
				match.Jitter = raw
				match.jitter = jit
			}
		}
	}
	if ev.Action == "corrupt_read" {
		if strings.Contains(ev.Details, "corrupt_read_glob=") {
			match.Glob = nemesisDetail(ev.Details, "corrupt_read_glob")
		}
		if raw := nemesisDetail(ev.Details, "corrupt_read_bits"); raw != "" {
			if bits, err := strconv.Atoi(raw); err == nil && bits >= 1 && bits <= 64 {
				match.Bits = &bits
				match.corruptReadBits = bits
			}
		}
		if raw := nemesisDetail(ev.Details, "corrupt_read_probability"); raw != "" {
			if prob, err := strconv.ParseFloat(raw, 64); err == nil && prob > 0 && prob <= 1 {
				match.Probability = &prob
				match.corruptReadProb = prob
			}
		}
		if mode := nemesisDetail(ev.Details, "corrupt_read_mode"); mode != "" {
			match.Mode = mode
		}
		if raw := nemesisDetail(ev.Details, "corrupt_read_seed"); raw != "" {
			if seed, err := strconv.ParseInt(raw, 10, 64); err == nil {
				match.corruptReadSeed = seed
				match.corruptReadSeedSet = true
			}
		}
		if raw := nemesisDetail(ev.Details, "corrupt_read_duration"); raw != "" {
			if dur, err := time.ParseDuration(raw); err == nil && dur > 0 {
				match.Duration = raw
				match.corruptReadFor = dur
			}
		}
	}
	switch ev.Action {
	case "cut_link":
		if len(ev.Targets) >= 1 {
			match.From = ev.Targets[0]
		}
		if len(ev.Targets) >= 2 {
			match.To = ev.Targets[1]
		}
	default:
		if len(ev.Targets) == 1 {
			match.Target = ev.Targets[0]
		}
	}
	return match
}

// minorityFromDetails reads "minority=node_0,node_1" from a partition event.
func minorityFromDetails(details string) ([]int, bool) {
	return minorityFromDetailsFor(details, yamlTopology{})
}

func minorityFromDetailsFor(details string, topo yamlTopology) ([]int, bool) {
	for _, field := range strings.Fields(details) {
		rest, ok := strings.CutPrefix(field, "minority=")
		if !ok {
			continue
		}
		if rest == "" {
			return nil, true
		}
		var idx []int
		for _, name := range strings.Split(rest, ",") {
			var (
				n   int
				err error
			)
			if topo.isRoleBased() {
				n, err = topo.resolveNodeID(name)
			} else {
				n, err = parseNodeRef(name)
			}
			if err != nil {
				return nil, false
			}
			idx = append(idx, n)
		}
		return idx, true
	}
	return nil, false
}

func nemesisDetail(details, key string) string {
	for _, field := range strings.Fields(details) {
		if name, value, ok := strings.Cut(field, "="); ok && name == key {
			return value
		}
	}
	return ""
}

func (y *YAMLAdapter) fireNemesis(t *BaseTrial, rt *topologyRuntime, action yamlNemesisAction, rng *rand.Rand, origin time.Time) {
	when := time.Now()
	ev := NemesisEvent{
		Action:    action.Type,
		Mode:      action.Mode,
		Direction: action.Direction,
		Flow:      action.Flow,
		Details:   actionDetails(action, ""),
	}
	switch action.Type {
	case "heal_all":
		y.nemesisHealAll(rt)
	case "isolate_node":
		idx, err := y.nemesisTarget(t, action, len(rt.Nodes), rng)
		if err != nil {
			ev.Details = actionDetails(action, "error="+err.Error())
			break
		}
		ev.Targets = []string{rt.nodeID(idx)}
		ev.Details = actionDetails(action, y.isolateNode(rt, idx, action, rng))
	case "isolate_client":
		idx, err := y.nemesisTarget(t, action, len(rt.Nodes), rng)
		if err != nil {
			ev.Details = actionDetails(action, "error="+err.Error())
			break
		}
		ev.Targets = []string{rt.nodeID(idx)}
		ev.Details = actionDetails(action, y.isolateClient(rt, idx, action, rng))
	case "isolate_object_store":
		idx, err := y.nemesisTarget(t, action, len(rt.Nodes), rng)
		if err != nil {
			ev.Details = actionDetails(action, "error="+err.Error())
			break
		}
		ev.Targets = []string{rt.nodeID(idx)}
		ev.Details = actionDetails(action, y.isolateObjectStore(rt, idx, action, rng))
	case "partition_halves":
		targets, details := y.partitionHalves(rt, action, rng)
		ev.Targets = targets
		ev.Details = actionDetails(action, details)
	case "cut_link":
		targets, details := y.cutLink(t, rt, action, rng)
		ev.Targets = targets
		ev.Details = actionDetails(action, details)
	case "kill_node":
		idx, err := y.nemesisTarget(t, action, len(rt.Nodes), rng)
		if err != nil {
			ev.Details = actionDetails(action, "error="+err.Error())
			break
		}
		ev.Targets = []string{rt.nodeID(idx)}
		ev.Details = actionDetails(action, y.killNodeLater(t, rt, idx, action.restartDelay, action.Corrupt, rt.corruptAt()))
	case "graceful_stop":
		idx, err := y.nemesisTarget(t, action, len(rt.Nodes), rng)
		if err != nil {
			ev.Details = actionDetails(action, "error="+err.Error())
			break
		}
		ev.Targets = []string{rt.nodeID(idx)}
		grace := action.graceFor
		if grace <= 0 && strings.TrimSpace(action.GraceTimeout) == "" {
			grace = 2 * time.Second
		}
		ev.Details = actionDetails(action, y.gracefulStopLater(rt, idx, grace, action.restartDelay))
	case "power_cut":
		indices, err := y.powerCutTargetIndices(t, rt, action, rng)
		if err != nil {
			ev.Details = actionDetails(action, "error="+err.Error())
			break
		}
		ev.Targets = make([]string, len(indices))
		for i, idx := range indices {
			ev.Targets[i] = rt.nodeID(idx)
		}
		when = time.Now()
		ev.Details = actionDetails(action, y.powerCutNodesFor(t, rt, indices, action.restartDelay, cutOptions(t, rt, action)))
	case "pause_node":
		indices, err := y.pauseTargetIndices(t, rt, action, rng)
		if err != nil {
			ev.Details = actionDetails(action, "error="+err.Error())
			break
		}
		ev.Targets = make([]string, len(indices))
		for i, idx := range indices {
			ev.Targets[i] = rt.nodeID(idx)
		}
		ev.Details = actionDetails(action, y.pauseNodesFor(rt, indices, action.pauseFor))
	case "disk_error":
		idx, err := y.nemesisTarget(t, action, len(rt.Nodes), rng)
		if err != nil {
			ev.Details = actionDetails(action, "error="+err.Error())
			break
		}
		ev.Targets = []string{rt.nodeID(idx)}
		ev.Details = actionDetails(action, y.runDiskError(t, rt, idx, action, origin))
	case "slow_disk":
		idx, err := y.nemesisTarget(t, action, len(rt.Nodes), rng)
		if err != nil {
			ev.Details = actionDetails(action, "error="+err.Error())
			break
		}
		ev.Targets = []string{rt.nodeID(idx)}
		ev.Details = actionDetails(action, y.runSlowDisk(t, rt, idx, action, origin))
	case "corrupt_read":
		idx, err := y.nemesisTarget(t, action, len(rt.Nodes), rng)
		if err != nil {
			ev.Details = actionDetails(action, "error="+err.Error())
			break
		}
		ev.Targets = []string{rt.nodeID(idx)}
		ev.Details = actionDetails(action, y.runCorruptRead(t, rt, idx, action, origin))
	case "run_command":
		y.fireRunCommand(t, rt, action, rng, origin)
		return
	default:
		ev.Details = actionDetails(action, "error=unknown action")
	}
	if action.Type == "power_cut" || action.Type == "graceful_stop" {
		rt.recordNemesisAt(origin, when, ev)
	} else {
		rt.recordNemesis(origin, ev)
	}
}

func actionDetails(a yamlNemesisAction, extra string) string {
	var parts []string
	if a.Latency != "" {
		parts = append(parts, "latency="+a.Latency)
	}
	if a.Jitter != "" {
		parts = append(parts, "jitter="+a.Jitter)
	}
	if a.DropRate > 0 {
		parts = append(parts, fmt.Sprintf("drop_rate=%g", a.DropRate))
	}
	if a.Type == "power_cut" {
		scope := a.Scope
		if scope == "" {
			scope = "single"
		}
		parts = append(parts, "scope="+scope, "restart_delay="+a.restartDelay.String())
	}
	if a.Type == "kill_node" && a.RestartDelay != "" {
		parts = append(parts, "restart_delay="+a.RestartDelay)
	}
	if a.Type == "kill_node" && a.Corrupt != nil {
		parts = append(parts, "corrupt_mode="+a.Corrupt.Mode, "corrupt_glob="+a.Corrupt.Glob)
	}
	if a.Type == "graceful_stop" {
		if a.RestartDelay != "" {
			parts = append(parts, "restart_delay="+a.RestartDelay)
		}
		grace := a.GraceTimeout
		if grace == "" && a.graceFor > 0 {
			grace = a.graceFor.String()
		}
		if grace == "" {
			grace = "2s"
		}
		parts = append(parts, "grace_timeout="+grace)
	}
	if a.Type == "pause_node" {
		if a.Scope != "" && a.Scope != "single" {
			parts = append(parts, "scope="+a.Scope)
		}
		dur := a.PauseDuration
		if dur == "" && a.pauseFor > 0 {
			dur = a.pauseFor.String()
		}
		if dur != "" {
			parts = append(parts, "pause_duration="+dur)
		}
	}
	if a.Type == "disk_error" {
		ops := strings.Join(a.Ops, ",")
		if ops == "" {
			ops = "write,fsync"
		}
		dur := a.Duration
		if dur == "" && a.diskErrorFor > 0 {
			dur = a.diskErrorFor.String()
		}
		parts = append(parts,
			"disk_error_code="+a.Error,
			"disk_error_ops="+ops,
			"disk_error_duration="+dur,
			"disk_error_glob="+strings.TrimSpace(a.Glob),
		)
	}
	if a.Type == "slow_disk" {
		ops := strings.Join(a.Ops, ",")
		if ops == "" {
			ops = "write,fsync"
		}
		dur := a.Duration
		if dur == "" && a.slowDiskFor > 0 {
			dur = a.slowDiskFor.String()
		}
		lat := a.Latency
		if lat == "" && a.latency > 0 {
			lat = a.latency.String()
		}
		jit := a.Jitter
		if jit == "" {
			jit = a.jitter.String()
		}
		parts = append(parts,
			"slow_disk_ops="+ops,
			"slow_disk_duration="+dur,
			"slow_disk_glob="+strings.TrimSpace(a.Glob),
			"slow_disk_latency="+lat,
			"slow_disk_jitter="+jit,
		)
	}
	if a.Type == "corrupt_read" {
		dur := a.Duration
		if dur == "" && a.corruptReadFor > 0 {
			dur = a.corruptReadFor.String()
		}
		bits := a.corruptReadBits
		if bits == 0 {
			bits = 1
		}
		prob := a.corruptReadProb
		if prob == 0 {
			prob = 1
		}
		mode := strings.TrimSpace(a.Mode)
		if mode == "" {
			mode = "flip"
		}
		parts = append(parts,
			"corrupt_read_glob="+strings.TrimSpace(a.Glob),
			"corrupt_read_bits="+strconv.Itoa(bits),
			"corrupt_read_probability="+strconv.FormatFloat(prob, 'g', -1, 64),
			"corrupt_read_mode="+mode,
			"corrupt_read_duration="+dur,
		)
		if a.corruptReadSeedSet {
			parts = append(parts, "corrupt_read_seed="+strconv.FormatInt(a.corruptReadSeed, 10))
		}
	}
	if extra != "" {
		parts = append(parts, extra)
	}
	return strings.Join(parts, " ")
}

func nodeName(i int) string { return "node_" + strconv.Itoa(i) }

func (y *YAMLAdapter) nemesisTarget(t *BaseTrial, action yamlNemesisAction, n int, rng *rand.Rand) (int, error) {
	switch strings.TrimSpace(action.Target) {
	case "random":
		cluster := y.clusterIndicesFor(n)
		if len(cluster) == 0 {
			return -1, fmt.Errorf("no eligible cluster nodes")
		}
		return cluster[pickNodeIndex(rng, len(cluster))], nil
	case "leader":
		file := action.NodeFile
		if strings.TrimSpace(file) == "" {
			file = y.cfg.Nemesis.NodeFile
		}
		path := expandTemplates(file, y.vars(t, ""))
		return y.readTopologyNodeFile(path, n)
	default:
		if y.cfg.Topology.isRoleBased() {
			candidates, _, err := y.cfg.Topology.resolveTargetCandidates(action.Target)
			if err != nil {
				return -1, err
			}
			idx := candidates[0]
			if len(candidates) > 1 {
				idx = candidates[pickNodeIndex(rng, len(candidates))]
			}
			if idx < 0 || idx >= n {
				return -1, fmt.Errorf("node %d outside 0..%d", idx, n-1)
			}
			return idx, nil
		}
		idx, err := parseNodeRef(action.Target)
		if err != nil {
			return -1, err
		}
		if idx < 0 || idx >= n {
			return -1, fmt.Errorf("node %d outside 0..%d", idx, n-1)
		}
		return idx, nil
	}
}

func (y *YAMLAdapter) clusterIndicesFor(n int) []int {
	if y.cfg.Topology.isRoleBased() {
		var out []int
		for _, idx := range y.cfg.Topology.clusterIndices() {
			if idx >= 0 && idx < n {
				out = append(out, idx)
			}
		}
		return out
	}
	out := make([]int, n)
	for i := range n {
		out[i] = i
	}
	return out
}

func (y *YAMLAdapter) readTopologyNodeFile(path string, n int) (int, error) {
	if !y.cfg.Topology.isRoleBased() {
		return readNodeFile(path, n)
	}
	b, err := os.ReadFile(path)
	if err != nil {
		return -1, fmt.Errorf("node file: %w", err)
	}
	line := strings.TrimSpace(string(b))
	if i := strings.IndexAny(line, "\r\n"); i >= 0 {
		line = strings.TrimSpace(line[:i])
	}
	if line == "" {
		return -1, fmt.Errorf("node file %s is empty", path)
	}
	idx, err := y.cfg.Topology.resolveNodeID(line)
	if err != nil {
		return -1, err
	}
	if idx < 0 || idx >= n {
		return -1, fmt.Errorf("node %d outside 0..%d", idx, n-1)
	}
	if y.cfg.Topology.isSidecar(idx) {
		return -1, fmt.Errorf("node file %s points to sidecar %q", path, y.cfg.Topology.nodeID(idx))
	}
	return idx, nil
}

func parseNodeRef(s string) (int, error) {
	s = strings.TrimSpace(s)
	if strings.HasPrefix(s, "node_") {
		s = strings.TrimPrefix(s, "node_")
	}
	if s == "" {
		return -1, fmt.Errorf("empty node")
	}
	return strconv.Atoi(s)
}

func readNodeFile(path string, n int) (int, error) {
	b, err := os.ReadFile(path)
	if err != nil {
		return -1, fmt.Errorf("node file: %w", err)
	}
	line := strings.TrimSpace(string(b))
	if i := strings.IndexAny(line, "\r\n"); i >= 0 {
		line = strings.TrimSpace(line[:i])
	}
	if line == "" {
		return -1, fmt.Errorf("node file %s is empty", path)
	}
	idx, err := parseNodeRef(line)
	if err != nil {
		return -1, err
	}
	if idx < 0 || idx >= n {
		return -1, fmt.Errorf("node %d outside 0..%d", idx, n-1)
	}
	return idx, nil
}

func faultProfile(a yamlNemesisAction) proxy.FaultProfile {
	flow := a.Flow
	if flow == "" {
		flow = proxy.DirBoth
	}
	return proxy.FaultProfile{
		Mode:      proxy.LinkMode(a.Mode),
		Latency:   a.latency,
		Jitter:    a.jitter,
		DropRate:  a.DropRate,
		Direction: flow,
	}
}

func applyLink(l *proxy.Link, p proxy.FaultProfile, rng *rand.Rand) error {
	if l == nil {
		return nil
	}
	return l.Apply(p, deriveRand(rng))
}

func (y *YAMLAdapter) isolateNode(rt *topologyRuntime, idx int, action yamlNemesisAction, rng *rand.Rand) string {
	links := rt.peerLinkSnap()
	apply, sourceCut := classifyLinks(links, idx, action.Direction)
	var notes []string
	profile := faultProfile(action)
	for _, l := range apply {
		if err := applyLink(l.Link, profile, rng); err != nil {
			notes = append(notes, err.Error())
		}
	}
	if action.Mode == "reset" {
		for _, l := range sourceCut {
			l.Link.CutWhere(func(tag int, known bool) bool {
				return known && tag == idx
			})
		}
	} else if len(sourceCut) > 0 {
		for _, l := range sourceCut {
			if err := l.Link.ApplyWhere(func(tag int, known bool) bool {
				return known && tag == idx
			}, profile); err != nil {
				notes = append(notes, err.Error())
			}
		}
	}
	if len(apply) == 0 && len(sourceCut) == 0 {
		notes = append(notes, "no peer links")
	}
	return strings.Join(notes, " ")
}

func (y *YAMLAdapter) isolateClient(rt *topologyRuntime, idx int, action yamlNemesisAction, rng *rand.Rand) string {
	links := rt.clientLinkSnap()
	n := 0
	var notes []string
	profile := faultProfile(action)
	for _, l := range links {
		if l.To != idx {
			continue
		}
		n++
		if err := applyLink(l.Link, profile, rng); err != nil {
			notes = append(notes, err.Error())
		}
	}
	if n == 0 {
		notes = append(notes, "no client link")
	}
	return strings.Join(notes, " ")
}

func (y *YAMLAdapter) isolateObjectStore(rt *topologyRuntime, idx int, action yamlNemesisAction, rng *rand.Rand) string {
	links := rt.objectLinkSnap()
	n := 0
	var notes []string
	profile := faultProfile(action)
	for _, l := range links {
		if l.To != idx {
			continue
		}
		n++
		if err := applyLink(l.Link, profile, rng); err != nil {
			notes = append(notes, err.Error())
		}
	}
	if n == 0 {
		notes = append(notes, "no object store link")
	}
	return strings.Join(notes, " ")
}

func (y *YAMLAdapter) partitionHalves(rt *topologyRuntime, action yamlNemesisAction, rng *rand.Rand) ([]string, string) {
	cluster := y.clusterIndicesFor(len(rt.Nodes))
	if len(cluster) < 2 {
		return y.partitionMinority(rt, action, rng, nil)
	}
	pos := pickMinority(rng, len(cluster))
	minor := make([]int, len(pos))
	for i, p := range pos {
		minor[i] = cluster[p]
	}
	return y.partitionMinority(rt, action, rng, minor)
}

func (y *YAMLAdapter) partitionMinority(rt *topologyRuntime, action yamlNemesisAction, rng *rand.Rand, minor []int) ([]string, string) {
	cluster := y.clusterIndicesFor(len(rt.Nodes))
	if len(minor) == 0 || len(cluster) < 2 {
		return nil, "skipped single node"
	}
	minorSet := map[int]struct{}{}
	for _, i := range minor {
		minorSet[i] = struct{}{}
	}
	var majority []int
	for _, i := range cluster {
		if _, ok := minorSet[i]; !ok {
			majority = append(majority, i)
		}
	}
	slices.Sort(minor)
	links := rt.peerLinkSnap()
	profile := faultProfile(action)
	var notes []string
	applied := 0
	for _, l := range links {
		if !partitionLink(l, minorSet, action.Direction) {
			continue
		}
		if l.From < 0 && !setHas(minorSet, l.To) {
			match := func(tag int, known bool) bool {
				if !known {
					return false
				}
				_, ok := minorSet[tag]
				return ok
			}
			if action.Mode == "reset" {
				l.Link.CutWhere(match)
			} else if err := l.Link.ApplyWhere(match, profile); err != nil {
				notes = append(notes, err.Error())
				continue
			}
			applied++
			continue
		}
		if err := applyLink(l.Link, profile, rng); err != nil {
			notes = append(notes, err.Error())
			continue
		}
		applied++
	}
	detail := fmt.Sprintf("minority=%s majority=%s links=%d", rt.nodeList(minor), rt.nodeList(majority), applied)
	if len(notes) > 0 {
		detail += " " + strings.Join(notes, " ")
	}
	names := make([]string, 0, len(cluster))
	for _, i := range cluster {
		names = append(names, rt.nodeID(i))
	}
	return names, detail
}

// cutLink faults only the peer proxy path between from and to.
// direction both cuts from->to and to->from. outbound cuts from->to.
// inbound cuts to->from. Every other peer link and every client link stays up,
// so with three nodes the third node is still a bridge.
// Fewer than two nodes records "skipped single node". No selectable peer
// proxy records "no peer links". Both are non-firing for nemesisActionFired.
func (y *YAMLAdapter) cutLink(t *BaseTrial, rt *topologyRuntime, action yamlNemesisAction, rng *rand.Rand) ([]string, string) {
	n := len(rt.Nodes)
	cluster := y.clusterIndicesFor(n)
	if len(cluster) < 2 {
		return nil, "skipped single node"
	}
	from, to, err := y.cutEndpoints(t, action, n, rng)
	if err != nil {
		return nil, "error=" + err.Error()
	}
	fromID := rt.nodeID(from)
	toID := rt.nodeID(to)
	targets := []string{fromID, toID}
	pair := fromID + "->" + toID
	links := rt.peerLinkSnap()
	if len(links) == 0 {
		return targets, pair + " no peer links"
	}
	dir := action.Direction
	if dir == "" {
		dir = "both"
	}
	var want [][2]int
	switch dir {
	case "outbound":
		want = [][2]int{{from, to}}
	case "inbound":
		want = [][2]int{{to, from}}
	default:
		want = [][2]int{{from, to}, {to, from}}
	}
	profile := faultProfile(action)
	var notes []string
	applied := 0
	for _, w := range want {
		if y.applyCutPair(rt, links, w[0], w[1], action, profile, rng, &notes) {
			applied++
		}
	}
	if applied == 0 && len(notes) == 0 {
		notes = append(notes, "no peer links")
	}
	if len(notes) == 0 {
		return targets, pair
	}
	return targets, pair + " " + strings.Join(notes, " ")
}

// cutEndpoints resolves from, then to, and keeps them different.
// A random endpoint draws on rng and skips the other end once that end is known.
func (y *YAMLAdapter) cutEndpoints(t *BaseTrial, action yamlNemesisAction, n int, rng *rand.Rand) (from, to int, err error) {
	fromSpec := strings.TrimSpace(action.From)
	toSpec := strings.TrimSpace(action.To)
	if fromSpec == "" {
		fromSpec = "random"
	}
	if toSpec == "" {
		toSpec = "random"
	}
	cluster := y.clusterIndicesFor(n)
	toResolved := false
	if toSpec != "random" {
		cands, err := y.resolveCutCandidates(t, action, toSpec, n)
		if err != nil {
			return -1, -1, err
		}
		if len(cands) == 1 {
			to = cands[0]
			toResolved = true
		}
	}
	if fromSpec == "random" {
		avoid := -1
		if toResolved {
			avoid = to
		}
		from = pickFromPoolAvoiding(rng, cluster, avoid)
	} else {
		cands, err := y.resolveCutCandidates(t, action, fromSpec, n)
		if err != nil {
			return -1, -1, err
		}
		avoid := -1
		if toResolved {
			avoid = to
		}
		from = pickFromPoolAvoiding(rng, cands, avoid)
	}
	if !toResolved {
		if toSpec == "random" {
			to = pickFromPoolAvoiding(rng, cluster, from)
		} else {
			cands, err := y.resolveCutCandidates(t, action, toSpec, n)
			if err != nil {
				return -1, -1, err
			}
			to = pickFromPoolAvoiding(rng, cands, from)
		}
	}
	if from == to {
		return from, to, fmt.Errorf("from equals to")
	}
	return from, to, nil
}

func (y *YAMLAdapter) resolveCutCandidates(t *BaseTrial, action yamlNemesisAction, spec string, n int) ([]int, error) {
	if spec == "leader" {
		file := action.NodeFile
		if strings.TrimSpace(file) == "" {
			file = y.cfg.Nemesis.NodeFile
		}
		idx, err := y.readTopologyNodeFile(expandTemplates(file, y.vars(t, "")), n)
		if err != nil {
			return nil, err
		}
		return []int{idx}, nil
	}
	if y.cfg.Topology.isRoleBased() {
		cands, _, err := y.cfg.Topology.resolveTargetCandidates(spec)
		if err != nil {
			return nil, err
		}
		if y.cfg.Topology.allSidecar(cands) {
			return nil, fmt.Errorf("sidecar %q has no peer links", spec)
		}
		for _, idx := range cands {
			if idx < 0 || idx >= n {
				return nil, fmt.Errorf("node %d outside 0..%d", idx, n-1)
			}
		}
		return cands, nil
	}
	idx, err := parseNodeRef(spec)
	if err != nil {
		return nil, err
	}
	if idx < 0 || idx >= n {
		return nil, fmt.Errorf("node %d outside 0..%d", idx, n-1)
	}
	return []int{idx}, nil
}

// pickFromPoolAvoiding picks one index from pool, avoiding avoid when possible.
// For pool == [0..n-1] it draws the exact same rng sequence as pickOtherNode.
func pickFromPoolAvoiding(rng *rand.Rand, pool []int, avoid int) int {
	if len(pool) == 0 {
		return -1
	}
	if len(pool) == 1 {
		return pool[0]
	}
	avoidPos := -1
	for i, v := range pool {
		if v == avoid {
			avoidPos = i
			break
		}
	}
	return pool[pickOtherNode(rng, len(pool), avoidPos)]
}

// pickOtherNode draws an index in [0, n). avoid < 0 draws any index.
// Otherwise the draw is uniform over the other n-1 indexes.
func pickOtherNode(rng *rand.Rand, n, avoid int) int {
	if n <= 1 || rng == nil {
		if avoid == 0 && n > 1 {
			return 1
		}
		return 0
	}
	if avoid < 0 || avoid >= n {
		return rng.Intn(n)
	}
	idx := rng.Intn(n - 1)
	if idx >= avoid {
		idx++
	}
	return idx
}

// applyCutPair faults the directed peer path src->dst.
// per_pair has its own proxy.Link. per_node_owned tags sockets on the shared
// inbound proxy and faults only src. A shared proxy without tags cannot name
// one pair, so it is left untouched.
func (y *YAMLAdapter) applyCutPair(rt *topologyRuntime, links []*topologyLink, src, dst int, action yamlNemesisAction, profile proxy.FaultProfile, rng *rand.Rand, notes *[]string) bool {
	for _, l := range links {
		if l.From == src && l.To == dst {
			if err := applyLink(l.Link, profile, rng); err != nil {
				*notes = append(*notes, "error="+err.Error())
				return false
			}
			return true
		}
	}
	if rt.ProxyMode != "per_node_owned" {
		return false
	}
	for _, l := range links {
		if l.From >= 0 || l.To != dst {
			continue
		}
		l.Link.SetRand(deriveRand(rng))
		match := func(tag int, known bool) bool { return known && tag == src }
		// ModeReset on the shared proxy has to refuse one source. ApplyWhere
		// only overlays a profile and does not refuse new dials, so reset uses
		// CutWhere. blackhole and degraded stay on the overlay so other sources
		// keep the healthy link profile. Heal (Apply healthy, both directions)
		// clears the refuse set, the overlay, and dirty blackhole sockets.
		if action.Mode == "reset" {
			l.Link.CutWhere(match)
			return true
		}
		if err := l.Link.ApplyWhere(match, profile); err != nil {
			*notes = append(*notes, "error="+err.Error())
			return false
		}
		return true
	}
	return false
}

func partitionLink(l *topologyLink, minority map[int]struct{}, direction string) bool {
	if l == nil || l.Link == nil || l.Kind == "client" {
		return false
	}
	if direction == "" {
		direction = "both"
	}
	fromMin := setHas(minority, l.From)
	toMin := setHas(minority, l.To)
	if l.From < 0 {
		switch direction {
		case "outbound":
			return !toMin
		case "inbound":
			return toMin
		default:
			return true
		}
	}
	cross := fromMin != toMin
	if !cross {
		return false
	}
	switch direction {
	case "inbound":
		return toMin
	case "outbound":
		return fromMin
	default:
		return true
	}
}

func setHas(m map[int]struct{}, i int) bool {
	_, ok := m[i]
	return ok
}

func nodeList(idx []int) string {
	if len(idx) == 0 {
		return "-"
	}
	names := make([]string, len(idx))
	for i, n := range idx {
		names[i] = nodeName(n)
	}
	return strings.Join(names, ",")
}

func classifyLinks(links []*topologyLink, idx int, direction string) (apply, sourceCut []*topologyLink) {
	if direction == "" {
		direction = "both"
	}
	for _, l := range links {
		if l == nil || l.Link == nil || l.Kind == "client" {
			continue
		}
		switch direction {
		case "inbound":
			if l.To == idx {
				apply = append(apply, l)
			}
		case "outbound":
			if l.From == idx {
				apply = append(apply, l)
			} else if l.From < 0 && l.To != idx {
				sourceCut = append(sourceCut, l)
			}
		default:
			if l.From == idx || l.To == idx {
				apply = append(apply, l)
			} else if l.From < 0 && l.To != idx {
				sourceCut = append(sourceCut, l)
			}
		}
	}
	return apply, sourceCut
}

func (rt *topologyRuntime) peerLinkSnap() []*topologyLink {
	rt.mu.Lock()
	defer rt.mu.Unlock()
	out := make([]*topologyLink, 0, len(rt.Links))
	for _, l := range rt.Links {
		if l != nil && l.Link != nil && l.Kind != "client" {
			out = append(out, l)
		}
	}
	return out
}

func (rt *topologyRuntime) clientLinkSnap() []*topologyLink {
	rt.mu.Lock()
	defer rt.mu.Unlock()
	out := make([]*topologyLink, 0, len(rt.ClientLinks))
	for _, l := range rt.ClientLinks {
		if l != nil && l.Link != nil {
			out = append(out, l)
		}
	}
	return out
}

func (rt *topologyRuntime) objectLinkSnap() []*topologyLink {
	rt.mu.Lock()
	defer rt.mu.Unlock()
	out := make([]*topologyLink, 0, len(rt.ObjectLinks))
	for _, l := range rt.ObjectLinks {
		if l != nil && l.Link != nil {
			out = append(out, l)
		}
	}
	return out
}

func (y *YAMLAdapter) nemesisHealAll(rt *topologyRuntime) {
	links := append(rt.peerLinkSnap(), rt.clientLinkSnap()...)
	links = append(links, rt.objectLinkSnap()...)
	healthy := proxy.FaultProfile{Mode: proxy.ModeHealthy, Direction: proxy.DirBoth}
	for _, l := range links {
		_ = l.Link.Apply(healthy, nil)
		rt.mu.Lock()
		l.cut = false
		l.cutFrom = nil
		rt.mu.Unlock()
	}
	y.nemesisUnpauseAll(rt)
	y.clearDiskErrors(rt)
	y.clearSlowDisks(rt)
	y.clearCorruptReads(rt)
}

func (y *YAMLAdapter) nemesisRecover(t *BaseTrial, rt *topologyRuntime, origin time.Time) {
	y.nemesisHealAll(rt)
	y.nemesisUnpauseAll(rt)
	notes := y.nemesisRestartDead(t, rt)
	rt.mu.Lock()
	var pending []<-chan struct{}
	for _, node := range rt.Nodes {
		if node != nil && node.powerCutDone != nil {
			pending = append(pending, node.powerCutDone)
		}
	}
	rt.mu.Unlock()
	var ctxDone <-chan struct{}
	if t != nil && t.Context() != nil {
		ctxDone = t.Context().Done()
	}
	for _, done := range pending {
		select {
		case <-ctxDone:
			return
		case <-done:
		}
	}
	y.healPendingRunCommands(t, rt, origin)
	detail := "recovery"
	if notes != "" {
		detail += " " + notes
	}
	rt.recordNemesis(origin, NemesisEvent{Action: "heal_all", Details: detail})
}

func (y *YAMLAdapter) nemesisUnpauseAll(rt *topologyRuntime) {
	rt.mu.Lock()
	defer rt.mu.Unlock()
	for _, n := range rt.Nodes {
		if n == nil {
			continue
		}
		if n.pauseTimer != nil {
			n.pauseTimer.Stop()
			n.pauseTimer = nil
		}
		if !n.paused {
			continue
		}
		n.pauseGen++
		n.paused = false
		if !n.dead && n.cmd != nil && n.cmd.Process != nil {
			_ = signalTopologyCmd(n.cmd, syscall.SIGCONT)
		}
	}
}

func (y *YAMLAdapter) nemesisRestartDead(t *BaseTrial, rt *topologyRuntime) string {
	var notes []string
	for i := range rt.Nodes {
		if !y.nodeNeedsRestart(rt, i) {
			continue
		}
		if err := y.restartNode(rt, i, 0, true); err != nil {
			notes = append(notes, fmt.Sprintf("%s: %s", rt.nodeID(i), err.Error()))
		}
	}
	return strings.Join(notes, " ")
}
func (y *YAMLAdapter) killNodeLater(t *BaseTrial, rt *topologyRuntime, idx int, delay time.Duration, corrupt *yamlCorruptSpec, atNS int64) string {
	gen, err := y.killNode(rt, idx, false)
	if err != nil {
		return "error=" + err.Error()
	}
	var extra []string
	if corrupt != nil {
		details, cerr := y.corruptKilledNode(t, rt, idx, corrupt, atNS)
		if cerr != nil {
			extra = append(extra, "error="+cerr.Error())
			if atNS != 0 || corrupt.Mode != "" {
				extra = append(extra, formatCorruptDetails(atNS, corrupt, corruptResult{}))
			}
		} else if details != "" {
			extra = append(extra, details)
		}
	}
	extra = append(extra, y.scheduleNodeRestart(rt, idx, gen, delay))
	return strings.Join(extra, " ")
}

func (y *YAMLAdapter) gracefulStopLater(rt *topologyRuntime, idx int, grace, delay time.Duration) string {
	gen, detail, err := y.gracefulStopNode(rt, idx, grace)
	if err != nil {
		if detail != "" {
			return detail + " error=" + err.Error()
		}
		return "error=" + err.Error()
	}
	restart := y.scheduleNodeRestart(rt, idx, gen, delay)
	if detail == "" {
		return restart
	}
	return detail + " " + restart
}

func (y *YAMLAdapter) powerCutTargetIndices(t *BaseTrial, rt *topologyRuntime, action yamlNemesisAction, rng *rand.Rand) ([]int, error) {
	scope := action.Scope
	if scope == "" {
		scope = "single"
	}
	switch scope {
	case "single":
		idx, err := y.nemesisTarget(t, action, len(rt.Nodes), rng)
		if err != nil {
			return nil, err
		}
		if y.cfg.Topology.isSidecar(idx) {
			return nil, fmt.Errorf("power_cut cannot target sidecar %q", rt.nodeID(idx))
		}
		return []int{idx}, nil
	case "majority", "all":
		rt.mu.Lock()
		var running []int
		totalNodes := 0
		if !rt.Stopped {
			for i, n := range rt.Nodes {
				if y.cfg.Topology.isSidecar(i) {
					continue
				}
				totalNodes++
				if n != nil && !n.dead && !n.restarting && n.powerCutDone == nil && n.cmd != nil && n.cmd.Process != nil && n.waitDone != nil {
					running = append(running, i)
				}
			}
		}
		rt.mu.Unlock()
		if len(running) == 0 {
			return nil, fmt.Errorf("no running topology nodes")
		}
		if scope == "all" {
			return running, nil
		}
		want := totalNodes/2 + 1
		if want > len(running) {
			want = len(running)
		}
		perm := rng.Perm(len(running))
		picked := make([]int, want)
		for i := 0; i < want; i++ {
			picked[i] = running[perm[i]]
		}
		slices.Sort(picked)
		return picked, nil
	default:
		return nil, fmt.Errorf("unknown power_cut scope %q", scope)
	}
}

func (y *YAMLAdapter) powerCutNode(rt *topologyRuntime, idx int, delay time.Duration) string {
	return y.powerCutNodes(rt, []int{idx}, delay, crashfs.CutOptions{})
}

// tornWriteSeed is an independent generator seed for one power_cut.
// It does not draw from the schedule RNG, so live, replay, and shrink keep
// the same workload draws. Replay and shrink reuse the recorded torn_seed.
func tornWriteSeed(trialSeed int64, eventIndex int) int64 {
	x := uint64(trialSeed) ^ (uint64(eventIndex+1) * 0x9E3779B97F4A7C15)
	x ^= x >> 30
	x *= 0xBF58476D1CE4E5B9
	x ^= x >> 27
	x *= 0x94D049BB133111EB
	x ^= x >> 31
	if x == 0 {
		x = 1
	}
	return int64(x)
}

func cutOptions(t *BaseTrial, rt *topologyRuntime, action yamlNemesisAction) crashfs.CutOptions {
	if !action.TornWrites {
		return crashfs.CutOptions{}
	}
	seed := action.tornSeed
	if !action.tornSeedSet {
		idx := 0
		if rt != nil {
			rt.mu.Lock()
			if rt.Nemesis != nil {
				idx = len(rt.Nemesis.Events)
			}
			rt.mu.Unlock()
		}
		trial := int64(0)
		if t != nil {
			trial = t.Seed()
		}
		seed = tornWriteSeed(trial, idx)
	}
	sector := action.SectorSize
	if sector == 0 {
		sector = 4096
	}
	return crashfs.CutOptions{TornWrites: true, SectorSize: sector, Seed: seed}
}

func formatPowerCutDetail(total crashfs.DropStats, restartStatus string, opts crashfs.CutOptions, firstErr error, nodesCut int) string {
	detail := fmt.Sprintf("dropped_files=%d dropped_bytes=%d dropped_dir_ops=%d removed_inodes=%d", total.Files, total.Bytes, total.DirOps, total.RemovedInodes)
	if total.FencedOps > 0 {
		detail += fmt.Sprintf(" fenced_ops_dropped=%d", total.FencedOps)
	}
	if opts.TornWrites {
		if total.TornFiles > 0 || total.TornBytes > 0 {
			detail += fmt.Sprintf(" torn_files=%d torn_bytes=%d", total.TornFiles, total.TornBytes)
		}
		sector := opts.SectorSize
		if sector <= 0 {
			sector = 4096
		}
		detail += fmt.Sprintf(" torn_seed=%d sector_size=%d", opts.Seed, sector)
	}
	if nodesCut > 0 {
		detail += fmt.Sprintf(" nodes_cut=%d", nodesCut)
	}
	detail += " " + restartStatus
	if firstErr != nil {
		detail += " error=" + firstErr.Error()
	}
	return detail
}

func (y *YAMLAdapter) powerCutNodes(rt *topologyRuntime, indices []int, delay time.Duration, opts crashfs.CutOptions) string {
	return y.powerCutNodesFor(nil, rt, indices, delay, opts)
}

func (y *YAMLAdapter) powerCutNodesFor(t *BaseTrial, rt *topologyRuntime, indices []int, delay time.Duration, opts crashfs.CutOptions) string {
	rt.cutMu.Lock()
	defer rt.cutMu.Unlock()
	rt.mu.Lock()
	stopped := rt.Stopped
	rt.mu.Unlock()
	if stopped {
		return "error=topology stopped"
	}
	indices = slices.Clone(indices)
	slices.Sort(indices)
	indices = slices.Compact(indices)
	if len(indices) == 0 {
		return "error=no running topology nodes"
	}
	mounts := make([]nodeCrashFS, len(indices))
	for i, idx := range indices {
		if idx < 0 || idx >= len(rt.crashMounts) || rt.crashMounts[idx] == nil {
			return "error=no crashfs mount"
		}
		mounts[i] = rt.crashMounts[idx]
	}
	for _, m := range mounts {
		m.Freeze()
	}
	gens := make([]int, len(indices))
	errs := make([]error, len(indices))
	if len(indices) == 1 {
		gens[0], errs[0] = y.killNode(rt, indices[0], true)
	} else {
		var wg sync.WaitGroup
		for i, idx := range indices {
			wg.Add(1)
			go func(i, idx int) {
				defer wg.Done()
				gens[i], errs[i] = y.killNode(rt, idx, true)
			}(i, idx)
		}
		wg.Wait()
	}

	// End every old session before changing any backing directory.
	for i, m := range mounts {
		if errs[i] == nil {
			if err := m.Unmount(); err != nil {
				errs[i] = fmt.Errorf("node %d unmount: %w", indices[i], err)
			}
		}
	}
	var total crashfs.DropStats
	for i, m := range mounts {
		if errs[i] != nil {
			continue
		}
		nodeOpts := opts
		if opts.TornWrites {
			nodeOpts.Seed = tornWriteSeed(opts.Seed, indices[i])
		}
		st := m.Rollback(nodeOpts)
		total.Files += st.Files
		total.Bytes += st.Bytes
		total.DirOps += st.DirOps
		total.TornFiles += st.TornFiles
		total.TornBytes += st.TornBytes
		total.RemovedInodes += st.RemovedInodes
		total.FencedOps += st.FencedOps
		if st.Err != nil {
			errs[i] = fmt.Errorf("node %d rollback: %w", indices[i], st.Err)
		}
	}
	for i, m := range mounts {
		if errs[i] == nil {
			if err := m.Remount(); err != nil {
				errs[i] = fmt.Errorf("node %d remount: %w", indices[i], err)
			}
		}
	}
	var firstErr error
	for i, m := range mounts {
		idx := indices[i]
		rt.mu.Lock()
		cutFailed := idx >= 0 && idx < len(rt.Nodes) && rt.Nodes[idx] != nil && rt.Nodes[idx].cutFailed
		rt.mu.Unlock()
		if !cutFailed && (errs[i] == nil || gens[i] == 0) {
			m.Unfreeze()
		}
		if errs[i] != nil {
			if firstErr == nil {
				firstErr = errs[i]
			}
			if gens[i] > 0 {
				rt.mu.Lock()
				n := rt.Nodes[idx]
				n.cutFailed = true
				n.finishPowerCut()
				rt.mu.Unlock()
			}
		}
	}
	restartStatus := "restarted"
	if delay > 0 {
		restartStatus = "restart_in=" + delay.String()
	}
	nodesCut := 0
	for i, idx := range indices {
		if gens[i] <= 0 || errs[i] != nil {
			continue
		}
		res := y.scheduleNodeRestart(rt, idx, gens[i], delay)
		if strings.HasPrefix(res, "error=") {
			if len(indices) == 1 {
				restartStatus = res
			} else if !strings.HasPrefix(restartStatus, "error=") {
				restartStatus = res
			}
			continue
		}
		nodesCut++
		if len(indices) == 1 {
			restartStatus = res
		}
	}

	if firstErr != nil {
		rt.mu.Lock()
		if rt.Nemesis == nil {
			rt.Nemesis = &nemesisRun{}
		}
		if rt.Nemesis.AbortReason == "" {
			rt.Nemesis.AbortReason = "incomplete power cut: " + firstErr.Error()
		}
		rt.mu.Unlock()
		if t != nil {
			if cancel, ok := t.Data()["nemesis_cancel"].(context.CancelFunc); ok {
				cancel()
			}
		}
		restartStatus = "cut_incomplete=true"
	}
	return formatPowerCutDetail(total, restartStatus, opts, firstErr, nodesCut)
}

func (y *YAMLAdapter) scheduleNodeRestart(rt *topologyRuntime, idx, gen int, delay time.Duration) string {
	if delay <= 0 {
		if err := y.restartNode(rt, idx, gen, false); err != nil {
			return "error=" + err.Error()
		}
		return "restarted"
	}
	rt.mu.Lock()
	defer rt.mu.Unlock()
	if rt.Stopped {
		return "error=topology stopped"
	}
	timer := time.AfterFunc(delay, func() {
		_ = y.restartNode(rt, idx, gen, false)
	})
	rt.restarts = append(rt.restarts, timer)
	return "restart_in=" + delay.String()
}

func (y *YAMLAdapter) pauseTargetIndices(t *BaseTrial, rt *topologyRuntime, action yamlNemesisAction, rng *rand.Rand) ([]int, error) {
	scope := action.Scope
	if scope == "" {
		scope = "single"
	}
	switch scope {
	case "single":
		idx, err := y.nemesisTarget(t, action, len(rt.Nodes), rng)
		if err != nil {
			return nil, err
		}
		return []int{idx}, nil
	case "majority", "all":
		rt.mu.Lock()
		var running []int
		totalNodes := 0
		if !rt.Stopped {
			for i, n := range rt.Nodes {
				if y.cfg.Topology.isSidecar(i) {
					continue
				}
				totalNodes++
				if n != nil && !n.dead && !n.paused && !n.restarting && n.powerCutDone == nil && n.cmd != nil && n.cmd.Process != nil {
					running = append(running, i)
				}
			}
		}
		rt.mu.Unlock()
		if len(running) == 0 {
			return nil, fmt.Errorf("no running topology nodes")
		}
		if scope == "all" {
			return running, nil
		}
		want := totalNodes/2 + 1
		if want > len(running) {
			want = len(running)
		}
		perm := rng.Perm(len(running))
		picked := make([]int, want)
		for i := 0; i < want; i++ {
			picked[i] = running[perm[i]]
		}
		slices.Sort(picked)
		return picked, nil
	default:
		return nil, fmt.Errorf("unknown pause_node scope %q", scope)
	}
}

func (y *YAMLAdapter) pauseNodesFor(rt *topologyRuntime, indices []int, d time.Duration) string {
	if len(indices) == 0 {
		return "error=no running topology nodes"
	}
	if len(indices) == 1 {
		return y.pauseNodeFor(rt, indices[0], d)
	}
	pausedCount := 0
	var firstErr string
	for _, idx := range indices {
		res := y.pauseNodeFor(rt, idx, d)
		if strings.HasPrefix(res, "error=") {
			if firstErr == "" {
				firstErr = strings.TrimPrefix(res, "error=")
			}
			continue
		}
		pausedCount++
	}
	if pausedCount == 0 {
		return "error=" + firstErr
	}
	if firstErr != "" {
		return fmt.Sprintf("paused=%d error=%s", pausedCount, firstErr)
	}
	return ""
}

func (y *YAMLAdapter) pauseNodeFor(rt *topologyRuntime, idx int, d time.Duration) string {
	rt.mu.Lock()
	defer rt.mu.Unlock()
	if rt.Stopped || idx < 0 || idx >= len(rt.Nodes) || rt.Nodes[idx] == nil {
		return "error=no node"
	}
	n := rt.Nodes[idx]
	if n.dead || n.restarting || n.powerCutDone != nil {
		return "error=node not running"
	}
	if n.paused {
		return "error=node already paused"
	}
	cmd := n.cmd
	if cmd == nil || cmd.Process == nil {
		return "error=no process"
	}
	if err := signalTopologyCmd(cmd, syscall.SIGSTOP); err != nil {
		return "error=" + err.Error()
	}
	n.pauseGen++
	gen := n.pauseGen
	n.paused = true
	n.pauseTimer = time.AfterFunc(d, func() {
		y.contNode(rt, idx, gen)
	})
	return ""
}
func (y *YAMLAdapter) nemesisReady(t *BaseTrial, rt *topologyRuntime) {
	timeout := y.cfg.Topology.maxReadyTimeout()
	if y.allNodesReadyEnabled() {
		failures := y.waitAllNodesReady(t, rt, timeout)
		ok := len(failures) == 0
		var failed []string
		for _, f := range failures {
			failed = append(failed, f.NodeID)
		}
		rt.mu.Lock()
		if rt.Nemesis == nil {
			rt.Nemesis = &nemesisRun{}
		}
		rt.Nemesis.ReadyChecked = true
		rt.Nemesis.ReadyOK = ok
		rt.Nemesis.ReadyFailures = append([]nodeReadyFailure(nil), failures...)
		if !ok {
			rt.Nemesis.Err = "nodes not ready after quiet_period: " + strings.Join(failed, ",")
		}
		rt.mu.Unlock()
		return
	}
	deadline := time.Now().Add(timeout)
	ok := true
	var failed []string
	for i := range rt.Nodes {
		if y.waitNodeReadyAlive(t, rt, i, deadline) {
			continue
		}
		ok = false
		failed = append(failed, rt.nodeID(i))
	}
	rt.mu.Lock()
	if rt.Nemesis == nil {
		rt.Nemesis = &nemesisRun{}
	}
	rt.Nemesis.ReadyOK = ok
	if !ok {
		rt.Nemesis.Err = "nodes not ready after quiet_period: " + strings.Join(failed, ",")
	}
	rt.mu.Unlock()
}

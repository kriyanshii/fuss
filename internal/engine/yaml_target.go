package engine

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math/rand"
	"net"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"syscall"
	"time"

	"github.com/kriyanshii/fuss/internal/crashfs"
	"github.com/kriyanshii/fuss/proxy"
)

func (y *YAMLAdapter) Name() string { return y.cfg.Name }

func (y *YAMLAdapter) ResolveBinary(targetFlag string) (string, string, error) {
	primary, source, err := y.resolvePrimaryBinary(targetFlag)
	if err != nil {
		return "", "", err
	}
	if y.cfg.Topology.isRoleBased() {
		if _, _, rerr := y.resolveAllRoleBinaries(primary); rerr != nil {
			return "", "", rerr
		}
	}
	return primary, source, nil
}

func (y *YAMLAdapter) resolvePrimaryBinary(targetFlag string) (string, string, error) {
	if targetFlag != "" {
		p, err := exec.LookPath(targetFlag)
		if err != nil {
			return "", "", fmt.Errorf("no binary (-target %q): %w", targetFlag, err)
		}
		abs, err := filepath.Abs(p)
		if err != nil {
			return "", "", err
		}
		return abs, "-target", nil
	}
	for _, extra := range y.cfg.Binary.Extra {
		p, err := filepath.Abs(anchorYAMLRelative(extra, y.path))
		if err != nil {
			continue
		}
		st, err := os.Stat(p)
		if err == nil && !st.IsDir() {
			return p, extra, nil
		}
	}
	if y.cfg.Topology.isRoleBased() && y.cfg.Binary.Default == "" {
		// Prefer the first non-sidecar role that declares a binary, then any
		// role that declares one, so role-based scenarios do not require a
		// top-level binary matching cfg.Name on PATH.
		for _, pass := range []bool{false, true} {
			for _, r := range y.cfg.Topology.Roles {
				if r.Sidecar != pass || strings.TrimSpace(r.Binary) == "" {
					continue
				}
				p, err := resolveRoleBinary(r.Name, r.Binary, "", y.path)
				if err != nil {
					return "", "", err
				}
				return p, "role:" + r.Name, nil
			}
		}
	}
	name := y.cfg.Binary.Default
	if name == "" {
		name = y.cfg.Name
	}
	p, err := exec.LookPath(name)
	if err != nil {
		return "", "", fmt.Errorf("no %s binary (%q, extras %v): %w", y.cfg.Name, name, y.cfg.Binary.Extra, err)
	}
	abs, err := filepath.Abs(p)
	if err != nil {
		return "", "", err
	}
	return abs, "PATH", nil
}

func (y *YAMLAdapter) checkCrashFSSupport() error {
	if y.cfg.Topology.CrashFS {
		if err := crashfs.CheckSupport(); err != nil {
			return fmt.Errorf("topology.crash_fs: %w", err)
		}
	}
	return nil
}

func (y *YAMLAdapter) Init(seed int64, dir, binaryPath string) (AdapterTrial, error) {
	if err := y.checkCrashFSSupport(); err != nil {
		return nil, err
	}
	t := NewBaseTrial(seed, dir, binaryPath, "fuss-"+y.cfg.Name)
	if err := os.MkdirAll(t.Home(), 0o755); err != nil {
		return nil, err
	}
	addr := fmt.Sprintf("127.0.0.1:%d", y.cfg.PortBase+int(seed%int64(y.cfg.PortMod)))
	t.Data()["addr"] = addr
	t.Data()["workload"] = true
	vars := y.vars(t, "")
	dataDir := y.cfg.DataDir
	if dataDir == "" {
		dataDir = "${home}"
	}
	dataDir = expandTemplates(dataDir, vars)
	if err := os.MkdirAll(dataDir, 0o755); err != nil {
		return nil, err
	}
	t.Data()["data_dir"] = dataDir
	if y.replaySchedule != nil {
		t.Data()["nemesis_fixed"] = append([]NemesisEvent(nil), (*y.replaySchedule)...)
	}
	return t, nil
}
func (y *YAMLAdapter) Start(at AdapterTrial, log *os.File) (*exec.Cmd, error) {
	t, ok := at.(*BaseTrial)
	if !ok {
		return nil, fmt.Errorf("expected *BaseTrial, got %T", at)
	}
	if err := y.preflightWorkloadExecs(); err != nil {
		return nil, err
	}
	if y.cfg.Topology.Nodes > 0 {
		return y.startTopology(t, log)
	}
	if len(y.cfg.Steps) > 0 {
		return y.startSteps(t, log)
	}
	vars := y.vars(t, "")
	args := y.startArgs(t)
	cmd := y.trialCommand(t.Context(), t.BinaryPath(), args...)
	cmd.Stdout = log
	cmd.Stderr = log
	y.applyEnv(cmd, vars)
	if y.cfg.Start.WaitExit {
		to := parseYAMLDuration(y.cfg.Start.Timeout, stepTimeout)
		if err := runWithin(cmd, to); err != nil {
			return nil, err
		}
		return cmd, nil
	}
	if err := cmd.Start(); err != nil {
		return nil, err
	}
	h := y.healthSpec(t)
	if h.URL != "" {
		if err := waitYAMLHTTPContext(t.Context(), h, vars, parseYAMLDuration(h.Timeout, 5*time.Second)); err != nil {
			_ = kill(cmd)
			_ = waitTrialCommand(cmd)
			return nil, err
		}
	}
	if workload, _ := t.Data()["workload"].(bool); workload && y.cfg.Workload.HTTP.URL != "" {
		workloadCtx, cancel := context.WithCancel(t.Context())
		done := make(chan struct{})
		go func() {
			defer close(done)
			y.putUntilDeadContext(workloadCtx, t)
		}()
		t.stopWorkload = func() {
			cancel()
			<-done
		}
		if y.cfg.Workload.WaitFirstAck {
			if err := waitFirstAck(t, 15*time.Second); err != nil {
				t.stopWorkload()
				_ = kill(cmd)
				_ = waitTrialCommand(cmd)
				return nil, err
			}
		}
	}
	return cmd, nil
}

func (y *YAMLAdapter) startSteps(t *BaseTrial, log *os.File) (*exec.Cmd, error) {
	vars := y.vars(t, "")
	var after []yamlStep
	sawLive := false
	var live *exec.Cmd
	for i, st := range y.cfg.Steps {
		if sawLive {
			break
		}
		if st.Delay != "" {
			// Validated non-empty at load; zero only if empty (skipped above).
			if !waitTrial(t.Context(), mustYAMLDuration(st.Delay)) {
				return nil, t.Context().Err()
			}
		}
		args := y.expandSlice(st.Command, vars)
		if len(args) == 0 {
			if st.Delay != "" {
				continue
			}
			return nil, fmt.Errorf("step %q: empty command", st.Name)
		}
		cmd := y.trialCommand(t.Context(), args[0], args[1:]...)
		cmd.Stdout = log
		cmd.Stderr = log
		y.applyEnv(cmd, vars)
		if st.RunFor != "" {
			d := parseYAMLDuration(st.RunFor, time.Second)
			if err := cmd.Start(); err != nil {
				return nil, fmt.Errorf("step %q: %w", st.Name, err)
			}
			completed := waitTrial(t.Context(), d)
			if err := signalNamed(cmd, st.Stop); err != nil {
				_ = kill(cmd)
			}
			_ = waitTrialCommand(cmd)
			if !completed {
				return nil, t.Context().Err()
			}
			continue
		}
		if st.WaitExit {
			to := parseYAMLDuration(st.Timeout, stepTimeout)
			if err := runWithin(cmd, to); err != nil {
				return nil, fmt.Errorf("step %q: %w", st.Name, err)
			}
			continue
		}
		if err := cmd.Start(); err != nil {
			return nil, fmt.Errorf("step %q: %w", st.Name, err)
		}
		if st.Kill.At == "file" {
			t.Data()["file_kill"] = st.Kill.File
		}
		live = cmd
		sawLive = true
		if i+1 < len(y.cfg.Steps) {
			after = y.cfg.Steps[i+1:]
		}
		break
	}
	t.Data()["after_steps"] = after
	if live != nil {
		return live, nil
	}
	cmd := exec.Command("/bin/true")
	cmd.Stdout = log
	cmd.Stderr = log
	if err := cmd.Start(); err != nil {
		return nil, err
	}
	return cmd, nil
}

func signalNamed(cmd *exec.Cmd, name string) error {
	if cmd.Process == nil {
		return nil
	}
	switch strings.ToUpper(name) {
	case "", "SIGTERM", "TERM":
		return signalTopologyCmd(cmd, syscall.SIGTERM)
	case "SIGKILL", "KILL":
		return kill(cmd)
	default:
		return fmt.Errorf("unknown stop signal %q", name)
	}
}
func parseIsolateNode(s string) (int, error) {
	s = strings.TrimSpace(s)
	if !strings.HasPrefix(s, "node_") {
		return -1, fmt.Errorf("fault node %q: want node_<index>", s)
	}
	return strconv.Atoi(strings.TrimPrefix(s, "node_"))
}

func (y *YAMLAdapter) watchFaultTrigger(ctx context.Context, t *BaseTrial) error {
	spec := y.cfg.Fault.After.File
	vars := y.vars(t, "")
	glob := expandTemplates(spec.Glob, vars)
	contains := expandTemplates(spec.Contains, vars)
	poll := parseYAMLDuration(spec.Poll, time.Millisecond)
	timeout := parseYAMLDuration(spec.Timeout, 30*time.Second)
	return waitFileContainsContext(ctx, glob, contains, poll, timeout)
}

func (y *YAMLAdapter) watchIsolate(ctx context.Context, t *BaseTrial, rt *topologyRuntime) {
	err := y.watchFaultTrigger(ctx, t)
	vars := y.vars(t, "")

	rt.mu.Lock()
	if rt.Isolate == nil {
		rt.mu.Unlock()
		return
	}
	rt.Isolate.Done = true
	if err != nil {
		rt.mu.Unlock()
		return
	}
	rt.Isolate.TriggerFired = true
	target, terr := y.isolateTarget(vars)
	rt.Isolate.Target = target
	direction := y.cfg.Fault.Isolate.direction()
	rt.Isolate.Direction = direction
	if terr != nil {
		rt.Isolate.Fault = terr.Error()
		rt.mu.Unlock()
		return
	}
	rt.mu.Unlock()

	idx, perr := y.resolveIsolateTarget(target)
	if perr != nil {
		rt.mu.Lock()
		rt.Isolate.Fault = perr.Error()
		rt.mu.Unlock()
		return
	}
	y.cutIsolate(rt, idx, direction, t.Dir())
}

// isolateTarget is the node name at the moment the trigger fires.
// node_file wins over a static node: the scenario writes node_<index> there
// after it has observed the leader.
func (y *YAMLAdapter) isolateTarget(vars map[string]string) (string, error) {
	if file := strings.TrimSpace(y.cfg.Fault.Isolate.NodeFile); file != "" {
		path := expandTemplates(file, vars)
		b, err := os.ReadFile(path)
		if err != nil {
			return "", fmt.Errorf("node file: %w", err)
		}
		line := strings.TrimSpace(string(b))
		if i := strings.IndexAny(line, "\r\n"); i >= 0 {
			line = strings.TrimSpace(line[:i])
		}
		if line == "" {
			return "", fmt.Errorf("node file %s is empty", path)
		}
		return line, nil
	}
	return strings.TrimSpace(expandTemplates(y.cfg.Fault.Isolate.Node, vars)), nil
}

func (y *YAMLAdapter) watchPause(ctx context.Context, t *BaseTrial, rt *topologyRuntime) {
	err := y.watchFaultTrigger(ctx, t)
	vars := y.vars(t, "")

	rt.mu.Lock()
	if rt.Pause == nil {
		rt.mu.Unlock()
		return
	}
	rt.Pause.Done = true
	if err != nil {
		rt.mu.Unlock()
		return
	}
	rt.Pause.TriggerFired = true
	target := expandTemplates(y.cfg.Fault.Pause.Node, vars)
	rt.Pause.Target = target
	resume := y.cfg.Fault.Pause.resume()
	rt.Pause.Resume = resume
	rt.mu.Unlock()

	idx, perr := y.resolveIsolateTarget(target)
	if perr != nil {
		return
	}
	y.pauseNode(rt, idx)
}

func (y *YAMLAdapter) resolveIsolateTarget(target string) (int, error) {
	if y.cfg.Topology.isRoleBased() {
		return y.cfg.Topology.resolveNodeID(target)
	}
	return parseIsolateNode(target)
}

func (y *YAMLAdapter) pauseNode(rt *topologyRuntime, nodeIdx int) {
	rt.mu.Lock()
	var n *topologyNode
	if nodeIdx >= 0 && nodeIdx < len(rt.Nodes) {
		n = rt.Nodes[nodeIdx]
	}
	rt.mu.Unlock()
	if n == nil || n.cmd == nil || n.cmd.Process == nil {
		return
	}
	if err := signalTopologyCmd(n.cmd, syscall.SIGSTOP); err != nil {
		return
	}
	rt.mu.Lock()
	if rt.Pause != nil {
		rt.Pause.PauseTime = time.Now()
		rt.Pause.Paused = true
	}
	rt.mu.Unlock()
}

// isolateAppliedDoc is ${dir}/isolate_applied.json, written after Cut returns.
// Scenarios wait for it before accepting a post-cut read.
type isolateAppliedDoc struct {
	Target       string `json:"target"`
	Direction    string `json:"direction"`
	LinksCut     int    `json:"links_cut"`
	LinksTotal   int    `json:"links_total"`
	TriggerFired bool   `json:"trigger_fired"`
	CutTime      string `json:"cut_time,omitempty"`
}

func appliedFromEvidence(ev map[string]any) isolateAppliedDoc {
	if ev == nil {
		return isolateAppliedDoc{}
	}
	doc := isolateAppliedDoc{
		LinksCut:   asInt(ev["links_cut"]),
		LinksTotal: asInt(ev["links_total"]),
	}
	doc.Target, _ = ev["target"].(string)
	doc.Direction, _ = ev["direction"].(string)
	doc.TriggerFired, _ = ev["trigger_fired"].(bool)
	doc.CutTime, _ = ev["cut_time"].(string)
	return doc
}

func writeIsolateApplied(dir string, ev map[string]any) {
	if dir == "" || ev == nil {
		return
	}
	b, err := json.Marshal(appliedFromEvidence(ev))
	if err != nil {
		return
	}
	b = append(b, '\n')
	tmp := filepath.Join(dir, ".isolate_applied.json.tmp")
	final := filepath.Join(dir, "isolate_applied.json")
	if err := os.WriteFile(tmp, b, 0o644); err != nil {
		return
	}
	_ = os.Rename(tmp, final)
}

func (y *YAMLAdapter) cutIsolate(rt *topologyRuntime, nodeIdx int, direction, dir string) {
	rt.mu.Lock()
	cutAt := time.Now()
	if rt.Isolate != nil {
		rt.Isolate.CutTime = cutAt
		rt.Isolate.Direction = direction
	}
	mode := rt.ProxyMode
	type cutOp struct {
		link    *topologyLink
		partial bool // cut one source on a shared inbound proxy
	}
	var ops []cutOp
	for _, l := range rt.Links {
		if l == nil || l.Link == nil {
			continue
		}
		switch {
		case direction == "inbound" && l.To == nodeIdx:
			ops = append(ops, cutOp{link: l})
		case direction != "inbound" && mode == "per_node_owned" && l.From < 0:
			if l.To == nodeIdx {
				ops = append(ops, cutOp{link: l})
			} else {
				ops = append(ops, cutOp{link: l, partial: true})
			}
		case direction != "inbound" && (l.From == nodeIdx || l.To == nodeIdx):
			ops = append(ops, cutOp{link: l})
		}
	}
	rt.mu.Unlock()

	for _, op := range ops {
		l := op.link
		before := l.Link.Stats()
		tagBefore := l.Link.AllTagStats()
		if op.partial {
			src := nodeIdx
			l.Link.CutWhere(func(tag int, known bool) bool {
				return known && tag == src
			})
		} else {
			l.Link.Cut()
		}
		rt.mu.Lock()
		l.StatsBefore = before
		l.tagBefore = tagBefore
		l.CutTime = cutAt
		l.StatsAfter = l.Link.Stats()
		if op.partial {
			if l.cutFrom == nil {
				l.cutFrom = map[int]struct{}{}
			}
			l.cutFrom[nodeIdx] = struct{}{}
		} else {
			l.cut = true
			for i := range rt.Unknown {
				if rt.Unknown[i].Listen == l.Listen {
					rt.Unknown[i].Cut = true
				}
			}
		}
		rt.mu.Unlock()
	}
	writeIsolateApplied(dir, rt.isolateEvidence())
}

// ownedTagger maps an accepted client socket to the topology node that owns it.
func (y *YAMLAdapter) ownedTagger(rt *topologyRuntime, to int, listen string) func(net.Addr) (int, bool) {
	return func(remote net.Addr) (int, bool) {
		if remote == nil {
			rt.addUnknown(unknownOwner{To: to, Listen: listen})
			return 0, false
		}
		var last error
		for attempt := 0; attempt < 8; attempt++ {
			pids, by := rt.nodePIDs()
			if len(pids) == 0 {
				return -1, true
			}
			pid, err := proxy.OwnerPID(remote, pids)
			if err == nil {
				if idx, ok := by[pid]; ok {
					return idx, true
				}
			}
			last = err
			if attempt+1 < 8 {
				time.Sleep(20 * time.Millisecond)
			}
		}
		// A socket that is already gone was not a foreign owner. Recording it
		// as unknown makes a later cut look unproven after a slow lookup.
		if errors.Is(last, proxy.ErrOwnerGone) {
			return 0, false
		}
		rt.addUnknown(unknownOwner{To: to, Listen: listen, Remote: remote.String()})
		return 0, false
	}
}

func (rt *topologyRuntime) nodePIDs() ([]int, map[int]int) {
	rt.mu.Lock()
	defer rt.mu.Unlock()
	pids := make([]int, 0, len(rt.Nodes))
	by := make(map[int]int, len(rt.Nodes))
	for _, n := range rt.Nodes {
		if n == nil || n.PID <= 0 {
			continue
		}
		pids = append(pids, n.PID)
		by[n.PID] = n.Index
	}
	return pids, by
}

func (rt *topologyRuntime) addUnknown(u unknownOwner) {
	rt.mu.Lock()
	defer rt.mu.Unlock()
	for _, l := range rt.Links {
		if l != nil && l.Listen == u.Listen && l.cut {
			u.Cut = true
			break
		}
	}
	rt.Unknown = append(rt.Unknown, u)
}

func (rt *topologyRuntime) unknownOnCutLink() bool {
	rt.mu.Lock()
	defer rt.mu.Unlock()
	for _, u := range rt.Unknown {
		if u.Cut {
			return true
		}
	}
	return false
}

// checkIsolate returns a non-empty Verdict when the isolate fault cannot be proven.
func (y *YAMLAdapter) checkIsolate(ctx context.Context, rt *topologyRuntime) CheckResult {
	wait := parseYAMLDuration(y.cfg.Fault.After.File.Timeout, 30*time.Second) + 2*time.Second
	deadline := time.Now().Add(wait)
	for {
		rt.mu.Lock()
		done := rt.Isolate != nil && rt.Isolate.Done
		fired := rt.Isolate != nil && rt.Isolate.TriggerFired
		fault := ""
		if rt.Isolate != nil {
			fault = rt.Isolate.Fault
		}
		rt.mu.Unlock()
		if done {
			if !fired {
				return CheckResult{
					Verdict:  "UNKNOWN",
					Evidence: 1,
					Problems: []error{fmt.Errorf("fault.isolate: trigger did not fire")},
				}
			}
			if fault != "" {
				return CheckResult{
					Verdict:  "UNKNOWN",
					Evidence: 1,
					Problems: []error{fmt.Errorf("fault.isolate: %s", fault)},
				}
			}
			break
		}
		if time.Now().After(deadline) {
			return CheckResult{
				Verdict:  "UNKNOWN",
				Evidence: 1,
				Problems: []error{fmt.Errorf("fault.isolate: trigger did not fire")},
			}
		}
		if !waitTrial(ctx, 10*time.Millisecond) {
			return CheckResult{}
		}
	}
	obsDeadline := time.Now().Add(2 * time.Second)
	for {
		if rt.cutObserved() {
			if rt.unknownOnCutLink() {
				return CheckResult{
					Verdict:  "UNKNOWN",
					Evidence: 1,
					Problems: []error{fmt.Errorf("fault.isolate: unknown owner on a cut link")},
				}
			}
			return CheckResult{}
		}
		if time.Now().After(obsDeadline) {
			return CheckResult{
				Verdict:  "UNKNOWN",
				Evidence: 1,
				Problems: []error{fmt.Errorf("fault.isolate: no link closed or refused after cut")},
			}
		}
		if !waitTrial(ctx, 20*time.Millisecond) {
			return CheckResult{}
		}
	}
}

// checkPause returns a non-empty Verdict when the pause fault cannot be proven.
func (y *YAMLAdapter) checkPause(ctx context.Context, rt *topologyRuntime) CheckResult {
	wait := parseYAMLDuration(y.cfg.Fault.After.File.Timeout, 30*time.Second) + 2*time.Second
	deadline := time.Now().Add(wait)
	for {
		rt.mu.Lock()
		done := rt.Pause != nil && rt.Pause.Done
		fired := rt.Pause != nil && rt.Pause.TriggerFired
		paused := rt.Pause != nil && rt.Pause.Paused
		rt.mu.Unlock()
		if done {
			if !fired || !paused {
				return CheckResult{
					Verdict:  "UNKNOWN",
					Evidence: 1,
					Problems: []error{fmt.Errorf("fault.pause: trigger did not pause a node")},
				}
			}
			return CheckResult{}
		}
		if time.Now().After(deadline) {
			return CheckResult{
				Verdict:  "UNKNOWN",
				Evidence: 1,
				Problems: []error{fmt.Errorf("fault.pause: trigger did not pause a node")},
			}
		}
		if !waitTrial(ctx, 10*time.Millisecond) {
			return CheckResult{}
		}
	}
}
func waitYAMLHTTP(h yamlHTTP, vars map[string]string, d time.Duration) error {
	return waitYAMLHTTPContext(context.Background(), h, vars, d)
}

func waitYAMLHTTPContext(ctx context.Context, h yamlHTTP, vars map[string]string, d time.Duration) error {
	deadline := time.Now().Add(d)
	method := h.Method
	if method == "" {
		method = http.MethodGet
	}
	url := expandTemplates(h.URL, vars)
	client := &http.Client{Timeout: 100 * time.Millisecond}
	for time.Now().Before(deadline) {
		req, err := http.NewRequestWithContext(ctx, method, url, nil)
		if err != nil {
			return err
		}
		resp, err := client.Do(req)
		if err == nil {
			resp.Body.Close()
			if h.WantStatus == 0 || resp.StatusCode == h.WantStatus {
				return nil
			}
		}
		if !waitTrial(ctx, 20*time.Millisecond) {
			return ctx.Err()
		}
	}
	return fmt.Errorf("health %s %s did not succeed in %v", method, url, d)
}

func (y *YAMLAdapter) putUntilDead(t *BaseTrial) {
	y.putUntilDeadContext(t.Context(), t)
}

func (y *YAMLAdapter) putUntilDeadContext(ctx context.Context, t *BaseTrial) {
	h := y.cfg.Workload.HTTP
	to := parseYAMLDuration(h.Timeout, 100*time.Millisecond)
	client := &http.Client{Timeout: to}
	method := h.Method
	if method == "" {
		method = http.MethodPut
	}
	want := h.AckStatus
	if want == 0 {
		want = http.StatusOK
	}
	for n := 0; ; n++ {
		vars := y.vars(t, strconv.Itoa(n))
		url := expandTemplates(h.URL, vars)
		body := expandTemplates(h.Body, vars)
		req, err := http.NewRequestWithContext(ctx, method, url, strings.NewReader(body))
		if err != nil {
			return
		}
		resp, err := client.Do(req)
		if err != nil {
			return
		}
		io.Copy(io.Discard, resp.Body)
		resp.Body.Close()
		if resp.StatusCode == want {
			line := y.cfg.Workload.Ack.Record
			if line == "" {
				line = "ack ${key}\n"
			}
			line = expandTemplates(line, vars)
			if err := appendToFile(t.Record(), line); err != nil {
				return
			}
		}
	}
}

func parseYAMLDuration(s string, def time.Duration) time.Duration {
	if s == "" {
		return def
	}
	d, err := time.ParseDuration(s)
	if err != nil {
		return def
	}
	return d
}

// mustYAMLDuration parses a duration that LoadYAMLTarget already validated.
func mustYAMLDuration(s string) time.Duration {
	d, err := time.ParseDuration(s)
	if err != nil {
		return 0
	}
	return d
}

func (y *YAMLAdapter) Status(at AdapterTrial) (AdapterStatus, error) {
	t, ok := at.(*BaseTrial)
	if !ok {
		return nil, fmt.Errorf("expected *BaseTrial, got %T", at)
	}
	if y.cfg.Health.HTTP.URL == "" {
		return yamlStatus{State: "unknown"}, nil
	}
	vars := y.vars(t, "")
	client := &http.Client{Timeout: 100 * time.Millisecond}
	url := expandTemplates(y.cfg.Health.HTTP.URL, vars)
	resp, err := client.Get(url)
	if err != nil {
		return yamlStatus{State: "down"}, nil
	}
	resp.Body.Close()
	return yamlStatus{State: "running"}, nil
}

func (y *YAMLAdapter) Settle(query func() (AdapterStatus, error), deadline time.Duration) (AdapterStatus, error) {
	end := time.Now().Add(deadline)
	for {
		st, err := query()
		if err != nil {
			return st, err
		}
		if !st.IsRunning() {
			return st, nil
		}
		if time.Now().After(end) {
			return st, fmt.Errorf("timeout")
		}
		time.Sleep(20 * time.Millisecond)
	}
}

func (y *YAMLAdapter) startArgs(t *BaseTrial) []string {
	src := y.cfg.Args
	if w, _ := t.Data()["workload"].(bool); !w && len(y.cfg.Restart.Args) > 0 {
		src = y.cfg.Restart.Args
	}
	return y.expandSlice(src, y.vars(t, ""))
}

func (y *YAMLAdapter) healthSpec(t *BaseTrial) yamlHTTP {
	if w, _ := t.Data()["workload"].(bool); !w && y.cfg.Restart.Health.HTTP.URL != "" {
		return y.cfg.Restart.Health.HTTP
	}
	return y.cfg.Health.HTTP
}

func (y *YAMLAdapter) Check(at AdapterTrial, killed bool, phase string) []error {
	return y.CheckNamed(at, killed, phase).Problems
}

func (y *YAMLAdapter) CheckNamed(at AdapterTrial, killed bool, phase string) CheckResult {
	t, ok := at.(*BaseTrial)
	if !ok {
		return CheckResult{Verdict: "FAIL", Problems: []error{fmt.Errorf("expected *BaseTrial, got %T", at)}}
	}
	rt, _ := t.Data()["topology"].(*topologyRuntime)
	if rt != nil {
		defer y.stopTopology(rt)
	}
	primary := y.checkNamedPrimary(t, killed, phase, rt)
	if y.listAppendEnabled() {
		primary = mergeListAppend(primary, y.checkListAppend(t))
	}
	primary = y.finishWithConvergence(t, primary)
	return y.finishWithVerifyAcks(t, primary)
}

func (y *YAMLAdapter) checkNamedPrimary(t *BaseTrial, killed bool, phase string, rt *topologyRuntime) CheckResult {
	if rt != nil {
		if !rt.AllReady {
			return y.finishCheck(t, CheckResult{
				Verdict:  "UNKNOWN",
				Reason:   "nodes_not_ready",
				Evidence: 1,
				Problems: []error{fmt.Errorf("topology: a node was not ready in time")},
			})
		}
		if y.nemesisActive() {
			if rt.Nemesis != nil && rt.Nemesis.AbortReason != "" {
				return y.finishCheck(t, CheckResult{
					Verdict:  "UNKNOWN",
					Reason:   rt.Nemesis.AbortReason,
					Evidence: 1,
					Problems: []error{fmt.Errorf("%s", rt.Nemesis.AbortReason)},
				})
			}
			if rt.Nemesis != nil && rt.Nemesis.CheckStarted.IsZero() {
				rt.Nemesis.CheckStarted = time.Now()
			}
			if rt.Nemesis == nil || !rt.Nemesis.Done {
				return y.finishCheck(t, CheckResult{
					Verdict:  "UNKNOWN",
					Reason:   "nemesis_not_finished",
					Evidence: 1,
					Problems: []error{fmt.Errorf("nemesis: schedule did not finish")},
				})
			}
			if !rt.Nemesis.ReadyOK && !y.allNodesReadyEnabled() {
				msg := rt.Nemesis.Err
				if msg == "" {
					msg = "nodes not ready after quiet_period"
				}
				return y.finishCheck(t, CheckResult{
					Verdict:  "UNKNOWN",
					Reason:   "nodes_not_ready",
					Evidence: 1,
					Problems: []error{fmt.Errorf("nemesis: %s", msg)},
				})
			}
		}
		if y.cfg.Fault.Isolate.active() {
			if cr := y.checkIsolate(t.Context(), rt); cr.Verdict != "" {
				// The scenario's own UNKNOWN (failed read, wrong leader, cut
				// file missing) names the reason. A legal or illegal history
				// does not override a cut Fuss could not prove: the experiment
				// stays UNKNOWN. The check output stays, so the history
				// conclusion is still visible next to that verdict.
				if y.usesRulesCheck() {
					rules := y.checkRules(t)
					if rules.Verdict == "UNKNOWN" {
						return rules
					}
				}
				return cr
			}
		}
		if y.cfg.Fault.Pause.active() {
			if cr := y.checkPause(t.Context(), rt); cr.Verdict != "" {
				return cr
			}
		}
	}
	if after, ok := t.Data()["after_steps"].([]yamlStep); ok {
		if err := y.runAfterSteps(t, after); err != nil {
			return CheckResult{Verdict: "FAIL", Problems: []error{err}, Evidence: 1}
		}
	}
	if y.cfg.Workload.isBank() {
		y.finalBankReads(t)
	}
	if y.cfg.Check.Kind == "invariants" {
		return y.finishCheck(t, y.applyCheckAllNodesReady(t, y.checkInvariants(t, phase)))
	}
	if y.historyChecks() {
		return y.finishCheck(t, y.applyCheckAllNodesReady(t, y.checkHistory(t)))
	}
	if y.usesRulesCheck() {
		return y.finishCheck(t, y.applyCheckAllNodesReady(t, y.checkRules(t)))
	}
	if y.cfg.Check.AllNodesReady.enabled() {
		return y.finishCheck(t, y.evalAllNodesReady(t))
	}
	if y.propertiesActive() {
		return y.finishCheck(t, CheckResult{Verdict: "PASS", Evidence: 1})
	}
	if y.listAppendEnabled() && !y.historyChecks() && !y.usesRulesCheck() && y.cfg.Check.Kind != "invariants" {
		return y.finishCheck(t, CheckResult{Verdict: "PASS", Evidence: 0})
	}
	return y.checkAcks(t)
}

func (y *YAMLAdapter) propertiesActive() bool {
	p := y.cfg.Properties
	return len(p.Always) > 0 || len(p.Eventually) > 0 || len(p.Sometimes) > 0
}

func (y *YAMLAdapter) usesRulesCheck() bool {
	c := y.cfg.Check
	return len(c.Rules) > 0 || c.FileCount.Glob != "" || c.RecordCount.Contains != "" || len(c.Command.Command) > 0
}

func (y *YAMLAdapter) runAfterSteps(t *BaseTrial, steps []yamlStep) error {
	vars := y.vars(t, "")
	log, err := os.OpenFile(filepath.Join(t.Dir(), "after.log"), os.O_CREATE|os.O_APPEND|os.O_WRONLY, 0o644)
	if err != nil {
		return err
	}
	defer log.Close()
	for _, st := range steps {
		if st.Delay != "" {
			if !waitTrial(t.Context(), mustYAMLDuration(st.Delay)) {
				return t.Context().Err()
			}
		}
		args := y.expandSlice(st.Command, vars)
		if len(args) == 0 {
			if st.Delay != "" {
				continue
			}
			return fmt.Errorf("step %q: empty command", st.Name)
		}
		cmd := y.trialCommand(t.Context(), args[0], args[1:]...)
		cmd.Stdout = log
		cmd.Stderr = log
		y.applyEnv(cmd, vars)
		if st.RunFor != "" {
			if err := cmd.Start(); err != nil {
				return err
			}
			completed := waitTrial(t.Context(), parseYAMLDuration(st.RunFor, time.Second))
			_ = signalNamed(cmd, st.Stop)
			_ = waitTrialCommand(cmd)
			if !completed {
				return t.Context().Err()
			}
			continue
		}
		to := parseYAMLDuration(st.Timeout, stepTimeout)
		if err := runWithin(cmd, to); err != nil {
			return fmt.Errorf("step %q: %w", st.Name, err)
		}
	}
	return nil
}

func (y *YAMLAdapter) checkRules(t *BaseTrial) CheckResult {
	return y.evalRules(t, y.cfg.Check, true)
}

func (y *YAMLAdapter) evalRules(t *BaseTrial, c yamlCheck, publish bool) CheckResult {
	vars := y.vars(t, "")
	vals := map[string]any{}
	evidence := 0
	if c.FileCount.Glob != "" {
		g := expandTemplates(c.FileCount.Glob, vars)
		contains := expandTemplates(c.FileCount.Contains, vars)
		equals := expandTemplates(c.FileCount.Equals, vars)
		n := countMatchingFiles(g, contains, c.FileCount.JSONField, equals)
		name := c.FileCount.As
		if name == "" {
			name = "files"
		}
		vals[name] = n
		evidence += n
	}
	if c.RecordCount.Contains != "" {
		needle := expandTemplates(c.RecordCount.Contains, vars)
		n := strings.Count(t.RecordContent(), needle)
		name := c.RecordCount.As
		if name == "" {
			name = "matches"
		}
		vals[name] = n
		evidence += n
	}
	if len(c.Command.Command) > 0 {
		args := y.expandSlice(c.Command.Command, vars)
		cmd := y.trialCommand(t.Context(), args[0], args[1:]...)
		y.applyEnv(cmd, vars)
		var output strings.Builder
		cmd.Stdout, cmd.Stderr = &output, &output
		err := cmd.Start()
		if err == nil {
			err = waitTrialCommand(cmd)
		}
		out := output.String()
		s := out
		name := c.Command.As
		if name == "" {
			name = "stdout"
		}
		vals[name] = s
		if c.Command.Contains != "" {
			want := expandTemplates(c.Command.Contains, vars)
			vals[name+"_hits"] = strings.Count(s, want)
			if strings.Contains(s, want) {
				evidence++
			}
		} else if len(s) > 0 {
			evidence++
		}
		if err != nil {
			vals[name+"_err"] = err.Error()
		}
	}
	if evidence == 0 {
		evidence = 1
	}
	// Surface check vals (e.g. command stdout) in trial JSON evidence.check.
	// A property rule check leaves the scenario check's vals in place.
	if publish {
		t.Data()["check_vals"] = vals
	}
	for _, r := range c.Rules {
		if r.Else != "" && len(r.If) == 0 {
			return y.withTornSummary(t, CheckResult{Verdict: r.Else, Evidence: evidence})
		}
		if matchYAMLRule(r.If, vals) {
			v := r.Verdict
			if v == "" {
				v = "FAIL"
			}
			return y.withTornSummary(t, CheckResult{Verdict: v, Evidence: evidence})
		}
	}
	return y.withTornSummary(t, CheckResult{Verdict: "FAIL", Evidence: evidence, Problems: []error{fmt.Errorf("no rule matched %v", vals)}})
}

// withTornSummary records torn_files and torn_bytes in summary.txt when a
// non-PASS rule check ran a torn power_cut. Default cuts omit those fields,
// so their summaries stay unchanged.
func (y *YAMLAdapter) withTornSummary(t *BaseTrial, cr CheckResult) CheckResult {
	if cr.Summary != "" || cr.Verdict == "" || cr.Verdict == "PASS" || t == nil {
		return cr
	}
	rt, _ := t.Data()["topology"].(*topologyRuntime)
	if rt == nil {
		return cr
	}
	events, _ := rt.nemesisEvents()
	var torn []NemesisEvent
	for _, ev := range events {
		if ev.Action == "power_cut" && nemesisActionExecuted(ev) {
			if n, _ := powerCutCount(ev.Details, "torn_files"); n > 0 {
				torn = append(torn, ev)
			}
		}
	}
	if len(torn) == 0 {
		return cr
	}
	var b strings.Builder
	fmt.Fprintf(&b, "%s\n", cr.Verdict)
	formatNemesisSummary(&b, torn)
	cr.Summary = b.String()
	return cr
}

// Frozen: do not extend this legacy YAML data-assertion matcher. New
// target-specific checks belong in an external worker or convergence probe.
//
// countMatchingFiles is filepath.Glob, then optionally keeps only files whose
// contents match. An empty contains and jsonField counts every glob hit, as
// before. jsonField is either a dotted path (dagRun.id) or a bare key name
// searched recursively through objects and arrays.
func countMatchingFiles(glob, contains, jsonField, equals string) int {
	m, _ := filepath.Glob(glob)
	if contains == "" && jsonField == "" {
		return len(m)
	}
	n := 0
	for _, p := range m {
		st, err := os.Stat(p)
		if err != nil || st.IsDir() {
			continue
		}
		b, err := os.ReadFile(p)
		if err != nil {
			continue
		}
		if contains != "" && !strings.Contains(string(b), contains) {
			continue
		}
		if jsonField != "" && !jsonFieldEquals(b, jsonField, equals) {
			continue
		}
		n++
	}
	return n
}

func jsonFieldEquals(b []byte, field, want string) bool {
	var v any
	if err := json.Unmarshal(b, &v); err != nil {
		return false
	}
	if strings.Contains(field, ".") {
		return jsonPathEquals(v, strings.Split(field, "."), want)
	}
	return jsonHasFieldEquals(v, field, want)
}

// Frozen: do not extend this legacy YAML data-assertion matcher. New
// target-specific checks belong in an external worker or convergence probe.
func jsonPathEquals(v any, path []string, want string) bool {
	cur := v
	for _, p := range path {
		m, ok := cur.(map[string]any)
		if !ok {
			return false
		}
		cur, ok = m[p]
		if !ok {
			return false
		}
	}
	return fmt.Sprint(cur) == want
}

func jsonHasFieldEquals(v any, field, want string) bool {
	switch x := v.(type) {
	case map[string]any:
		if got, ok := x[field]; ok && fmt.Sprint(got) == want {
			return true
		}
		for _, child := range x {
			if jsonHasFieldEquals(child, field, want) {
				return true
			}
		}
	case []any:
		for _, child := range x {
			if jsonHasFieldEquals(child, field, want) {
				return true
			}
		}
	}
	return false
}

// Frozen: do not extend this legacy YAML data-assertion matcher. New
// target-specific checks belong in an external worker or convergence probe.
func matchYAMLRule(ifm map[string]any, vals map[string]any) bool {
	if len(ifm) == 0 {
		return false
	}
	for k, want := range ifm {
		switch {
		case strings.HasSuffix(k, "_eq"):
			if asInt(vals[strings.TrimSuffix(k, "_eq")]) != asInt(want) {
				return false
			}
		case strings.HasSuffix(k, "_gte"):
			if asInt(vals[strings.TrimSuffix(k, "_gte")]) < asInt(want) {
				return false
			}
		case strings.HasSuffix(k, "_gt"):
			if asInt(vals[strings.TrimSuffix(k, "_gt")]) <= asInt(want) {
				return false
			}
		case strings.HasSuffix(k, "_lte"):
			if asInt(vals[strings.TrimSuffix(k, "_lte")]) > asInt(want) {
				return false
			}
		case strings.HasSuffix(k, "_lt"):
			if asInt(vals[strings.TrimSuffix(k, "_lt")]) >= asInt(want) {
				return false
			}
		case strings.HasSuffix(k, "_contains"):
			name := strings.TrimSuffix(k, "_contains")
			s, ok := stringVal(vals, name)
			if !ok {
				s, ok = stringVal(vals, name+"_out")
			}
			if !ok || !strings.Contains(s, fmt.Sprint(want)) {
				return false
			}
		default:
			return false
		}
	}
	return true
}

func stringVal(vals map[string]any, name string) (string, bool) {
	v, ok := vals[name]
	if !ok || v == nil {
		return "", false
	}
	s, ok := v.(string)
	if ok {
		return s, true
	}
	return fmt.Sprint(v), true
}

func asInt(v any) int {
	switch x := v.(type) {
	case int:
		return x
	case int64:
		return int(x)
	case float64:
		return int(x)
	case string:
		n, _ := strconv.Atoi(x)
		return n
	default:
		n, _ := strconv.Atoi(fmt.Sprint(v))
		return n
	}
}

func (y *YAMLAdapter) checkAcks(t *BaseTrial) CheckResult {
	acked := parseAckKeys(t.RecordContent())
	if len(acked) == 0 {
		return CheckResult{Verdict: "UNKNOWN", Evidence: 0}
	}
	if y.cfg.Check.ForEach != "" && y.cfg.Check.ForEach != "ack" {
		return CheckResult{Verdict: "FAIL", Evidence: len(acked), Problems: []error{fmt.Errorf("check.for_each %q not supported", y.cfg.Check.ForEach)}}
	}
	if y.cfg.Check.HTTP.URL == "" {
		return CheckResult{Verdict: "FAIL", Evidence: len(acked), Problems: []error{fmt.Errorf("check.http.url is required for for_each ack")}}
	}

	t.Data()["workload"] = false
	if live, _ := t.Data()["topology"].(*topologyRuntime); !y.cfg.Topology.CrashFS || live == nil {
		log, err := os.Create(filepath.Join(t.Dir(), "check.log"))
		if err != nil {
			return CheckResult{Verdict: "FAIL", Evidence: len(acked), Problems: []error{fmt.Errorf("check log: %w", err)}}
		}
		defer log.Close()

		cmd, err := y.Start(t, log)
		if err != nil {
			return CheckResult{Verdict: "FAIL", Evidence: len(acked), Problems: []error{fmt.Errorf("restart: %w", err)}}
		}
		if rt, _ := t.Data()["topology"].(*topologyRuntime); rt != nil && rt != live {
			defer y.stopTopology(rt)
		}
		defer func() {
			if cmd.Process != nil {
				_ = kill(cmd)
				_ = waitTrialCommand(cmd)
			}
		}()
	}

	h := y.cfg.Check.HTTP
	method := h.Method
	if method == "" {
		method = http.MethodGet
	}
	want := h.WantStatus
	if want == 0 {
		want = http.StatusOK
	}
	client := &http.Client{Timeout: parseYAMLDuration(h.Timeout, 200*time.Millisecond)}
	var problems []error
	for _, key := range acked {
		vars := y.vars(t, "")
		vars["key"] = key
		url := expandTemplates(h.URL, vars)
		req, err := http.NewRequestWithContext(t.Context(), method, url, nil)
		if err != nil {
			problems = append(problems, err)
			continue
		}
		resp, err := client.Do(req)
		if err != nil {
			problems = append(problems, fmt.Errorf("GET %s: %w", key, err))
			continue
		}
		io.Copy(io.Discard, resp.Body)
		resp.Body.Close()
		if resp.StatusCode != want {
			problems = append(problems, fmt.Errorf("key %q missing after restart (status %d)", key, resp.StatusCode))
		}
	}
	if len(problems) > 0 {
		v := y.cfg.Check.MissVerdict
		if v == "" {
			v = "FAIL"
		}
		return CheckResult{Verdict: v, Evidence: len(acked), Problems: problems}
	}
	return CheckResult{Verdict: "PASS", Evidence: len(acked)}
}

func parseAckKeys(rec string) []string {
	var keys []string
	for _, line := range strings.Split(rec, "\n") {
		if strings.HasPrefix(line, "ack ") {
			key := strings.TrimSpace(strings.TrimPrefix(line, "ack "))
			if key != "" {
				keys = append(keys, key)
			}
		}
	}
	return keys
}

func waitFirstAck(t *BaseTrial, d time.Duration) error {
	deadline := time.Now().Add(d)
	for time.Now().Before(deadline) {
		if strings.Contains(t.RecordContent(), "ack ") {
			return nil
		}
		if !waitTrial(t.Context(), 5*time.Millisecond) {
			return t.Context().Err()
		}
	}
	return fmt.Errorf("no PUT returned 200")
}

func (y *YAMLAdapter) WaitBeforeKill(at AdapterTrial, seed int64) (time.Duration, bool, error) {
	t, ok := at.(*BaseTrial)
	if !ok {
		return 0, false, fmt.Errorf("expected *BaseTrial, got %T", at)
	}
	if y.nemesisActive() {
		rng, _ := t.Data()["rng"].(*rand.Rand)
		if rng == nil {
			rng = rand.New(rand.NewSource(seed))
		}
		start := time.Now()
		if err := y.runNemesis(t, rng); err != nil {
			return time.Since(start), true, err
		}
		return time.Since(start), true, nil
	}
	spec, ok := t.Data()["file_kill"].(yamlKillFile)
	if !ok {
		if y.cfg.Kill.At != "file" {
			return 0, false, nil
		}
		spec = y.cfg.Kill.File
	}
	vars := y.vars(t, "")
	start := time.Now()
	if err := waitFileContainsContext(t.Context(), expandTemplates(spec.Glob, vars), expandTemplates(spec.Contains, vars), parseYAMLDuration(spec.Poll, time.Millisecond), parseYAMLDuration(spec.Timeout, 30*time.Second)); err != nil {
		return time.Since(start), true, err
	}
	if spec.OffsetMS > 0 {
		off := rand.New(rand.NewSource(seed)).Intn(spec.OffsetMS + 1)
		if !waitTrial(t.Context(), time.Duration(off)*time.Millisecond) {
			return time.Since(start), true, t.Context().Err()
		}
	}
	return time.Since(start), true, nil
}

// Frozen: do not extend this legacy YAML data-assertion matcher. New
// target-specific checks belong in an external worker or convergence probe.
func waitFileContains(glob, needle string, poll, timeout time.Duration) error {
	return waitFileContainsContext(context.Background(), glob, needle, poll, timeout)
}

func waitFileContainsContext(ctx context.Context, glob, needle string, poll, timeout time.Duration) error {
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		matches, _ := filepath.Glob(glob)
		for _, p := range matches {
			b, err := os.ReadFile(p)
			if err != nil {
				continue
			}
			if strings.Contains(string(b), needle) {
				return nil
			}
		}
		if !waitTrial(ctx, poll) {
			return ctx.Err()
		}
	}
	return fmt.Errorf("no file matching %q contained %q in %v", glob, needle, timeout)
}

func (y *YAMLAdapter) RunControl(name string, seed int64, binaryPath string) error {
	return y.RunControlContext(context.Background(), name, seed, binaryPath)
}

func (y *YAMLAdapter) RunControlContext(ctx context.Context, name string, seed int64, binaryPath string) error {
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	ctl, ok := y.cfg.Controls[name]
	if !ok {
		return fmt.Errorf("unknown control %q", name)
	}
	dir, err := os.MkdirTemp("", fmt.Sprintf("fuss-ctl-%s-%d-", y.cfg.Name, seed))
	if err != nil {
		return err
	}
	defer os.RemoveAll(dir)
	at, err := y.Init(seed, dir, binaryPath)
	if err != nil {
		return err
	}
	if bt, ok := at.(*BaseTrial); ok {
		bt.ctx = ctx
	}
	at.Data()["workload"] = false
	if ctl.PlantDir != "" {
		src, err := y.resolvePlant(ctl.PlantDir)
		if err != nil {
			return err
		}
		if err := os.RemoveAll(at.Home()); err != nil {
			return err
		}
		if err := os.MkdirAll(at.Home(), 0o755); err != nil {
			return err
		}
		if err := os.CopyFS(at.Home(), os.DirFS(src)); err != nil {
			return fmt.Errorf("plant_dir %s: %w", src, err)
		}
	}
	if ctl.PlantRecord != "" {
		if err := appendToFile(at.Record(), ctl.PlantRecord); err != nil {
			return err
		}
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	cr := y.CheckNamed(at, true, "control")
	if err := ctx.Err(); err != nil {
		return err
	}
	want := ctl.ExpectVerdict
	if want == "" {
		want = "FAIL"
	}
	if cr.Verdict == want {
		return nil
	}
	return fmt.Errorf("control BROKEN: staged state judged %s, want %s (%v)", cr.Verdict, want, cr.Problems)
}

func (y *YAMLAdapter) resolvePlant(p string) (string, error) {
	cands := []string{p, filepath.Join(filepath.Dir(y.path), p)}
	for _, c := range cands {
		st, err := os.Stat(c)
		if err == nil && st.IsDir() {
			abs, err := filepath.Abs(c)
			if err != nil {
				return "", err
			}
			return abs, nil
		}
	}
	return "", fmt.Errorf("plant_dir %q not found", p)
}

func (y *YAMLAdapter) Controls() []string {
	names := make([]string, 0, len(y.cfg.Controls))
	for n := range y.cfg.Controls {
		names = append(names, n)
	}
	slices.Sort(names)
	return names
}

func (y *YAMLAdapter) KillWindow() (minMS, maxMS int) {
	if y.nemesisActive() {
		return 0, 0
	}
	minMS = y.cfg.Kill.Delay.MinMS
	maxMS = y.cfg.Kill.Delay.MaxMS
	if maxMS <= minMS {
		return 0, 3000
	}
	return minMS, maxMS
}
func (y *YAMLAdapter) nemesisActive() bool { return y.cfg.Nemesis.active() }

type yamlStatus struct {
	State string
}

func (s yamlStatus) String() string  { return s.State }
func (s yamlStatus) IsRunning() bool { return s.State == "running" }

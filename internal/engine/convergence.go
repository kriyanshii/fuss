package engine

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"sort"
	"strings"
	"sync"
	"time"

	"github.com/kriyanshii/fuss/history"
)

const (
	convergenceDefaultPoll    = 500 * time.Millisecond
	convergenceDefaultSettle  = 2
	maxConvergenceProbeBytes  = 1 << 20
	verdictReplicaDivergence  = "REPLICA DIVERGENCE"
	verdictConvergenceTimeout = "CONVERGENCE TIMEOUT"
	convergenceTimeoutFail    = "convergence_timeout_fail"
	convergenceTimeoutReason  = "convergence_timeout"
)

var convergenceExactPlaceholders = map[string]struct{}{
	"run_id": {}, "binary": {}, "home": {}, "addr": {}, "seed": {}, "dir": {},
	"key": {}, "n": {}, "i": {}, "id": {}, "role": {}, "port": {}, "data_dir": {},
	"peers": {}, "peers_via_proxy": {}, "name": {}, "client_port": {},
	"client_proxy": {}, "client_addrs": {}, "object_store_addr": {},
	"object_store_url": {}, "FUSS_HISTORY_PATH": {},
}

var convergencePlaceholderPrefixes = []string{
	"peer_addr_", "peer_proxy_to_", "node_proxy_addr_", "client_addr_",
	"port_", "addr_", "object_store_addr_", "object_store_url_",
}

// ConvergenceReport is the post-heal digest poll recorded on the trial.
type ConvergenceReport struct {
	Status         string            `json:"status"`
	Polls          int               `json:"polls"`
	ElapsedMS      int64             `json:"elapsed_ms"`
	AgreeingGroups int               `json:"agreeing_groups"`
	Nodes          []ConvergenceNode `json:"nodes"`
	DiffPreview    string            `json:"diff_preview,omitempty"`
}

// ConvergenceNode is one replica snapshot from the last poll.
type ConvergenceNode struct {
	NodeID string `json:"node_id"`
	Role   string `json:"role,omitempty"`
	OK     bool   `json:"ok"`
	SHA256 string `json:"sha256,omitempty"`
	Bytes  int    `json:"bytes"`
}

func (c *yamlConvergence) enabled() bool {
	return c != nil && len(c.Cmd) > 0 && strings.TrimSpace(c.Cmd[0]) != ""
}

func validateConvergence(path string, cfg *yamlTarget) error {
	if cfg == nil || cfg.Check.Convergence == nil {
		return nil
	}
	c := cfg.Check.Convergence
	if !c.enabled() {
		return fmt.Errorf("target-config %s: check.convergence cmd is required", path)
	}
	if cfg.Topology.Nodes <= 0 && len(cfg.Topology.Roles) == 0 {
		return fmt.Errorf("target-config %s: check.convergence requires topology.nodes", path)
	}
	if strings.TrimSpace(c.Timeout) == "" {
		return fmt.Errorf("target-config %s: check.convergence timeout is required", path)
	}
	d, err := time.ParseDuration(c.Timeout)
	if err != nil || d <= 0 {
		return fmt.Errorf("target-config %s: check.convergence timeout %q must be a positive duration", path, c.Timeout)
	}
	c.timeout = d
	if strings.TrimSpace(c.PollInterval) == "" {
		c.poll = convergenceDefaultPoll
	} else {
		p, err := time.ParseDuration(c.PollInterval)
		if err != nil || p <= 0 {
			return fmt.Errorf("target-config %s: check.convergence poll_interval %q must be a positive duration", path, c.PollInterval)
		}
		c.poll = p
	}
	if c.SettleReads == 0 {
		c.settle = convergenceDefaultSettle
	} else if c.SettleReads < 1 {
		return fmt.Errorf("target-config %s: check.convergence settle_reads must be >= 1", path)
	} else {
		c.settle = c.SettleReads
	}
	switch strings.TrimSpace(c.Normalize) {
	case "", "trim":
		c.Normalize = "trim"
	case "none", "sort_lines", "sha256":
		c.Normalize = strings.TrimSpace(c.Normalize)
	default:
		return fmt.Errorf("target-config %s: check.convergence normalize %q is not supported (none, trim, sort_lines, sha256)", path, c.Normalize)
	}
	switch strings.TrimSpace(c.OnTimeout) {
	case "", "inconclusive":
		c.OnTimeout = "inconclusive"
	case "fail":
		c.OnTimeout = "fail"
	default:
		return fmt.Errorf("target-config %s: check.convergence on_timeout %q is not supported (inconclusive or fail)", path, c.OnTimeout)
	}
	if err := validateConvergenceTemplates(path, c.Cmd); err != nil {
		return err
	}
	if cmd0 := strings.TrimSpace(c.Cmd[0]); cmd0 != "" && !strings.Contains(cmd0, "${") {
		if _, err := exec.LookPath(cmd0); err != nil {
			if _, statErr := os.Stat(cmd0); statErr != nil {
				return fmt.Errorf("target-config %s: check.convergence cmd %q: %w", path, cmd0, err)
			}
		}
	}
	return nil
}

func validateConvergenceTemplates(path string, cmd []string) error {
	for _, arg := range cmd {
		rest := arg
		for {
			start := strings.Index(rest, "${")
			if start < 0 {
				break
			}
			rest = rest[start+2:]
			end := strings.Index(rest, "}")
			if end < 0 {
				return fmt.Errorf("target-config %s: check.convergence cmd has unclosed placeholder in %q", path, arg)
			}
			name := rest[:end]
			if !convergencePlaceholderOK(name) {
				return fmt.Errorf("target-config %s: check.convergence cmd placeholder ${%s} is not supported", path, name)
			}
			rest = rest[end+1:]
		}
	}
	return nil
}

func convergencePlaceholderOK(name string) bool {
	if name == "" {
		return false
	}
	if _, ok := convergenceExactPlaceholders[name]; ok {
		return true
	}
	for _, prefix := range convergencePlaceholderPrefixes {
		if strings.HasPrefix(name, prefix) && len(name) > len(prefix) {
			return true
		}
	}
	return false
}

func (y *YAMLAdapter) convergenceEnabled() bool {
	return y != nil && y.cfg.Check.Convergence.enabled()
}

func (y *YAMLAdapter) finishWithConvergence(t *BaseTrial, primary CheckResult) CheckResult {
	if !y.convergenceEnabled() {
		return primary
	}
	rt, _ := t.Data()["topology"].(*topologyRuntime)
	if !convergenceRunnable(t, rt) {
		return primary
	}
	conv := y.checkConvergence(t)
	if primary.Verdict == "UNKNOWN" && nemesisAborted(rt) && conv.Verdict == verdictConvergenceTimeout {
		return primary
	}
	return mergeConvergence(primary, conv)
}

func nemesisAborted(rt *topologyRuntime) bool {
	if rt == nil {
		return false
	}
	rt.mu.Lock()
	defer rt.mu.Unlock()
	return rt.Nemesis != nil && rt.Nemesis.AbortReason != ""
}

func convergenceRunnable(t *BaseTrial, rt *topologyRuntime) bool {
	if t != nil && t.Context() != nil && t.Context().Err() != nil {
		return false
	}
	if rt == nil {
		return false
	}
	return convergenceHasRunningNodes(rt)
}

func convergenceHasRunningNodes(rt *topologyRuntime) bool {
	if rt == nil {
		return false
	}
	rt.mu.Lock()
	defer rt.mu.Unlock()
	for _, n := range rt.Nodes {
		if n == nil || n.Sidecar {
			continue
		}
		if !n.dead && n.PID > 0 {
			return true
		}
	}
	return false
}

func mergeConvergence(primary, conv CheckResult) CheckResult {
	if conv.Verdict == "" || conv.Verdict == "PASS" {
		return primary
	}
	switch primary.Verdict {
	case "NONLINEARIZABLE", "LOST WRITE", "FAIL", verdictReplicaDivergence, verdictIsolationViolation:
		return primary
	}
	if conv.Verdict == verdictReplicaDivergence {
		conv.Problems = append(conv.Problems, primary.Problems...)
		return conv
	}
	if conv.Verdict == verdictConvergenceTimeout && (primary.Verdict == "UNKNOWN" || primary.Verdict == verdictIsolationUnknown) && conv.Reason != convergenceTimeoutFail {
		return primary
	}
	if primary.Verdict == "" || primary.Verdict == "PASS" || primary.Verdict == "UNKNOWN" || primary.Verdict == "UNAVAILABLE" || primary.Verdict == verdictConvergenceTimeout || primary.Verdict == verdictIsolationUnknown {
		if primary.Verdict != "" && primary.Verdict != "PASS" {
			conv.Problems = append(conv.Problems, primary.Problems...)
		}
		return conv
	}
	return primary
}

func (y *YAMLAdapter) checkConvergence(t *BaseTrial) CheckResult {
	c := y.cfg.Check.Convergence
	rt, _ := t.Data()["topology"].(*topologyRuntime)
	if rt == nil {
		return CheckResult{
			Verdict:  "UNKNOWN",
			Reason:   "convergence_no_topology",
			Evidence: 1,
			Problems: []error{fmt.Errorf("check.convergence: topology is not running")},
		}
	}
	nodes := convergenceTargets(rt.evidence())
	if len(nodes) == 0 {
		return CheckResult{
			Verdict:  "UNKNOWN",
			Reason:   "convergence_no_nodes",
			Evidence: 1,
			Problems: []error{fmt.Errorf("check.convergence: no target nodes")},
		}
	}
	ctx := context.Background()
	if t != nil && t.Context() != nil {
		ctx = t.Context()
	}
	historyPath, cleanupHistory, err := writeConvergenceHistory(t)
	if err != nil {
		return CheckResult{
			Verdict:  "UNKNOWN",
			Reason:   "convergence_history",
			Evidence: 1,
			Problems: []error{fmt.Errorf("check.convergence: %w", err)},
		}
	}
	defer cleanupHistory()
	if t != nil {
		t.Data()["convergence_history_path"] = historyPath
	}
	deadline := time.Now().Add(c.timeout)
	start := time.Now()
	var last, lastDiverged []ConvergenceNode
	streak := 0
	polls := 0
	for {
		if err := ctx.Err(); err != nil {
			return y.finishConvergenceDeadline(t, c, polls, start, last, lastDiverged, fmt.Errorf("check.convergence: %w", err))
		}
		remain := time.Until(deadline)
		if remain <= 0 {
			break
		}
		if ctx.Err() != nil {
			return y.finishConvergenceDeadline(t, c, polls, start, last, lastDiverged, ctx.Err())
		}
		polls++
		last = y.pollConvergence(ctx, t, rt, nodes, remain)
		if convergenceDiverged(last) {
			lastDiverged = append([]ConvergenceNode(nil), last...)
		} else if convergenceSettled(last, c.AllowEmpty) {
			lastDiverged = nil
		}
		if convergenceSettled(last, c.AllowEmpty) {
			streak++
			if streak >= c.settle {
				report := convergenceReport("converged", polls, time.Since(start), last, "")
				y.storeConvergence(t, report)
				return CheckResult{Verdict: "PASS", Evidence: 1}
			}
		} else {
			streak = 0
		}
		sleep := c.poll
		if left := time.Until(deadline); left < sleep {
			sleep = left
		}
		if sleep > 0 && !waitTrial(ctx, sleep) {
			return y.finishConvergenceDeadline(t, c, polls, start, last, lastDiverged, ctx.Err())
		}
	}
	return y.finishConvergenceDeadline(t, c, polls, start, last, lastDiverged, fmt.Errorf("check.convergence: timeout"))
}

func (y *YAMLAdapter) finishConvergenceDeadline(t *BaseTrial, c *yamlConvergence, polls int, start time.Time, last, lastDiverged []ConvergenceNode, err error) CheckResult {
	nodes := last
	if lastDiverged != nil && !convergenceDiverged(last) && !convergenceSettled(last, c.AllowEmpty) {
		nodes = lastDiverged
	}
	report := convergenceReport("", polls, time.Since(start), nodes, "")
	if convergenceDiverged(nodes) {
		report.Status = "diverged"
		report.DiffPreview = convergenceDiffPreview(nodes)
		report.AgreeingGroups = agreeingGroups(nodes)
		y.storeConvergence(t, report)
		msg := report.DiffPreview
		if msg == "" {
			msg = "replica digests disagree after heal_all"
		}
		return CheckResult{
			Verdict:  verdictReplicaDivergence,
			Reason:   "replica_divergence",
			Evidence: 1,
			Summary:  msg + "\n",
			Problems: []error{fmt.Errorf("%s", msg)},
		}
	}
	report.Status = "timeout"
	if allEmpty(nodes) && !c.AllowEmpty {
		report.Status = "probe_failed"
	}
	y.storeConvergence(t, report)
	if err == nil {
		err = fmt.Errorf("check.convergence: %s", report.Status)
	}
	return y.convergenceTimeoutResult(c, report, err)
}

func convergenceDiverged(nodes []ConvergenceNode) bool {
	return agreeingGroups(nodes) >= 2 && reachableOK(nodes) >= 2
}

func (y *YAMLAdapter) convergenceTimeoutResult(c *yamlConvergence, report ConvergenceReport, err error) CheckResult {
	reason := convergenceTimeoutReason
	if c != nil && c.OnTimeout == "fail" {
		reason = convergenceTimeoutFail
	}
	msg := "convergence timeout"
	if err != nil {
		msg = err.Error()
	}
	return CheckResult{
		Verdict:  verdictConvergenceTimeout,
		Reason:   reason,
		Evidence: 1,
		Summary:  msg + "\n",
		Problems: []error{fmt.Errorf("%s", msg)},
	}
}

func (y *YAMLAdapter) pollConvergence(ctx context.Context, t *BaseTrial, rt *topologyRuntime, nodes []TopologyNode, remain time.Duration) []ConvergenceNode {
	out := make([]ConvergenceNode, len(nodes))
	var wg sync.WaitGroup
	for i, node := range nodes {
		wg.Add(1)
		go func(i int, node TopologyNode) {
			defer wg.Done()
			out[i] = y.probeConvergenceNode(ctx, t, rt, node, remain)
		}(i, node)
	}
	wg.Wait()
	return out
}

func (y *YAMLAdapter) probeConvergenceNode(ctx context.Context, t *BaseTrial, rt *topologyRuntime, node TopologyNode, remain time.Duration) ConvergenceNode {
	id := node.ID
	if id == "" {
		id = nodeName(node.I)
	}
	res := ConvergenceNode{NodeID: id, Role: node.Role}
	vars := y.convergenceVars(t, rt, node)
	argv := y.expandSlice(y.cfg.Check.Convergence.Cmd, vars)
	if len(argv) == 0 || strings.TrimSpace(argv[0]) == "" {
		return res
	}
	env := buildFussCommandEnv(os.Environ(), rt.evidence(), node.I, "convergence")
	if path := vars["FUSS_HISTORY_PATH"]; path != "" {
		env = setEnvVar(env, "FUSS_HISTORY_PATH", path)
	}
	stdout, exit, started, overflow := runConvergenceProbe(ctx, y.anchorArgv(argv), env, remain)
	if overflow {
		return res
	}
	if !started || exit != 0 {
		res.Bytes = len(stdout)
		return res
	}
	if !y.cfg.Check.Convergence.AllowEmpty && len(bytes.TrimSpace([]byte(stdout))) == 0 {
		return res
	}
	norm := normalizeDigest(stdout, y.cfg.Check.Convergence.Normalize)
	res.Bytes = len(norm)
	sum := sha256.Sum256([]byte(norm))
	res.OK = true
	res.SHA256 = hex.EncodeToString(sum[:])
	return res
}

func (y *YAMLAdapter) convergenceVars(t *BaseTrial, rt *topologyRuntime, node TopologyNode) map[string]string {
	vars := y.vars(t, "")
	if rt != nil {
		for k, v := range clientTrialVars(rt) {
			vars[k] = v
		}
	}
	id := node.ID
	if id == "" {
		id = nodeName(node.I)
	}
	vars["i"] = fmt.Sprintf("%d", node.I)
	vars["id"] = id
	vars["role"] = node.Role
	vars["data_dir"] = node.DataDir
	if node.ClientAddr != "" {
		vars["addr"] = node.ClientAddr
	} else if node.PeerAddr != "" {
		vars["addr"] = node.PeerAddr
	}
	if t != nil {
		if path, _ := t.Data()["convergence_history_path"].(string); path != "" {
			vars["FUSS_HISTORY_PATH"] = path
		}
	}
	return vars
}

// writeConvergenceHistory writes StatusOK and StatusInfo ops as NDJSON for
// convergence probes. The caller must invoke cleanup on every exit path.
func writeConvergenceHistory(t *BaseTrial) (string, func(), error) {
	noop := func() {}
	if t == nil {
		return "", noop, nil
	}
	dir := t.Dir()
	if dir == "" {
		dir = os.TempDir()
	}
	f, err := os.CreateTemp(dir, "fuss-history-*.ndjson")
	if err != nil {
		return "", noop, err
	}
	path := f.Name()
	cleanup := func() {
		_ = f.Close()
		_ = os.Remove(path)
		if t != nil {
			delete(t.Data(), "convergence_history_path")
		}
	}
	var ops []history.OpRecord
	if log, ok := t.Data()["history"].(*history.Log); ok && log != nil {
		for _, op := range log.Snapshot() {
			if op.Status == history.StatusOK || op.Status == history.StatusInfo {
				ops = append(ops, op)
			}
		}
	}
	body, err := history.WriteJSONL(ops)
	if err != nil {
		cleanup()
		return "", noop, err
	}
	if _, err := f.Write(body); err != nil {
		cleanup()
		return "", noop, err
	}
	if err := f.Close(); err != nil {
		cleanup()
		return "", noop, err
	}
	return path, cleanup, nil
}

func runConvergenceProbe(ctx context.Context, argv, env []string, timeout time.Duration) (string, int, bool, bool) {
	if timeout <= 0 {
		timeout = time.Millisecond
	}
	if ctx == nil {
		ctx = context.Background()
	}
	cctx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()
	cmd := trialCommand(cctx, argv[0], argv[1:]...)
	cmd.Env = env
	var stdout capBuffer
	stdout.limit = maxConvergenceProbeBytes + 1
	cmd.Stdout = &stdout
	cmd.Stderr = nil
	if err := cmd.Start(); err != nil {
		return "", -1, false, false
	}
	pid := cmd.Process.Pid
	_ = waitTrialCommand(cmd)
	if cctx.Err() != nil || ctx.Err() != nil {
		_ = kill(cmd)
		_ = waitProcessGroupGone(pid, 2*time.Second)
	}
	exit := -1
	if cmd.ProcessState != nil {
		exit = cmd.ProcessState.ExitCode()
	}
	body := stdout.buf
	overflow := len(body) > maxConvergenceProbeBytes
	if overflow {
		body = body[:maxConvergenceProbeBytes]
	}
	return string(body), exit, true, overflow
}

type capBuffer struct {
	buf   []byte
	limit int
}

func (b *capBuffer) Write(p []byte) (int, error) {
	if b.limit <= 0 {
		b.limit = maxConvergenceProbeBytes + 1
	}
	if len(b.buf) < b.limit {
		need := b.limit - len(b.buf)
		if need > len(p) {
			need = len(p)
		}
		b.buf = append(b.buf, p[:need]...)
	}
	return len(p), nil
}

func (b *capBuffer) String() string { return string(b.buf) }

func normalizeDigest(s, mode string) string {
	switch mode {
	case "none":
		return s
	case "sort_lines":
		lines := strings.Split(strings.ReplaceAll(s, "\r\n", "\n"), "\n")
		sort.Strings(lines)
		return strings.Join(lines, "\n")
	case "sha256":
		sum := sha256.Sum256([]byte(s))
		return hex.EncodeToString(sum[:])
	default:
		return strings.TrimSpace(s)
	}
}

func convergenceTargets(nodes []TopologyNode) []TopologyNode {
	var out []TopologyNode
	for _, n := range nodes {
		if n.Sidecar {
			continue
		}
		out = append(out, n)
	}
	sort.Slice(out, func(i, j int) bool { return out[i].I < out[j].I })
	return out
}

func convergenceSettled(nodes []ConvergenceNode, allowEmpty bool) bool {
	if len(nodes) == 0 {
		return false
	}
	var hash string
	for i, n := range nodes {
		if !n.OK {
			return false
		}
		if !allowEmpty && n.Bytes == 0 {
			return false
		}
		if i == 0 {
			hash = n.SHA256
			continue
		}
		if n.SHA256 != hash {
			return false
		}
	}
	return true
}

func reachableOK(nodes []ConvergenceNode) int {
	n := 0
	for _, node := range nodes {
		if node.OK {
			n++
		}
	}
	return n
}

func agreeingGroups(nodes []ConvergenceNode) int {
	seen := map[string]struct{}{}
	for _, n := range nodes {
		if !n.OK || n.SHA256 == "" {
			continue
		}
		seen[n.SHA256] = struct{}{}
	}
	return len(seen)
}

func allEmpty(nodes []ConvergenceNode) bool {
	if len(nodes) == 0 {
		return true
	}
	for _, n := range nodes {
		if n.Bytes > 0 {
			return false
		}
	}
	return true
}

func convergenceDiffPreview(nodes []ConvergenceNode) string {
	groups := map[string][]string{}
	var order []string
	for _, n := range nodes {
		if !n.OK {
			continue
		}
		key := n.SHA256
		if len(key) > 8 {
			key = key[:8]
		}
		if _, ok := groups[n.SHA256]; !ok {
			order = append(order, n.SHA256)
		}
		groups[n.SHA256] = append(groups[n.SHA256], n.NodeID+" ("+key+")")
	}
	if len(order) < 2 {
		return ""
	}
	left := strings.Join(groups[order[0]], "/")
	right := strings.Join(groups[order[1]], "/")
	return left + " != " + right
}

func convergenceReport(status string, polls int, elapsed time.Duration, nodes []ConvergenceNode, preview string) ConvergenceReport {
	return ConvergenceReport{
		Status:         status,
		Polls:          polls,
		ElapsedMS:      elapsed.Milliseconds(),
		AgreeingGroups: agreeingGroups(nodes),
		Nodes:          append([]ConvergenceNode(nil), nodes...),
		DiffPreview:    preview,
	}
}

func (y *YAMLAdapter) storeConvergence(t *BaseTrial, report ConvergenceReport) {
	if t == nil {
		return
	}
	t.Data()["convergence"] = report
	body, err := json.MarshalIndent(report, "", "  ")
	if err != nil {
		return
	}
	body = append(body, '\n')
	_ = os.WriteFile(filepath.Join(t.Dir(), "convergence.json"), body, 0o644)
}

func readConvergenceFile(dir string) (ConvergenceReport, bool) {
	body, err := os.ReadFile(filepath.Join(dir, "convergence.json"))
	if err != nil {
		return ConvergenceReport{}, false
	}
	var report ConvergenceReport
	if err := json.Unmarshal(body, &report); err != nil {
		return ConvergenceReport{}, false
	}
	return report, true
}

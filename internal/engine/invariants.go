package engine

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
	"time"
)

const (
	// DefaultInvariantsTimeout is the timeout applied to check.kind: invariants
	// when check.timeout is omitted.
	DefaultInvariantsTimeout = 60 * time.Second

	EnvTrialDir        = "FUSS_TRIAL_DIR"
	EnvDataDir         = "FUSS_DATA_DIR"
	EnvFaultEventsPath = "FUSS_FAULT_EVENTS_PATH"
	EnvNodeURLs        = "FUSS_NODE_URLS"
	EnvRoleAddrs       = "FUSS_ROLE_ADDRS"
	EnvSeed            = "FUSS_SEED"
	EnvIsControl       = "FUSS_IS_CONTROL"

	invariantsStderrLimit = 1024
)

// InvariantResult is one parsed JSONL record emitted by a check.kind: invariants
// command. Kind is "always" or "sometimes".
type InvariantResult struct {
	Name   string `json:"name"`
	Kind   string `json:"kind"`
	Passed bool   `json:"passed"`
	Detail string `json:"detail,omitempty"`
}

type rawInvariantLine struct {
	Name   string `json:"name"`
	Kind   string `json:"kind"`
	Passed *bool  `json:"passed"`
	Detail string `json:"detail"`
}

func validateInvariantsCheck(path string, c *yamlCheck) error {
	if c == nil {
		return nil
	}
	switch c.Kind {
	case "":
		if c.Command.fromSeq {
			return fmt.Errorf("target-config %s: check.command as a list requires check.kind: invariants", path)
		}
		if strings.TrimSpace(c.Timeout) != "" || c.Timeout != "" {
			return fmt.Errorf("target-config %s: check.timeout requires check.kind: invariants", path)
		}
		if len(c.Env) > 0 {
			return fmt.Errorf("target-config %s: check.env requires check.kind: invariants", path)
		}
		return nil
	case "invariants":
	default:
		return fmt.Errorf("target-config %s: check.kind %q is not supported (want \"invariants\")", path, c.Kind)
	}
	if len(c.Command.Command) == 0 || strings.TrimSpace(c.Command.Command[0]) == "" {
		return fmt.Errorf("target-config %s: check.kind invariants requires a non-empty check.command", path)
	}
	if c.Command.As != "" || c.Command.Contains != "" {
		return fmt.Errorf("target-config %s: check.kind invariants does not accept command.as or command.contains", path)
	}
	if c.ForEach != "" || c.HTTP != (yamlHTTP{}) || c.MissVerdict != "" ||
		c.FileCount != (yamlFileCount{}) || c.RecordCount != (yamlRecCount{}) ||
		len(c.Rules) > 0 || c.Porcupine != nil || c.Set != nil || c.Eventually != nil {
		return fmt.Errorf("target-config %s: check.kind invariants cannot be combined with for_each, http, miss_verdict, file_count, record_count, rules, porcupine, set, or eventually_available", path)
	}
	if raw := strings.TrimSpace(c.Timeout); raw != "" {
		d, err := time.ParseDuration(raw)
		if err != nil || d <= 0 {
			return fmt.Errorf("target-config %s: check.timeout %q must be a positive duration", path, c.Timeout)
		}
		c.timeout = d
	} else if c.Timeout != "" {
		return fmt.Errorf("target-config %s: check.timeout is empty", path)
	} else {
		c.timeout = DefaultInvariantsTimeout
	}
	for k := range c.Env {
		if strings.TrimSpace(k) == "" || strings.Contains(k, "=") {
			return fmt.Errorf("target-config %s: check.env key %q is invalid", path, k)
		}
	}
	return nil
}

// parseInvariantsJSONL strictly parses newline-delimited invariant JSON objects.
// Blank lines are ignored. Any malformed line, unknown field, empty name,
// invalid kind, missing boolean passed, duplicate name, or zero records fails.
func parseInvariantsJSONL(stdout string) ([]InvariantResult, error) {
	lines := strings.Split(stdout, "\n")
	seen := make(map[string]struct{})
	var out []InvariantResult
	for i, rawLine := range lines {
		line := strings.TrimSpace(rawLine)
		if line == "" {
			continue
		}
		lineNo := i + 1
		var rec rawInvariantLine
		dec := json.NewDecoder(strings.NewReader(line))
		dec.DisallowUnknownFields()
		if err := dec.Decode(&rec); err != nil {
			return nil, fmt.Errorf("line %d: %w", lineNo, err)
		}
		var trailing any
		if err := dec.Decode(&trailing); err != io.EOF {
			return nil, fmt.Errorf("line %d: trailing data after JSON object", lineNo)
		}
		name := strings.TrimSpace(rec.Name)
		if name == "" {
			return nil, fmt.Errorf("line %d: name is required", lineNo)
		}
		if rec.Kind != "always" && rec.Kind != "sometimes" {
			return nil, fmt.Errorf("line %d (%s): kind %q must be \"always\" or \"sometimes\"", lineNo, name, rec.Kind)
		}
		if rec.Passed == nil {
			return nil, fmt.Errorf("line %d (%s): boolean field \"passed\" is required", lineNo, name)
		}
		if _, dup := seen[name]; dup {
			return nil, fmt.Errorf("line %d: duplicate invariant name %q", lineNo, name)
		}
		seen[name] = struct{}{}
		out = append(out, InvariantResult{
			Name:   name,
			Kind:   rec.Kind,
			Passed: *rec.Passed,
			Detail: strings.TrimSpace(rec.Detail),
		})
	}
	if len(out) == 0 {
		return nil, errInvariantsEmpty
	}
	return out, nil
}

var errInvariantsEmpty = errors.New("no invariant records emitted")

func (y *YAMLAdapter) checkInvariants(t *BaseTrial, phase string) CheckResult {
	if t == nil {
		return CheckResult{Verdict: "UNKNOWN", Reason: "invariants_no_trial", Evidence: 1}
	}
	if err := t.Context().Err(); err != nil {
		return CheckResult{
			Verdict:  "UNKNOWN",
			Reason:   "invariants_canceled",
			Evidence: 1,
			Problems: []error{fmt.Errorf("invariants: %w", err)},
		}
	}

	// Flush nemesis_events.json to disk before running the invariants checker so
	// scripts can inspect exact fault timestamps via FUSS_FAULT_EVENTS_PATH.
	faultEventsPath := filepath.Join(t.Dir(), "nemesis_events.json")
	if err := writeNemesisEvents(t.Dir(), trialNemesisEvents(t)); err != nil {
		return CheckResult{
			Verdict:  "UNKNOWN",
			Reason:   "invariants_events_write",
			Evidence: 1,
			Problems: []error{fmt.Errorf("invariants: write nemesis_events.json: %w", err)},
		}
	}

	rt, _ := t.Data()["topology"].(*topologyRuntime)
	vars := y.vars(t, "")
	if rt != nil {
		for k, v := range clientTrialVars(rt) {
			vars[k] = v
		}
		if len(rt.Nodes) > 0 {
			for _, n := range rt.Nodes {
				if n != nil && !n.Sidecar && n.DataDir != "" {
					vars["data_dir"] = n.DataDir
					break
				}
			}
			if vars["data_dir"] == "" && rt.Nodes[0] != nil && rt.Nodes[0].DataDir != "" {
				vars["data_dir"] = rt.Nodes[0].DataDir
			}
		}
	}
	args := y.expandSlice(y.cfg.Check.Command.Command, vars)
	if len(args) == 0 || strings.TrimSpace(args[0]) == "" {
		return CheckResult{
			Verdict:  "UNKNOWN",
			Reason:   "invariants_exec_error",
			Evidence: 1,
			Problems: []error{fmt.Errorf("invariants: empty command after template expansion")},
		}
	}

	timeout := y.cfg.Check.timeout
	if timeout <= 0 {
		timeout = DefaultInvariantsTimeout
	}
	cmdCtx, cancel := context.WithTimeout(t.Context(), timeout)
	defer cancel()

	cmd := y.trialCommand(cmdCtx, args[0], args[1:]...)
	cmd.Env = y.invariantsEnv(t, rt, vars, phase, faultEventsPath)
	var stdout, stderr bytes.Buffer
	cmd.Stdout = &stdout
	cmd.Stderr = &stderr

	err := cmd.Start()
	if err == nil {
		err = waitTrialCommand(cmd)
	}
	errTail := trimBoundedText(stderr.String(), invariantsStderrLimit)

	if errors.Is(cmdCtx.Err(), context.DeadlineExceeded) {
		msg := fmt.Sprintf("invariants: command timed out after %v", timeout)
		if errTail != "" {
			msg += ": " + errTail
		}
		return invariantsInconclusive("invariants_timeout", msg, errTail, t)
	}
	if t.Context().Err() != nil {
		msg := fmt.Sprintf("invariants: canceled: %v", t.Context().Err())
		return invariantsInconclusive("invariants_canceled", msg, errTail, t)
	}
	if err != nil {
		msg := fmt.Sprintf("invariants: command failed: %v", err)
		if errTail != "" {
			msg += ": " + errTail
		}
		return invariantsInconclusive("invariants_exec_error", msg, errTail, t)
	}

	results, parseErr := parseInvariantsJSONL(stdout.String())
	if parseErr != nil {
		reason := "invariants_invalid_jsonl"
		if errors.Is(parseErr, errInvariantsEmpty) {
			reason = "invariants_empty"
		}
		msg := fmt.Sprintf("invariants: invalid output: %v", parseErr)
		if errTail != "" {
			msg += " (stderr: " + errTail + ")"
		}
		return invariantsInconclusive(reason, msg, errTail, t)
	}

	outcomes := make([]PropertyOutcome, 0, len(results))
	var failedAlways []InvariantResult
	var unmetSometimes []InvariantResult
	for _, r := range results {
		outcomes = append(outcomes, PropertyOutcome{
			Name: r.Name,
			Kind: r.Kind,
			Hit:  r.Passed,
			Note: r.Detail,
		})
		if r.Kind == "always" && !r.Passed {
			failedAlways = append(failedAlways, r)
		}
		if r.Kind == "sometimes" && !r.Passed {
			unmetSometimes = append(unmetSometimes, r)
		}
	}

	t.Data()["invariants"] = results
	t.Data()["invariant_properties"] = outcomes
	vals := map[string]any{"invariants": results}
	if errTail != "" {
		vals["stderr"] = errTail
	}
	t.Data()["check_vals"] = vals

	if len(failedAlways) == 0 {
		return CheckResult{Verdict: "PASS", Evidence: 1}
	}

	problems := make([]error, 0, len(failedAlways))
	var b strings.Builder
	for _, f := range failedAlways {
		if f.Detail != "" {
			problems = append(problems, fmt.Errorf("%s: %s", f.Name, f.Detail))
			fmt.Fprintf(&b, "FAIL invariant %s: %s\n", f.Name, f.Detail)
		} else {
			problems = append(problems, fmt.Errorf("%s failed", f.Name))
			fmt.Fprintf(&b, "FAIL invariant %s\n", f.Name)
		}
	}
	for _, u := range unmetSometimes {
		if u.Detail != "" {
			fmt.Fprintf(&b, "UNOBSERVED sometimes %s: %s\n", u.Name, u.Detail)
		} else {
			fmt.Fprintf(&b, "UNOBSERVED sometimes %s\n", u.Name)
		}
	}
	if events := trialNemesisEvents(t); len(events) > 0 {
		formatNemesisSummary(&b, events)
	}
	return CheckResult{
		Verdict:  "FAIL",
		Reason:   failedAlways[0].Name,
		Evidence: 1,
		Problems: problems,
		Summary:  b.String(),
	}
}

func invariantsInconclusive(reason, msg, errTail string, t *BaseTrial) CheckResult {
	vals := map[string]any{"error": msg}
	if errTail != "" {
		vals["stderr"] = errTail
	}
	if t != nil {
		t.Data()["check_vals"] = vals
	}
	return CheckResult{
		Verdict:  "UNKNOWN",
		Reason:   reason,
		Evidence: 1,
		Problems: []error{errors.New(msg)},
		Summary:  msg + "\n",
	}
}

func (y *YAMLAdapter) invariantsEnv(t *BaseTrial, rt *topologyRuntime, vars map[string]string, phase, faultEventsPath string) []string {
	env := append([]string(nil), os.Environ()...)
	setEnvMap := func(m map[string]string) {
		if len(m) == 0 {
			return
		}
		keys := make([]string, 0, len(m))
		for k := range m {
			keys = append(keys, k)
		}
		sort.Strings(keys)
		for _, k := range keys {
			env = setEnvVar(env, k, expandTemplates(m[k], vars))
		}
	}
	setEnvMap(y.cfg.Env)
	setEnvMap(y.cfg.Check.Env)

	isControl := "0"
	if phase == "control" {
		isControl = "1"
	}
	env = setEnvVar(env, EnvTrialDir, t.Dir())
	env = setEnvVar(env, EnvDataDir, invariantsDataDir(t, rt))
	env = setEnvVar(env, EnvFaultEventsPath, faultEventsPath)
	env = setEnvVar(env, EnvNodeURLs, invariantsNodeURLs(t, rt))
	if roleAddrs := invariantsRoleAddrs(rt); roleAddrs != "" {
		env = setEnvVar(env, EnvRoleAddrs, roleAddrs)
	}
	env = setEnvVar(env, EnvSeed, strconv.FormatInt(t.Seed(), 10))
	env = setEnvVar(env, EnvIsControl, isControl)
	return env
}

func setEnvVar(env []string, key, val string) []string {
	prefix := key + "="
	entry := prefix + val
	for i, existing := range env {
		if strings.HasPrefix(existing, prefix) {
			env[i] = entry
			return env
		}
	}
	return append(env, entry)
}

func invariantsDataDir(t *BaseTrial, rt *topologyRuntime) string {
	if rt != nil {
		if nodes := rt.evidence(); len(nodes) > 0 {
			dirs := make([]string, 0, len(nodes))
			for _, n := range nodes {
				if !n.Sidecar && n.DataDir != "" {
					dirs = append(dirs, n.DataDir)
				}
			}
			if len(dirs) > 0 {
				return strings.Join(dirs, ",")
			}
		}
	}
	if t != nil {
		return t.Home()
	}
	return ""
}

func invariantsNodeURLs(t *BaseTrial, rt *topologyRuntime) string {
	if rt != nil {
		if nodes := rt.evidence(); len(nodes) > 0 {
			urls := make([]string, 0, len(nodes))
			for _, n := range nodes {
				if n.Sidecar {
					continue
				}
				addr := topologyNodeEffectiveAddr(n)
				if addr == "" {
					continue
				}
				urls = append(urls, ensureHTTPURL(addr))
			}
			if len(urls) > 0 {
				return strings.Join(urls, ",")
			}
		}
	}
	if t != nil {
		if addr, ok := t.Data()["addr"].(string); ok && strings.TrimSpace(addr) != "" {
			return ensureHTTPURL(strings.TrimSpace(addr))
		}
	}
	return ""
}

// invariantsRoleAddrs returns a deterministic comma-separated list of
// "<id>=<addr>" entries in topology declaration order (including sidecars).
func invariantsRoleAddrs(rt *topologyRuntime) string {
	if rt == nil {
		return ""
	}
	nodes := rt.evidence()
	if len(nodes) == 0 {
		return ""
	}
	parts := make([]string, 0, len(nodes))
	for _, n := range nodes {
		id := n.ID
		if id == "" {
			id = nodeName(n.I)
		}
		addr := topologyNodeEffectiveAddr(n)
		if addr == "" {
			continue
		}
		parts = append(parts, id+"="+addr)
	}
	return strings.Join(parts, ",")
}

func topologyNodeEffectiveAddr(n TopologyNode) string {
	addr := n.ClientProxyAddr
	if addr == "" {
		addr = n.ClientAddr
	}
	if addr == "" && n.Port > 0 {
		addr = "127.0.0.1:" + strconv.Itoa(n.Port)
	}
	return addr
}

func ensureHTTPURL(addr string) string {
	if strings.HasPrefix(addr, "http://") || strings.HasPrefix(addr, "https://") {
		return addr
	}
	return "http://" + addr
}

func trimBoundedText(s string, maxBytes int) string {
	s = strings.TrimSpace(s)
	if len(s) <= maxBytes {
		return s
	}
	return strings.TrimSpace(s[:maxBytes]) + "..."
}

func writeInvariantsFile(dir string, inv []InvariantResult) error {
	if len(inv) == 0 {
		return nil
	}
	body, err := json.MarshalIndent(inv, "", "  ")
	if err != nil {
		return err
	}
	body = append(body, '\n')
	return os.WriteFile(filepath.Join(dir, "invariants.json"), body, 0o644)
}

func loadInvariantsFile(dir string) ([]InvariantResult, error) {
	body, err := os.ReadFile(filepath.Join(dir, "invariants.json"))
	if err != nil {
		if os.IsNotExist(err) {
			return nil, nil
		}
		return nil, fmt.Errorf("invariants.json: %w", err)
	}
	var out []InvariantResult
	if err := json.Unmarshal(body, &out); err != nil {
		return nil, fmt.Errorf("invariants.json: %w", err)
	}
	return out, nil
}

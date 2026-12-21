package engine

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

func TestConvergenceValidation(t *testing.T) {
	head := `
name: conv-load
topology:
  nodes: 3
  start: ["/bin/sh", "-c", "sleep 1"]
`
	if _, err := LoadYAMLTarget(writeYAML(t, head+"check:\n  convergence:\n    timeout: 1s\n")); err == nil || !strings.Contains(err.Error(), "cmd is required") {
		t.Fatalf("missing cmd: %v", err)
	}
	if _, err := LoadYAMLTarget(writeYAML(t, head+"check:\n  convergence:\n    cmd: [\"/bin/cat\", \"${data_dir}/digest\"]\n")); err == nil || !strings.Contains(err.Error(), "timeout") {
		t.Fatalf("missing timeout: %v", err)
	}
	a, err := LoadYAMLTarget(writeYAML(t, head+`
check:
  convergence:
    cmd: ["/bin/cat", "${data_dir}/digest"]
    timeout: 1s
`))
	if err != nil {
		t.Fatal(err)
	}
	c := a.cfg.Check.Convergence
	if c == nil || c.Normalize != "trim" || c.OnTimeout != "inconclusive" || c.settle != 2 || c.poll != 500*time.Millisecond {
		t.Fatalf("defaults %+v", c)
	}
	if a.cfg.Check.Kind != "" {
		t.Fatalf("kind %q", a.cfg.Check.Kind)
	}
}

func TestConvergenceNormalizeAndEmptyGuard(t *testing.T) {
	if got := normalizeDigest("  a\n", "trim"); got != "a" {
		t.Fatalf("trim %q", got)
	}
	if got := normalizeDigest("b\na\n", "sort_lines"); got != "a\nb\n" && got != "\na\nb" {
		// sort puts empty line first when the input ends with newline
		if got != "\na\nb" && got != "a\nb\n" {
			t.Fatalf("sort_lines %q", got)
		}
	}
	nodes := []ConvergenceNode{
		{NodeID: "node_0", OK: false, Bytes: 0},
		{NodeID: "node_1", OK: false, Bytes: 0},
		{NodeID: "node_2", OK: false, Bytes: 0},
	}
	if convergenceSettled(nodes, false) {
		t.Fatal("empty stdout must not settle when allow_empty is false")
	}
}

func TestConvergencePlantedDivergenceAndPass(t *testing.T) {
	t.Run("diverged", func(t *testing.T) {
		result := runConvergenceTrial(t, digestStart(true), "1s", 11)
		if result.verdict != verdictReplicaDivergence {
			t.Fatalf("verdict %s reason %s problems %v conv %+v", result.verdict, result.reason, result.problems, result.convergence)
		}
		if result.convergence == nil || result.convergence.AgreeingGroups < 2 {
			t.Fatalf("convergence %+v", result.convergence)
		}
		if ClassifyTrial(factsFromResult(result)) != ClassCorrectnessFail {
			t.Fatalf("class %v", ClassifyTrial(factsFromResult(result)))
		}
	})
	t.Run("pass", func(t *testing.T) {
		result := runConvergenceTrial(t, digestStart(false), "1s", 12)
		if result.verdict != "PASS" {
			t.Fatalf("verdict %s reason %s problems %v conv %+v", result.verdict, result.reason, result.problems, result.convergence)
		}
		if result.convergence == nil || result.convergence.Status != "converged" {
			t.Fatalf("convergence %+v", result.convergence)
		}
	})
	t.Run("catch up", func(t *testing.T) {
		start := `
  start: ["/bin/sh", "-c", "if [ \"${i}\" = 2 ]; then printf 'stale\\n' > \"${data_dir}/digest\"; (sleep 0.2; printf 'good\\n' > \"${data_dir}/digest\") & else printf 'good\\n' > \"${data_dir}/digest\"; fi; printf 'up\\n' > \"${data_dir}/ready\"; exec sleep 30"]
`
		result := runConvergenceTrial(t, start, "2s", 13)
		if result.verdict != "PASS" {
			t.Fatalf("verdict %s reason %s problems %v conv %+v", result.verdict, result.reason, result.problems, result.convergence)
		}
	})
}

func TestConvergenceTimeoutClassification(t *testing.T) {
	start := `
  start: ["/bin/sh", "-c", "printf 'good\\n' > \"${data_dir}/digest\"; printf 'up\\n' > \"${data_dir}/ready\"; exec sleep 30"]
`
	body := convergenceYAML(start, `
    cmd: ["/bin/sh", "-c", "sleep 2"]
    timeout: 200ms
    poll_interval: 50ms
    settle_reads: 1
`)
	result := runConvergenceBody(t, body, 14)
	if result.verdict != verdictConvergenceTimeout || result.reason != "convergence_timeout" {
		t.Fatalf("verdict %s reason %s problems %v", result.verdict, result.reason, result.problems)
	}
	if ClassifyTrial(factsFromResult(result)) != ClassInconclusive {
		t.Fatalf("default timeout class %v", ClassifyTrial(factsFromResult(result)))
	}

	failBody := convergenceYAML(start, `
    cmd: ["/bin/sh", "-c", "sleep 2"]
    timeout: 200ms
    poll_interval: 50ms
    settle_reads: 1
    on_timeout: fail
`)
	fail := runConvergenceBody(t, failBody, 15)
	if fail.verdict != verdictConvergenceTimeout || fail.reason != "convergence_timeout_fail" {
		t.Fatalf("fail verdict %s reason %s", fail.verdict, fail.reason)
	}
	if ClassifyTrial(factsFromResult(fail)) != ClassCorrectnessFail {
		t.Fatalf("fail class %v", ClassifyTrial(factsFromResult(fail)))
	}
}

func TestConvergenceEmptyStdoutIsNotPass(t *testing.T) {
	start := `
  start: ["/bin/sh", "-c", "printf 'up\\n' > \"${data_dir}/ready\"; exec sleep 30"]
`
	body := convergenceYAML(start, `
    cmd: ["/bin/sh", "-c", "exit 0"]
    timeout: 200ms
    poll_interval: 50ms
    settle_reads: 1
`)
	result := runConvergenceBody(t, body, 16)
	if result.verdict == "PASS" {
		t.Fatalf("empty stdout must not pass: %+v", result.convergence)
	}
	if result.verdict != verdictConvergenceTimeout {
		t.Fatalf("verdict %s reason %s", result.verdict, result.reason)
	}
}

func TestConvergenceCLIExitCodesAndReplay(t *testing.T) {
	body := convergenceYAML(digestStart(true), `
    cmd: ["/bin/cat", "${data_dir}/digest"]
    timeout: 400ms
    poll_interval: 50ms
    settle_reads: 1
`)
	scenario := writeYAML(t, body)
	saved := filepath.Join(t.TempDir(), "saved")
	code, stdout, stderr := callCLI(t, "-target-config", scenario, "-seed", "21", "-n", "1", "-json", "-save-bundle", saved)
	if code != 1 {
		t.Fatalf("live exit %d stderr %s stdout %s", code, stderr, stdout)
	}
	var trial map[string]any
	for _, line := range strings.Split(strings.TrimSpace(stdout), "\n") {
		var obj map[string]any
		if err := json.Unmarshal([]byte(line), &obj); err != nil {
			t.Fatal(err)
		}
		if obj["type"] == "trial" {
			trial = obj
		}
	}
	if trial == nil || trial["verdict"] != verdictReplicaDivergence {
		t.Fatalf("trial %#v", trial)
	}
	if _, ok := trial["acks"]; ok {
		t.Fatalf("acks must stay under evidence: %#v", trial)
	}
	ev, _ := trial["evidence"].(map[string]any)
	if ev == nil {
		t.Fatalf("missing evidence")
	}
	if _, ok := ev["acks"]; !ok {
		t.Fatalf("evidence missing acks: %#v", ev)
	}
	if _, err := os.Stat(filepath.Join(saved, "convergence.json")); err != nil {
		t.Fatal(err)
	}

	code, stdout, stderr = callCLI(t, "-replay-bundle", saved, "-json")
	if code != 0 {
		t.Fatalf("replay exit %d stderr %s stdout %s", code, stdout, stderr)
	}
	code, stdout, stderr = callCLI(t, "-replay-bundle", saved, "-repeat", "3", "-json")
	if code != 0 {
		t.Fatalf("repeat replay exit %d stderr %s stdout %s", code, stdout, stderr)
	}
	sum := repeatSummary(t, stdout)
	if sum["repro_hits"] != float64(3) || sum["repro_attempts"] != float64(3) || sum["repro_rate"] != "3/3" {
		t.Fatalf("repeat summary %+v", sum)
	}
	want, err := loadReplayBundle(saved)
	if err != nil {
		t.Fatal(err)
	}
	if want.Verdict != verdictReplicaDivergence {
		t.Fatalf("saved verdict %s", want.Verdict)
	}
	if err := replayMatches(want, replayFacts{Verdict: verdictConvergenceTimeout, CheckReason: convergenceTimeoutReason, HasNemesis: true}, false); err == nil {
		t.Fatal("CONVERGENCE TIMEOUT must not match a saved REPLICA DIVERGENCE bundle")
	}
	if err := replayMatches(want, replayFacts{Verdict: verdictReplicaDivergence, CheckReason: want.CheckReason, HasNemesis: true, HasConvergence: true, Convergence: ConvergenceReport{AgreeingGroups: 1}}, false); err == nil {
		t.Fatal("agreeing_groups < 2 must not match a saved REPLICA DIVERGENCE bundle")
	}

	timeoutScenario := writeYAML(t, convergenceYAML(`
  start: ["/bin/sh", "-c", "printf 'good\\n' > \"${data_dir}/digest\"; printf 'up\\n' > \"${data_dir}/ready\"; exec sleep 30"]
`, `
    cmd: ["/bin/sh", "-c", "sleep 2"]
    timeout: 200ms
    poll_interval: 50ms
    settle_reads: 1
`))
	code, _, stderr = callCLI(t, "-target-config", timeoutScenario, "-seed", "22", "-n", "1")
	if code != 1 {
		t.Fatalf("timeout default exit %d stderr %s", code, stderr)
	}
	code, _, stderr = callCLI(t, "-target-config", timeoutScenario, "-seed", "22", "-n", "1", "-strict-exit")
	if code != 4 {
		t.Fatalf("timeout strict exit %d stderr %s", code, stderr)
	}
	failScenario := writeYAML(t, convergenceYAML(`
  start: ["/bin/sh", "-c", "printf 'good\\n' > \"${data_dir}/digest\"; printf 'up\\n' > \"${data_dir}/ready\"; exec sleep 30"]
`, `
    cmd: ["/bin/sh", "-c", "sleep 2"]
    timeout: 200ms
    poll_interval: 50ms
    settle_reads: 1
    on_timeout: fail
`))
	code, _, stderr = callCLI(t, "-target-config", failScenario, "-seed", "23", "-n", "1", "-strict-exit")
	if code != 1 {
		t.Fatalf("timeout fail strict exit %d stderr %s", code, stderr)
	}
}

func TestConvergenceCancelledContext(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	_, exit, started, _ := runConvergenceProbe(ctx, []string{"/bin/sh", "-c", "sleep 2"}, os.Environ(), time.Second)
	if started && exit == 0 {
		t.Fatalf("cancelled probe exit %d", exit)
	}
}

func TestConvergenceSHA256EmptyStdoutIsNotPass(t *testing.T) {
	start := `
  start: ["/bin/sh", "-c", "printf 'up\\n' > \"${data_dir}/ready\"; exec sleep 30"]
`
	body := convergenceYAML(start, `
    cmd: ["/bin/sh", "-c", "exit 0"]
    timeout: 200ms
    poll_interval: 50ms
    settle_reads: 1
    normalize: sha256
`)
	result := runConvergenceBody(t, body, 31)
	if result.verdict == "PASS" {
		t.Fatalf("sha256 empty stdout must not pass: %+v", result.convergence)
	}
	if result.verdict != verdictConvergenceTimeout {
		t.Fatalf("verdict %s reason %s conv %+v", result.verdict, result.reason, result.convergence)
	}
	if result.convergence != nil && result.convergence.Status == "converged" {
		t.Fatalf("sha256 empty stdout converged: %+v", result.convergence)
	}
}

func TestConvergenceUnknownPlaceholderRejected(t *testing.T) {
	scenario := writeYAML(t, `
name: conv-foo
binary:
  default: sh
topology:
  nodes: 3
  start: ["/bin/sh", "-c", "sleep 1"]
check:
  convergence:
    cmd: ["/bin/echo", "${FOO}"]
    timeout: 1s
`)
	if _, err := LoadYAMLTarget(scenario); err == nil || !strings.Contains(err.Error(), "${FOO}") {
		t.Fatalf("load error %v", err)
	}
	code, stdout, stderr := callCLI(t, "-target-config", scenario, "-json")
	if code != 2 {
		t.Fatalf("exit %d stderr %s stdout %s", code, stderr, stdout)
	}
	if stdout != "" {
		t.Fatalf("stdout must stay empty: %q", stdout)
	}
}

func TestConvergenceKeepsLastDivergedPoll(t *testing.T) {
	diverged := []ConvergenceNode{
		{NodeID: "node_0", OK: true, SHA256: "aaa", Bytes: 1},
		{NodeID: "node_1", OK: true, SHA256: "aaa", Bytes: 1},
		{NodeID: "node_2", OK: true, SHA256: "bbb", Bytes: 1},
	}
	failed := []ConvergenceNode{
		{NodeID: "node_0", OK: false},
		{NodeID: "node_1", OK: false},
		{NodeID: "node_2", OK: false},
	}
	c := &yamlConvergence{AllowEmpty: false}
	c.OnTimeout = "inconclusive"
	got := (&YAMLAdapter{}).finishConvergenceDeadline(nil, c, 3, time.Now(), failed, diverged, nil)
	if got.Verdict != verdictReplicaDivergence {
		t.Fatalf("verdict %s reason %s", got.Verdict, got.Reason)
	}
	if ClassifyTrial(TrialFacts{Verdict: got.Verdict, Reason: got.Reason}) != ClassCorrectnessFail {
		t.Fatalf("class %v", ClassifyTrial(TrialFacts{Verdict: got.Verdict, Reason: got.Reason}))
	}
	agreed := []ConvergenceNode{
		{NodeID: "node_0", OK: true, SHA256: "aaa", Bytes: 1},
		{NodeID: "node_1", OK: true, SHA256: "aaa", Bytes: 1},
		{NodeID: "node_2", OK: true, SHA256: "aaa", Bytes: 1},
	}
	timeout := (&YAMLAdapter{}).finishConvergenceDeadline(nil, c, 3, time.Now(), agreed, nil, nil)
	if timeout.Verdict != verdictConvergenceTimeout {
		t.Fatalf("agreed incomplete settle verdict %s", timeout.Verdict)
	}
}

func TestConvergenceProbeRejectsOversizeStdout(t *testing.T) {
	dir := t.TempDir()
	left := filepath.Join(dir, "left")
	right := filepath.Join(dir, "right")
	prefix := bytes.Repeat([]byte("a"), maxConvergenceProbeBytes)
	if err := os.WriteFile(left, append(append([]byte{}, prefix...), 'x'), 0o644); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(right, append(append([]byte{}, prefix...), 'y'), 0o644); err != nil {
		t.Fatal(err)
	}
	_, _, started, overflow := runConvergenceProbe(context.Background(), []string{"/bin/cat", left}, os.Environ(), 2*time.Second)
	if !started || !overflow {
		t.Fatalf("left started=%v overflow=%v", started, overflow)
	}
	_, _, started, overflow = runConvergenceProbe(context.Background(), []string{"/bin/cat", right}, os.Environ(), 2*time.Second)
	if !started || !overflow {
		t.Fatalf("right started=%v overflow=%v", started, overflow)
	}
	nodes := []ConvergenceNode{
		{NodeID: "node_0", OK: false},
		{NodeID: "node_1", OK: false},
	}
	if convergenceSettled(nodes, false) {
		t.Fatal("oversize probes must not settle as converged")
	}
}

func TestConvergenceUnknownMergeRules(t *testing.T) {
	unknown := CheckResult{Verdict: "UNKNOWN", Reason: "nodes_not_ready"}
	if got := mergeConvergence(unknown, CheckResult{Verdict: "PASS"}); got.Verdict != "UNKNOWN" {
		t.Fatalf("PASS must not upgrade UNKNOWN: %+v", got)
	}
	if got := mergeConvergence(unknown, CheckResult{Verdict: verdictReplicaDivergence, Reason: "replica_divergence"}); got.Verdict != verdictReplicaDivergence {
		t.Fatalf("divergence must override UNKNOWN: %+v", got)
	}
	if got := mergeConvergence(unknown, CheckResult{Verdict: verdictConvergenceTimeout, Reason: convergenceTimeoutFail}); got.Verdict != verdictConvergenceTimeout {
		t.Fatalf("fail timeout must override UNKNOWN: %+v", got)
	}
	if got := mergeConvergence(unknown, CheckResult{Verdict: verdictConvergenceTimeout, Reason: convergenceTimeoutReason}); got.Verdict != "UNKNOWN" {
		t.Fatalf("inconclusive timeout must keep UNKNOWN: %+v", got)
	}
}

func TestConvergenceEarlyUnknownIsolate(t *testing.T) {
	t.Run("mismatch", func(t *testing.T) {
		result := runConvergenceBody(t, isolateConvergenceYAML(true), 41)
		if result.verdict != verdictReplicaDivergence {
			t.Fatalf("verdict %s reason %s problems %v conv %+v", result.verdict, result.reason, result.problems, result.convergence)
		}
		if ClassifyTrial(factsFromResult(result)) != ClassCorrectnessFail {
			t.Fatalf("class %v", ClassifyTrial(factsFromResult(result)))
		}
	})
	t.Run("match", func(t *testing.T) {
		result := runConvergenceBody(t, isolateConvergenceYAML(false), 42)
		if result.verdict == "PASS" {
			t.Fatalf("matching digests must not upgrade isolate UNKNOWN: %+v", result.convergence)
		}
		if result.verdict != "UNKNOWN" {
			t.Fatalf("verdict %s reason %s problems %v conv %+v", result.verdict, result.reason, result.problems, result.convergence)
		}
		if result.convergence == nil || result.convergence.Status != "converged" {
			t.Fatalf("convergence telemetry %+v", result.convergence)
		}
	})
}

func isolateConvergenceYAML(diverge bool) string {
	node2 := `printf 'good\\n' > \"${data_dir}/digest\"`
	if diverge {
		node2 = `printf 'stale\\n' > \"${data_dir}/digest\"`
	}
	return fmt.Sprintf(`
name: conv-isolate
binary:
  default: sh
  extra: ["/bin/sh"]
topology:
  nodes: 3
  data_dir: "${dir}/node${i}"
  ports: {base: 0}
  peers:
    port_name: raft
    via_proxy: true
  start: ["/bin/sh", "-c", "if [ \"${i}\" = 2 ]; then %s; else printf 'good\\n' > \"${data_dir}/digest\"; fi; printf 'up\\n' > \"${data_dir}/ready\"; exec sleep 30"]
  ready:
    file: "${data_dir}/ready"
    contains: up
    timeout: 2s
  stop_grace: 50ms
fault:
  isolate: node_0
  after:
    file:
      glob: "${dir}/cut_now"
      contains: NOW
      poll: 10ms
      timeout: 200ms
check:
  rules:
    - else: PASS
  convergence:
    cmd: ["/bin/cat", "${data_dir}/digest"]
    timeout: 400ms
    poll_interval: 50ms
    settle_reads: 1
`, node2)
}

func digestStart(diverge bool) string {
	node2 := `printf 'good\\n' > \"${data_dir}/digest\"`
	if diverge {
		node2 = `printf 'stale\\n' > \"${data_dir}/digest\"`
	}
	return fmt.Sprintf(`
  start: ["/bin/sh", "-c", "if [ \"${i}\" = 2 ]; then %s; else printf 'good\\n' > \"${data_dir}/digest\"; fi; printf 'up\\n' > \"${data_dir}/ready\"; exec sleep 30"]
`, node2)
}

func convergenceYAML(start, conv string) string {
	return fmt.Sprintf(`
name: conv-trial
binary:
  default: sh
  extra: ["/bin/sh"]
topology:
  nodes: 3
  data_dir: "${dir}/node${i}"
  ports: {base: 0}
%s
  ready:
    file: "${data_dir}/ready"
    contains: up
    timeout: 2s
  stop_grace: 50ms
nemesis:
  warmup: 1ms
  duration: 20ms
  interval: 20ms
  quiet_period: 10ms
  actions:
    - type: heal_all
check:
  rules:
    - else: PASS
  convergence:
%s
`, start, conv)
}

func runConvergenceTrial(t *testing.T, start, timeout string, seed int64) *adapterTrialResult {
	t.Helper()
	return runConvergenceBody(t, convergenceYAML(start, fmt.Sprintf(`
    cmd: ["/bin/cat", "${data_dir}/digest"]
    timeout: %s
    poll_interval: 50ms
    settle_reads: 2
`, timeout)), seed)
}

func runConvergenceBody(t *testing.T, body string, seed int64) *adapterTrialResult {
	t.Helper()
	adapter, err := LoadYAMLTarget(writeYAML(t, body))
	if err != nil {
		t.Fatal(err)
	}
	bin, _, err := adapter.ResolveBinary("")
	if err != nil {
		t.Fatal(err)
	}
	result, err := runAdapterTrial(adapter, seed, bin, true)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if result != nil {
			os.RemoveAll(result.dir)
		}
	})
	return result
}

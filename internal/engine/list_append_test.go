package engine

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/kriyanshii/fuss/internal/toytxn"
	"github.com/kriyanshii/fuss/pkg/elle"
)

func TestListAppendLoadValidation(t *testing.T) {
	head := listAppendYAMLHead()
	cases := []struct {
		name string
		body string
		want string
	}{
		{name: "missing endpoint", body: head + "check:\n  list_append:\n    models: [strict-serializable]\n", want: "endpoint is required"},
		{name: "unknown model", body: head + "check:\n  list_append:\n    endpoint: http://127.0.0.1:1/txn\n    models: [linearizable]\n", want: "models"},
		{name: "unknown placeholder", body: head + "check:\n  list_append:\n    endpoint: http://${FOO}/txn\n", want: "FOO"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			path := writeYAML(t, tc.body)
			if _, err := LoadYAMLTarget(path); err == nil || !strings.Contains(err.Error(), tc.want) {
				t.Fatalf("load err %v, want %q", err, tc.want)
			}
			code, stdout, stderr := callCLI(t, "-target-config", path, "-json", "-n=1")
			if code != exitSetup || stdout != "" || stderr == "" {
				t.Fatalf("exit=%d stdout=%q stderr=%q", code, stdout, stderr)
			}
		})
	}
}

func TestPipeOpListAppendRejectsKVCheckersAndMismatchedConcurrency(t *testing.T) {
	head := `name: pipe-list
topology: {nodes: 1}
nemesis: {duration: 1s, interval: 1s, actions: [{type: heal_all}]}
workload:
  driver: pipe_op
  workers: 2
  cmd: ["/bin/true"]
`
	rejects := []struct{ body, want string }{
		{head + "check:\n  list_append: {txns: 4, min_ok_txns: 0}\n  porcupine: true\n", "porcupine"},
		{head + "check:\n  list_append: {txns: 4, min_ok_txns: 0}\n  set: {}\n", "pipe_op"},
		{head + "check:\n  list_append: {txns: 4, min_ok_txns: 0, concurrency: 8}\n", "workload.workers"},
	}
	for _, tc := range rejects {
		if _, err := LoadYAMLTarget(writeYAML(t, tc.body)); err == nil || !strings.Contains(err.Error(), tc.want) {
			t.Fatalf("load %q err=%v want %q", tc.body, err, tc.want)
		}
	}
	okBody := head + "check:\n  list_append: {txns: 4, min_ok_txns: 0, concurrency: 2}\n"
	if _, err := LoadYAMLTarget(writeYAML(t, okBody)); err != nil {
		t.Fatalf("matching concurrency rejected: %v", err)
	}
}

func TestListAppendDefaults(t *testing.T) {
	a, err := LoadYAMLTarget(writeYAML(t, listAppendYAMLHead()+"check:\n  list_append:\n    endpoint: http://127.0.0.1:9/txn\n"))
	if err != nil {
		t.Fatal(err)
	}
	c := a.cfg.Check.ListAppend
	if c.Concurrency != 8 || c.OpsPerTxn != 4 || c.KeyCount != 8 || c.MaxWritesPerKey != 32 || c.Txns != 200 || c.minOkTxns != 10 {
		t.Fatalf("defaults %+v", c)
	}
	if len(c.models) != 1 || c.models[0] != "strict-serializable" {
		t.Fatalf("models %v", c.models)
	}
}

func TestListAppendToytxnModes(t *testing.T) {
	cases := []struct {
		mode    string
		verdict string
		exit    int
	}{
		{mode: toytxn.ModeNone, verdict: "PASS", exit: exitPass},
		{mode: toytxn.ModeWriteSkew, verdict: verdictIsolationViolation, exit: exitFail},
		{mode: toytxn.ModeLongFork, verdict: verdictIsolationViolation, exit: exitFail},
		{mode: toytxn.ModeDirtyRead, verdict: verdictIsolationViolation, exit: exitFail},
		{mode: toytxn.ModeLostUpdate, verdict: verdictIsolationViolation, exit: exitFail},
	}
	for _, tc := range cases {
		t.Run(tc.mode, func(t *testing.T) {
			srv := startToytxn(t, tc.mode)
			result := runListAppendTrial(t, listAppendScenario(srv.URL+"/txn", tc.mode, ""), 1)
			if result.verdict != tc.verdict {
				t.Fatalf("verdict %s want %s problems %v summary %s", result.verdict, tc.verdict, result.problems, result.summary)
			}
			class := ClassifyTrial(factsFromResult(result))
			code := trialExitCode(false, 1, 0, 0, false)
			if tc.verdict == "PASS" {
				code = trialExitCode(false, 0, 0, 0, false)
			} else if class == ClassCorrectnessFail {
				code = trialExitCode(false, 1, 1, 0, false)
			}
			if code != tc.exit {
				t.Fatalf("exit %d want %d class %v", code, tc.exit, class)
			}
			if result.acks < 1 {
				t.Fatalf("acks %d", result.acks)
			}
			if result.listAppend == nil {
				t.Fatal("missing list_append report")
			}
			if _, ok := result.listAppend.json()["valid"]; !ok {
				t.Fatalf("json %+v", result.listAppend.json())
			}
		})
	}
}

func TestListAppendJSONOmitsWhenUnset(t *testing.T) {
	path := writeYAML(t, `
name: no-list-append
binary:
  default: sh
  extra: ["/bin/sh"]
topology:
  nodes: 1
  start: ["/bin/sh", "-c", "printf 'up\\n' > \"${data_dir}/ready\"; exec sleep 30"]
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
`)
	code, stdout, stderr := callCLI(t, "-target-config", path, "-json", "-n=1")
	if code != exitPass {
		t.Fatalf("exit %d\n%s\n%s", code, stdout, stderr)
	}
	trial := firstJSONTrial(t, stdout)
	if _, ok := trial["list_append"]; ok {
		t.Fatalf("list_append leaked into unset trial: %s", stdout)
	}
}

func TestListAppendUnknownFloors(t *testing.T) {
	t.Run("min_ok_txns", func(t *testing.T) {
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if r.URL.Path == "/healthz" {
				w.Write([]byte(`{"ok":true}`))
				return
			}
			w.Header().Set("Content-Type", "application/json")
			w.Write([]byte(`{"status":"fail","ops":[]}`))
		}))
		t.Cleanup(srv.Close)
		body := listAppendYAMLHead() + `
nemesis:
  warmup: 1ms
  duration: 3s
  interval: 3s
  quiet_period: 10ms
  actions:
    - type: heal_all
check:
  list_append:
    endpoint: ` + srv.URL + `/txn
    txns: 20
    concurrency: 8
    min_ok_txns: 10
`
		result := runListAppendTrial(t, body, 1)
		if result.verdict != verdictIsolationUnknown {
			t.Fatalf("verdict %s problems %v", result.verdict, result.problems)
		}
		if ClassifyTrial(factsFromResult(result)) != ClassInconclusive {
			t.Fatalf("class %v", ClassifyTrial(factsFromResult(result)))
		}
		if trialExitCode(false, 1, 0, 1, false) != exitFail {
			t.Fatal("default unknown exit")
		}
		if trialExitCode(true, 1, 0, 1, false) != exitInconclusive {
			t.Fatal("strict unknown exit")
		}
	})
	t.Run("scc timeout", func(t *testing.T) {
		cfg := &yamlListAppend{
			models:             []elle.Model{elle.ModelStrictSerializable},
			cycleSearchTimeout: time.Nanosecond,
			minOkTxns:          1,
		}
		hist := []elle.Op{
			{Type: elle.OpOk, Process: 0, Index: 0, Value: []elle.MicroOp{
				{Kind: elle.MicroRead, Key: "x"},
				{Kind: elle.MicroRead, Key: "y"},
				{Kind: elle.MicroAppend, Key: "x", Append: 1},
			}},
			{Type: elle.OpOk, Process: 1, Index: 1, Value: []elle.MicroOp{
				{Kind: elle.MicroRead, Key: "x"},
				{Kind: elle.MicroRead, Key: "y"},
				{Kind: elle.MicroAppend, Key: "y", Append: 1},
			}},
		}
		rep := evaluateListAppend(nil, cfg, hist, 2)
		if !rep.Unknown {
			t.Fatalf("want unknown, got %+v", rep)
		}
		bt := NewBaseTrial(1, t.TempDir(), "/bin/sh", "list")
		bt.Data()["list_append"] = rep
		cr := (&YAMLAdapter{cfg: yamlTarget{Check: yamlCheck{ListAppend: cfg}}}).checkListAppend(bt)
		if cr.Verdict != verdictIsolationUnknown || cr.Reason != reasonCycleSearchTimeout {
			t.Fatalf("check %+v", cr)
		}
		if ClassifyTrial(TrialFacts{Verdict: cr.Verdict, Reason: cr.Reason}) != ClassInconclusive {
			t.Fatalf("class %v", ClassifyTrial(TrialFacts{Verdict: cr.Verdict, Reason: cr.Reason}))
		}
		if trialExitCode(true, 1, 0, 1, false) != exitInconclusive {
			t.Fatal("strict unknown exit")
		}
	})
}

func TestListAppendReplayRepeat(t *testing.T) {
	t.Setenv("TMPDIR", t.TempDir())
	srv := startToytxn(t, toytxn.ModeWriteSkew)
	body := listAppendScenario(srv.URL+"/txn", "replay", "")
	path := writeYAML(t, body)
	result := runListAppendTrial(t, body, 1)
	if result.verdict != verdictIsolationViolation {
		t.Fatalf("save verdict %s problems %v", result.verdict, result.problems)
	}
	bundle := filepath.Join(t.TempDir(), "bundle")
	facts := collectReplayFacts(result, "/bin/sh")
	if err := writeReplayBundle(bundle, path, "/bin/sh", "list-append", 1, facts); err != nil {
		t.Fatal(err)
	}
	for _, name := range []string{"list_append_history.json", "list_append.json", "triage.json", "scenario.yaml"} {
		if _, err := os.Stat(filepath.Join(bundle, name)); err != nil {
			t.Fatalf("missing %s: %v", name, err)
		}
	}
	code, stdout, stderr := callCLI(t, "-replay-bundle", bundle, "-repeat=3", "-json")
	if code != exitPass {
		t.Fatalf("replay exit %d\n%s\n%s", code, stdout, stderr)
	}
	sum := repeatSummary(t, stdout)
	if sum["repro_rate"] != "3/3" {
		t.Fatalf("summary %+v", sum)
	}
}

func TestListAppendConvergenceMerge(t *testing.T) {
	violation := CheckResult{Verdict: verdictIsolationViolation, Reason: reasonIsolationViolation, Evidence: 1}
	unknown := CheckResult{Verdict: verdictIsolationUnknown, Reason: reasonIsolationUnknown, Evidence: 1}
	pass := CheckResult{Verdict: "PASS", Evidence: 1}
	div := CheckResult{Verdict: verdictReplicaDivergence, Reason: "replica_divergence", Evidence: 1}

	got := mergeConvergence(mergeListAppend(pass, violation), pass)
	if got.Verdict != verdictIsolationViolation {
		t.Fatalf("violation + convergence PASS = %s", got.Verdict)
	}
	got = mergeConvergence(mergeListAppend(pass, unknown), div)
	if got.Verdict != verdictReplicaDivergence {
		t.Fatalf("unknown + divergence = %s", got.Verdict)
	}
	got = mergeConvergence(mergeListAppend(pass, unknown), pass)
	if got.Verdict != verdictIsolationUnknown {
		t.Fatalf("unknown + convergence PASS = %s", got.Verdict)
	}
	got = mergeListAppend(CheckResult{Verdict: "NONLINEARIZABLE", Evidence: 1}, violation)
	if got.Verdict != "NONLINEARIZABLE" {
		t.Fatalf("primary correctness lost: %s", got.Verdict)
	}
}

func TestListAppendControlPass(t *testing.T) {
	srv := startToytxn(t, toytxn.ModeNone)
	body := listAppendScenario(srv.URL+"/txn", "control", `
controls:
  planted:
    expect_verdict: PASS
`)
	path := writeYAML(t, body)
	code, stdout, stderr := callCLI(t, "-target-config", path, "-n=1", "-seed=1")
	if code != exitPass {
		t.Fatalf("exit %d want %d\n%s\n%s", code, exitPass, stdout, stderr)
	}
	if !strings.Contains(stdout, "control=planted OK") {
		t.Fatalf("control gate did not pass:\n%s\n%s", stdout, stderr)
	}
	if !strings.Contains(stdout, "PASS") {
		t.Fatalf("trial did not PASS:\n%s\n%s", stdout, stderr)
	}

	bt := NewBaseTrial(1, t.TempDir(), "/bin/sh", "list")
	cfg := &yamlListAppend{models: []elle.Model{elle.ModelStrictSerializable}, minOkTxns: 1}
	cr := (&YAMLAdapter{cfg: yamlTarget{Check: yamlCheck{ListAppend: cfg}}}).checkListAppend(bt)
	if cr.Verdict != "" {
		t.Fatalf("missing report verdict %q, want empty pass-through", cr.Verdict)
	}
	if got := mergeListAppend(CheckResult{Verdict: "PASS", Evidence: 1}, cr); got.Verdict != "PASS" {
		t.Fatalf("control PASS overwritten: %s", got.Verdict)
	}
}

func TestListAppendProofBound(t *testing.T) {
	proof := strings.Repeat("G2-item cycle | `x` ", 80)
	if len(proof) <= triageReasonMax {
		t.Fatalf("fixture proof len %d, want > %d", len(proof), triageReasonMax)
	}
	want := boundBytes(listAppendMarkdown(proof, []string{"strict-serializable"}), triageReasonMax)
	if len(want) != triageReasonMax {
		t.Fatalf("bounded proof len %d, want %d", len(want), triageReasonMax)
	}
	if !strings.Contains(want, `\|`) || strings.Contains(want, "`") {
		t.Fatalf("escaping lost: %q", want)
	}

	dir := saveExplainBundle(t, 1, "list-append", replayFacts{
		Verdict:        verdictIsolationViolation,
		CheckReason:    reasonIsolationViolation,
		FailureSummary: "ISOLATION VIOLATION\n",
		HasListAppend:  true,
		ListAppend: ListAppendReport{
			Proof:     proof,
			NotModels: []string{"strict-serializable"},
		},
	})
	exp, err := ExplainBundle(dir, ExplainOptions{NoLogs: true})
	if err != nil {
		t.Fatal(err)
	}
	if strings.Contains(exp.Explanation, proof) {
		t.Fatalf("explain kept unbounded proof (%d bytes)", len(proof))
	}
	if !strings.Contains(exp.Explanation, want) {
		t.Fatalf("explain missing bounded proof:\n%s", exp.Explanation)
	}

	resetStepSummary()
	t.Cleanup(resetStepSummary)
	sumPath := filepath.Join(t.TempDir(), "summary.md")
	stepSummaryPath = sumPath
	noteStepScenario("list-append.yaml", "sweep", false, "", "")
	noteStepTrial(1, &adapterTrialResult{
		verdict: verdictIsolationViolation,
		listAppend: &ListAppendReport{
			Proof:     proof,
			NotModels: []string{"strict-serializable"},
		},
	}, ClassCorrectnessFail, "")
	finishStepSummary(exitFail, time.Second)
	body, err := os.ReadFile(sumPath)
	if err != nil {
		t.Fatal(err)
	}
	text := string(body)
	unbounded := listAppendMarkdown(proof, []string{"strict-serializable"})
	if strings.Contains(text, proof) || strings.Contains(text, unbounded) {
		t.Fatalf("step-summary kept unbounded proof (%d bytes)", len(proof))
	}
	mdWant := strings.ReplaceAll(want, "|", "\\|")
	if !strings.Contains(text, mdWant) {
		t.Fatalf("step-summary missing bounded proof:\n%s", text)
	}
	detail := trialDetail(&adapterTrialResult{listAppend: &ListAppendReport{Proof: proof, NotModels: []string{"strict-serializable"}}})
	if detail != want {
		t.Fatalf("trialDetail %q want %q", detail, want)
	}
}

func TestListAppendReplayMismatchUnknown(t *testing.T) {
	want := &replayBundle{Verdict: verdictIsolationViolation, CheckReason: reasonIsolationViolation, ListAppendAnomalies: []string{"G2-item"}}
	got := replayFacts{Verdict: verdictIsolationUnknown, CheckReason: reasonIsolationUnknown, HasNemesis: true, ListAppendAnomalies: nil}
	if err := replayMatches(want, got, false); err == nil {
		t.Fatal("UNKNOWN must not match a saved ISOLATION VIOLATION")
	}
	got = replayFacts{Verdict: verdictIsolationViolation, CheckReason: reasonIsolationViolation, HasNemesis: true, ListAppendAnomalies: []string{"G1a"}}
	if err := replayMatches(want, got, false); err == nil {
		t.Fatal("unrelated anomaly must not match")
	}
	got.ListAppendAnomalies = []string{"G2-item", "lost-update"}
	if err := replayMatches(want, got, false); err != nil {
		t.Fatal(err)
	}
}

func runListAppendTrial(t *testing.T, body string, seed int64) *adapterTrialResult {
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

func startToytxn(t *testing.T, mode string) *httptest.Server {
	t.Helper()
	h, err := toytxn.NewHandler(mode)
	if err != nil {
		t.Fatal(err)
	}
	srv := httptest.NewServer(h)
	t.Cleanup(srv.Close)
	return srv
}

func listAppendYAMLHead() string {
	return `
name: list-append
binary:
  default: sh
  extra: ["/bin/sh"]
topology:
  nodes: 1
  start: ["/bin/sh", "-c", "printf 'up\\n' > \"${data_dir}/ready\"; exec sleep 30"]
  ready:
    file: "${data_dir}/ready"
    contains: up
    timeout: 2s
  stop_grace: 50ms
`
}

func listAppendScenario(endpoint, name, extra string) string {
	return listAppendYAMLHead() + `
nemesis:
  warmup: 1ms
  duration: 3s
  interval: 3s
  quiet_period: 10ms
  actions:
    - type: heal_all
check:
  list_append:
    endpoint: ` + endpoint + `
    txns: 120
    concurrency: 8
    min_ok_txns: 10
` + extra
}

func firstJSONTrial(t *testing.T, stdout string) map[string]any {
	t.Helper()
	for _, line := range strings.Split(stdout, "\n") {
		line = strings.TrimSpace(line)
		if line == "" {
			continue
		}
		var rec map[string]any
		if err := json.Unmarshal([]byte(line), &rec); err != nil {
			t.Fatalf("json %v: %s", err, line)
		}
		if rec["type"] == "trial" {
			return rec
		}
	}
	t.Fatalf("no trial in %s", stdout)
	return nil
}

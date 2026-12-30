package engine

import (
	"encoding/json"
	"io"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/kriyanshii/fuss/history"
)

func TestFaultDuringInflight(t *testing.T) {
	ops := []history.OpRecord{
		{CallNS: 10, ReturnNS: 20, Status: history.StatusOK},
		{CallNS: 30, ReturnNS: 40, Status: history.StatusOK},
	}
	overlap := []NemesisEvent{
		{TimestampNS: 10, Action: "kill_node"},
		{TimestampNS: 20, Action: "isolate_node"},
		{TimestampNS: 15, Action: "pause_node"},
		{TimestampNS: 30, Action: "partition_halves"},
		{TimestampNS: 40, Action: "isolate_client"},
		{TimestampNS: 15, Action: "isolate_object_store"},
	}
	for _, ev := range overlap {
		if !faultDuringInflight(ops, []NemesisEvent{ev}) {
			t.Fatalf("timestamp %d should overlap", ev.TimestampNS)
		}
	}
	outside := []NemesisEvent{
		{TimestampNS: 9, Action: "kill_node"},
		{TimestampNS: 21, Action: "kill_node"},
		{TimestampNS: 15, Action: "heal_all", Details: "recovery"},
		{TimestampNS: 15, Action: "kill_node", Details: "error=dead"},
		{TimestampNS: 15, Action: "isolate_node", Details: "no peer links"},
		{TimestampNS: 15, Action: "isolate_client", Details: "no client link"},
		{TimestampNS: 15, Action: "isolate_object_store", Details: "no object store link"},
		{TimestampNS: 15, Action: "partition_halves", Details: "skipped single node"},
	}
	for _, ev := range outside {
		if faultDuringInflight(ops, []NemesisEvent{ev}) {
			t.Fatalf("timestamp %d action %s details %q should not overlap", ev.TimestampNS, ev.Action, ev.Details)
		}
	}
	if faultDuringInflight(nil, overlap) {
		t.Fatal("no ops")
	}
	inverted := []history.OpRecord{{CallNS: 50, ReturnNS: 40, Status: history.StatusOK}}
	if faultDuringInflight(inverted, []NemesisEvent{{TimestampNS: 45, Action: "pause_node"}}) {
		t.Fatal("inverted interval")
	}
	point := []history.OpRecord{{CallNS: 7, ReturnNS: 7, Status: history.StatusInfo}}
	if !faultDuringInflight(point, []NemesisEvent{{TimestampNS: 7, Action: "kill_node"}}) {
		t.Fatal("point interval")
	}
}

func TestInfoOpsObserved(t *testing.T) {
	if infoOpsObserved(nil) {
		t.Fatal("nil")
	}
	if infoOpsObserved([]history.OpRecord{{Status: history.StatusOK}, {Status: history.StatusFail}}) {
		t.Fatal("no info")
	}
	if !infoOpsObserved([]history.OpRecord{{Status: history.StatusOK}, {Status: history.StatusInfo}}) {
		t.Fatal("info")
	}
}

func TestFaultActionFired(t *testing.T) {
	events := []NemesisEvent{
		{Action: "isolate_node", Details: "no peer links"},
		{Action: "kill_node", Details: "error=dead"},
		{Action: "heal_all", Details: "recovery"},
		{Action: "pause_node", Details: "pause_duration=10ms"},
		{Action: "isolate_client", Details: "mode=reset"},
	}
	if faultActionFired(events, "isolate_node") {
		t.Fatal("noop isolate")
	}
	if faultActionFired(events, "kill_node") {
		t.Fatal("kill error")
	}
	if !faultActionFired(events, "heal_all") {
		t.Fatal("recovery heal")
	}
	if !faultActionFired(events, "pause_node") {
		t.Fatal("pause")
	}
	if !faultActionFired(events, "isolate_client") {
		t.Fatal("isolate client")
	}
	if faultActionFired(events, "partition_halves") {
		t.Fatal("absent")
	}
	if faultActionFired([]NemesisEvent{{Action: "isolate_client", Details: "no client link"}}, "isolate_client") {
		t.Fatal("no client link")
	}
	if faultActionFired([]NemesisEvent{{Action: "isolate_object_store", Details: "no object store link"}}, "isolate_object_store") {
		t.Fatal("no object store link")
	}
	if faultActionFired([]NemesisEvent{{Action: "partition_halves", Details: "skipped single node"}}, "partition_halves") {
		t.Fatal("skipped single node")
	}
}

func TestNemesisActionFiredNoops(t *testing.T) {
	if nemesisActionFired(NemesisEvent{Action: "isolate_client", Details: "no client link"}) {
		t.Fatal("no client link")
	}
	if nemesisActionFired(NemesisEvent{Action: "isolate_object_store", Details: "no object store link"}) {
		t.Fatal("no object store link")
	}
	if nemesisActionFired(NemesisEvent{Action: "partition_halves", Details: "skipped single node"}) {
		t.Fatal("skipped single node")
	}
	if nemesisActionFired(NemesisEvent{Action: "isolate_node", Details: "no peer links"}) {
		t.Fatal("no peer links")
	}
	if nemesisActionFired(NemesisEvent{Action: "kill_node", Details: "error=dead"}) {
		t.Fatal("error")
	}
	if !nemesisActionFired(NemesisEvent{Action: "pause_node", Details: "pause_duration=10ms"}) {
		t.Fatal("pause")
	}
	if !nemesisActionFired(NemesisEvent{Action: "heal_all", Details: "recovery"}) {
		t.Fatal("heal")
	}
	if nemesisActionFired(NemesisEvent{Action: "cut_link", Details: "skipped single node"}) {
		t.Fatal("cut_link single node")
	}
	if nemesisActionFired(NemesisEvent{Action: "cut_link", Details: "node_0->node_1 no peer links"}) {
		t.Fatal("cut_link no peer links")
	}
	if !nemesisActionFired(NemesisEvent{Action: "cut_link", Targets: []string{"node_0", "node_1"}, Details: "node_0->node_1"}) {
		t.Fatal("cut_link fired")
	}
	if faultActionFired([]NemesisEvent{{Action: "cut_link", Details: "skipped single node"}}, "cut_link") {
		t.Fatal("cut_link noop counted")
	}
}

func TestOverlappingNemesisEqualTimestamp(t *testing.T) {
	ops := []history.OpRecord{{CallNS: 100, ReturnNS: 200, Status: history.StatusOK}}
	// Same timestamp. Recorded order is isolate then heal. Alphabetical
	// tie-break would run heal_all first and leave the isolate active.
	events := []NemesisEvent{
		{TimestampNS: 50, Action: "isolate_node", Targets: []string{"node_0"}},
		{TimestampNS: 50, Action: "heal_all"},
	}
	for _, ev := range overlappingNemesis(events, ops) {
		if ev.Action == "isolate_node" {
			t.Fatal("isolate stayed active")
		}
	}
	noop := []NemesisEvent{
		{TimestampNS: 40, Action: "isolate_client", Details: "no client link"},
		{TimestampNS: 40, Action: "partition_halves", Details: "skipped single node"},
		{TimestampNS: 30, Action: "pause_node", Details: "pause_duration=10ms"},
	}
	got := overlappingNemesis(noop, ops)
	if len(got) != 1 || got[0].Action != "pause_node" {
		t.Fatalf("active %+v", got)
	}
}

func TestLeaderChanged(t *testing.T) {
	if leaderChanged(nil) || leaderChanged([]string{""}) || leaderChanged([]string{"node_0", "node_0"}) {
		t.Fatal("unchanged")
	}
	if !leaderChanged([]string{"", "node_0"}) {
		t.Fatal("empty to leader")
	}
	if !leaderChanged([]string{"node_0", "node_1", "node_0"}) {
		t.Fatal("flip back")
	}
}

func TestUnmetSometimesCalibration(t *testing.T) {
	fault := []propertyTally{{
		Name: "killed", Kind: "sometimes", MinHits: 1, Fault: true, Hits: 0, Trials: 3,
	}}
	if len(unmetSometimes(fault, false)) != 1 {
		t.Fatal("expected unmet fault")
	}
	if unmetSometimes(fault, true) != nil {
		t.Fatal("calibration should skip a fault assertion")
	}
	info := []propertyTally{{
		Name: "saw_info", Kind: "sometimes", MinHits: 2, Fault: false, Hits: 1, Trials: 3,
	}}
	got := unmetSometimes(info, true)
	if len(got) != 1 || got[0].Name != "saw_info" {
		t.Fatalf("non-fault still unmet in calibration: %+v", got)
	}
	info[0].Hits = 2
	if unmetSometimes(info, false) != nil {
		t.Fatal("min_hits met")
	}
	none := []propertyTally{{
		Name: "saw_info", Kind: "sometimes", MinHits: 1, Hits: 0, Trials: 0,
	}}
	if got := unmetSometimes(none, false); len(got) != 1 || got[0].Name != "saw_info" {
		t.Fatalf("zero trials should be unmet: %+v", got)
	}
	always := propertyTally{Name: "lin", Kind: "always", Hits: 2, Trials: 2}
	if ok, _ := always.passed(false); !ok {
		t.Fatal("always passed")
	}
	always.Hits = 1
	if ok, _ := always.passed(false); ok {
		t.Fatal("always missed a trial")
	}
}

func TestLoadProperties(t *testing.T) {
	path := writeYAML(t, `
name: prop-load
workload:
  driver: http_kv
  targets: "127.0.0.1:1"
  get:
    url: "http://${target}/k"
topology:
  nodes: 1
nemesis:
  duration: 1ms
  interval: 1ms
  actions:
    - { type: heal_all }
properties:
  always:
    - name: lin
      porcupine:
        timeout: 1s
  eventually:
    - name: back
      eventually_available:
        n: 1
  sometimes:
    - name: saw_info
      info_ops_observed: {}
    - fault_action_fired:
        action: kill_node
`)
	a, err := LoadYAMLTarget(path)
	if err != nil {
		t.Fatal(err)
	}
	if a.cfg.Properties.Always[0].Porcupine == nil || a.cfg.Properties.Always[0].Porcupine.timeout != time.Second {
		t.Fatalf("porcupine timeout %+v", a.cfg.Properties.Always[0].Porcupine)
	}
	if a.cfg.Properties.Sometimes[0].MinHits != 1 {
		t.Fatalf("min_hits %d", a.cfg.Properties.Sometimes[0].MinHits)
	}
	if a.cfg.Properties.Sometimes[1].Name != "fault_action_fired_kill_node" {
		t.Fatalf("name %q", a.cfg.Properties.Sometimes[1].Name)
	}
	bad := writeYAML(t, `
name: prop-bad
properties:
  sometimes:
    - name: nope
      porcupine: {}
`)
	if _, err := LoadYAMLTarget(bad); err == nil {
		t.Fatal("sometimes porcupine should be rejected")
	}
}

func TestEventuallyAvailableThresholds(t *testing.T) {
	const scenario = `
name: availability
topology: {nodes: 3}
nemesis: {duration: 1s, interval: 1s, quiet_period: 1s, actions: [{type: heal_all}]}
workload: {driver: exec_op, exec: {get: [/bin/true]}}
`
	for _, config := range []struct{ name, before, after string }{
		{"check", "check: {eventually_available: ", "}"},
		{"property", "properties: {eventually: [{eventually_available: ", "}]}"},
	} {
		t.Run(config.name, func(t *testing.T) {
			for _, tc := range []struct {
				name, thresholds, verdict string
				okCount                   int
			}{
				{"five interleaved successes", "{min_ok: 5}", "PASS", 5},
				{"four interleaved successes", "{min_ok: 5}", "UNAVAILABLE", 4},
				{"streak-only unchanged", "{n: 2}", "UNAVAILABLE", 5},
				{"both thresholds met", "{n: 1, min_ok: 5}", "PASS", 5},
				{"streak still required", "{n: 2, min_ok: 5}", "UNAVAILABLE", 5},
				{"total still required", "{n: 1, min_ok: 5}", "UNAVAILABLE", 4},
				{"nonpositive streak disabled", "{n: -1, min_ok: 5}", "PASS", 5},
				{"empty thresholds rejected", "{}", "", 0},
				{"nonpositive thresholds rejected", "{n: 0, min_ok: -1}", "", 0},
			} {
				t.Run(tc.name, func(t *testing.T) {
					y, err := LoadYAMLTarget(writeYAML(t, scenario+config.before+tc.thresholds+config.after))
					if tc.verdict == "" {
						if err == nil || !strings.Contains(err.Error(), "eventually_available requires n or min_ok > 0") {
							t.Fatalf("expected invalid thresholds, got %v", err)
						}
						return
					}
					if err != nil {
						t.Fatal(err)
					}
					log := history.NewLog(time.Now())
					trial := NewBaseTrial(1, t.TempDir(), "", "availability")
					trial.Data()["history"] = log
					trial.Data()["quiet_start_ns"] = int64(100)
					trial.Data()["quiet_end_ns"] = int64(200)
					log.Append(history.OpRecord{Op: history.OpPut, Key: "k", Value: "v", CallNS: 1, ReturnNS: 2, Status: history.StatusOK})
					for i := range tc.okCount {
						call := 100 + 2*int64(i)
						log.Append(history.OpRecord{Op: history.OpGet, Target: "leader", CallNS: call, Status: history.StatusOK})
						log.Append(history.OpRecord{Op: history.OpGet, Target: "follower", CallNS: call + 1, Status: history.StatusFail})
					}
					cr := y.CheckNamed(trial, true, "")
					if cr.Verdict != tc.verdict {
						t.Fatalf("verdict = %s (%v), want %s", cr.Verdict, cr.Problems, tc.verdict)
					}
					if cr.Verdict == "UNAVAILABLE" &&
						(cr.Reason != "eventually_available" || !strings.Contains(propertyNote(cr), "total ok")) {
						t.Fatalf("missing availability diagnostic: %+v", cr)
					}
				})
			}
		})
	}
}

func TestSometimesUnmetAndHit(t *testing.T) {
	restoreBundleGlobals(t)

	code, stdout, stderr := captureOutput(t, func() int {
		return runAdapter(loadPropAdapter(t, killPropertyYAML(false)), "", 1, 2, true, "")
	})
	if code != 1 || !strings.Contains(stderr, "UNMET_SOMETIMES killed hits=0 min_hits=1 trials=2") {
		t.Fatalf("exit %d\nstderr:\n%s\nstdout:\n%s", code, stderr, stdout)
	}
	if !strings.Contains(stdout, "UNMET_SOMETIMES") || !strings.Contains(stdout, "killed sometimes 0/2") {
		t.Fatalf("human summary missing:\n%s", stdout)
	}

	jsonOut = true
	code, stdout, stderr = captureOutput(t, func() int {
		return runAdapter(loadPropAdapter(t, killPropertyYAML(true)), "", 1, 2, true, "")
	})
	jsonOut = false
	if code != 0 {
		t.Fatalf("exit %d\nstderr:\n%s\nstdout:\n%s", code, stderr, stdout)
	}
	summary := summaryObject(t, stdout)
	props, _ := summary["properties"].([]any)
	if len(props) != 1 {
		t.Fatalf("summary %+v", summary)
	}
	item, _ := props[0].(map[string]any)
	if item["name"] != "killed" || item["kind"] != "sometimes" || item["passed"] != true {
		t.Fatalf("property %+v", item)
	}
	hits, _ := item["hits"].(float64)
	total, _ := item["total_trials"].(float64)
	if hits < 1 || total != 2 {
		t.Fatalf("hits=%v total=%v", hits, total)
	}
}

func TestSometimesFaultCalibration(t *testing.T) {
	restoreBundleGlobals(t)
	body := `
name: prop-fault
binary:
  default: hold
  extra: ["./testdata/yaml/topology/hold"]
topology:
  nodes: 1
  data_dir: "${dir}/node${i}"
  ports: { base: 0 }
  start: ["${binary}", "${data_dir}"]
  ready:
    file: "${data_dir}/ready"
    contains: READY
    timeout: 2s
  stop_grace: 300ms
nemesis:
  warmup: 5ms
  duration: 20ms
  interval: 20ms
  quiet_period: 10ms
  actions:
    - { type: heal_all, weight: 1 }
properties:
  sometimes:
    - name: killed
      min_hits: 1
      fault_action_fired:
        action: kill_node
`
	code, stdout, stderr := captureOutput(t, func() int {
		return runAdapter(loadPropAdapter(t, body), "", 1, 2, true, "")
	})
	if code != 1 || !strings.Contains(stderr, "UNMET_SOMETIMES killed hits=0 min_hits=1 trials=2") {
		t.Fatalf("exit %d\nstderr:\n%s\nstdout:\n%s", code, stderr, stdout)
	}
	code, stdout, stderr = captureOutput(t, func() int {
		return runAdapter(loadPropAdapter(t, body), "", 1, 2, false, "")
	})
	if code != 0 || !strings.Contains(stderr, "SOMETIMES killed skipped (calibration, -kill=false)") {
		t.Fatalf("exit %d\nstderr:\n%s\nstdout:\n%s", code, stderr, stdout)
	}
	if !strings.Contains(stdout, "skipped (calibration, -kill=false)") {
		t.Fatalf("human summary:\n%s", stdout)
	}
}

func killPropertyYAML(fireKill bool) string {
	action := `{ type: heal_all, weight: 1 }`
	if fireKill {
		action = `{ type: kill_node, target: "0", restart_delay: 10ms, weight: 1 }`
	}
	return `
name: prop-kill
binary:
  default: hold
  extra: ["./testdata/yaml/topology/hold"]
topology:
  nodes: 1
  data_dir: "${dir}/node${i}"
  ports: { base: 0 }
  start: ["${binary}", "${data_dir}"]
  ready:
    file: "${data_dir}/ready"
    contains: READY
    timeout: 2s
  stop_grace: 300ms
nemesis:
  warmup: 5ms
  duration: 20ms
  interval: 20ms
  quiet_period: 200ms
  actions:
    - ` + action + `
properties:
  sometimes:
    - name: killed
      min_hits: 1
      fault_action_fired:
        action: kill_node
`
}

func loadPropAdapter(t *testing.T, body string) *YAMLAdapter {
	t.Helper()
	a, err := LoadYAMLTarget(writeYAML(t, body))
	if err != nil {
		t.Fatal(err)
	}
	return a
}

func restoreBundleGlobals(t *testing.T) {
	t.Helper()
	prevBundle := bundleRun
	prevJSON := jsonOut
	prevEDN := exportEDNPath
	prevJUnit := junitXMLPath
	prevReplay := junitReplayName
	prevSummary := stepSummaryPath
	prevStep := stepRun
	t.Cleanup(func() {
		bundleRun = prevBundle
		jsonOut = prevJSON
		exportEDNPath = prevEDN
		junitXMLPath = prevJUnit
		junitReplayName = prevReplay
		stepSummaryPath = prevSummary
		stepRun = prevStep
	})
	bundleRun = bundleCLI{}
	exportEDNPath = ""
	jsonOut = false
	junitXMLPath = ""
	junitReplayName = ""
	resetStepSummary()
}

func captureOutput(t *testing.T, fn func() int) (int, string, string) {
	t.Helper()
	outR, outW, err := os.Pipe()
	if err != nil {
		t.Fatal(err)
	}
	errR, errW, err := os.Pipe()
	if err != nil {
		t.Fatal(err)
	}
	oldOut, oldErr := os.Stdout, os.Stderr
	os.Stdout, os.Stderr = outW, errW
	defer func() {
		os.Stdout, os.Stderr = oldOut, oldErr
	}()
	code := fn()
	_ = outW.Close()
	_ = errW.Close()
	outB, _ := io.ReadAll(outR)
	errB, _ := io.ReadAll(errR)
	return code, string(outB), string(errB)
}

func summaryObject(t *testing.T, stdout string) map[string]any {
	t.Helper()
	var summary map[string]any
	for _, line := range strings.Split(stdout, "\n") {
		line = strings.TrimSpace(line)
		if line == "" {
			continue
		}
		var m map[string]any
		if err := json.Unmarshal([]byte(line), &m); err != nil {
			continue
		}
		if m["type"] == "summary" {
			summary = m
		}
	}
	if summary == nil {
		t.Fatalf("no summary in\n%s", stdout)
	}
	return summary
}

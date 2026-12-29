package engine

import (
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

const slowDiskYAMLHead = `name: fixture
binary:
  default: "true"
topology:
  nodes: 1
  crash_fs: true
  start: ["true"]
nemesis:
  duration: 1s
  interval: 1s
  actions:
`

func TestValidateSlowDiskGuards(t *testing.T) {
	valid := slowDiskYAMLHead + `    - type: slow_disk
      target: "0"
      latency: 20ms
      jitter: 5ms
      duration: 1s
      ops: [write, fsync]
`
	if _, err := LoadYAMLTarget(writeYAML(t, valid)); err != nil {
		t.Fatal(err)
	}
	loaded, err := LoadYAMLTarget(writeYAML(t, strings.Replace(valid, "      ops: [write, fsync]\n", "", 1)))
	if err != nil {
		t.Fatal(err)
	}
	if strings.Join(loaded.cfg.Nemesis.Actions[0].Ops, ",") != "write,fsync" {
		t.Fatalf("default ops = %v, want [write fsync]", loaded.cfg.Nemesis.Actions[0].Ops)
	}
	readDirect := strings.Replace(strings.Replace(valid, "ops: [write, fsync]", "ops: [read, write]", 1), "crash_fs: true", "crash_fs: true\n  crash_fs_io_mode: direct", 1)
	if _, err := LoadYAMLTarget(writeYAML(t, readDirect)); err != nil {
		t.Fatalf("read with direct: %v", err)
	}

	cases := []struct {
		name string
		body string
		want string
	}{
		{"crashfs disabled", strings.Replace(valid, "crash_fs: true", "crash_fs: false", 1), "crash_fs"},
		{"missing latency", strings.Replace(valid, "      latency: 20ms\n", "", 1), "latency must be > 0"},
		{"zero latency", strings.Replace(valid, "latency: 20ms", "latency: 0s", 1), "latency must be > 0"},
		{"negative jitter", strings.Replace(valid, "jitter: 5ms", "jitter: -1ms", 1), "jitter must be >= 0"},
		{"empty ops", strings.Replace(valid, "ops: [write, fsync]", "ops: []", 1), "non-empty"},
		{"unknown op", strings.Replace(valid, "ops: [write, fsync]", "ops: [open]", 1), "read, write, or fsync"},
		{"zero duration", strings.Replace(valid, "duration: 1s", "duration: 0s", 1), "must be > 0"},
		{"invalid glob", valid + "      glob: \"[\"\n", "glob"},
		{"read with write_through", strings.Replace(valid, "ops: [write, fsync]", "ops: [read]", 1), "crash_fs_io_mode: direct"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			_, err := LoadYAMLTarget(writeYAML(t, tc.body))
			if err == nil || !strings.Contains(err.Error(), tc.want) {
				t.Fatalf("error = %v, want %q", err, tc.want)
			}
		})
	}
}

func TestCheckExploreTemplatesSlowDiskRequiresCrashFS(t *testing.T) {
	path := writeExploreScenario(t, "name: no-crash\ntopology: {nodes: 1}\n")
	err := CheckExploreTemplates(path, []string{"slow_disk"}, "")
	if err == nil {
		t.Fatal("explicit slow_disk without crash_fs should fail")
	}
	if !strings.Contains(err.Error(), "slow_disk") || !strings.Contains(err.Error(), "illegal") {
		t.Fatalf("error = %v", err)
	}
}

func TestActionForReplayKeepsDistinctSlowDiskLatencies(t *testing.T) {
	body := slowDiskYAMLHead + `    - type: slow_disk
      target: "0"
      latency: 20ms
      jitter: 1ms
      duration: 1s
      ops: [write]
    - type: slow_disk
      target: "0"
      latency: 80ms
      jitter: 4ms
      duration: 2s
      ops: [fsync]
`
	y, err := LoadYAMLTarget(writeYAML(t, body))
	if err != nil {
		t.Fatal(err)
	}
	if len(y.cfg.Nemesis.Actions) != 2 {
		t.Fatalf("actions = %d", len(y.cfg.Nemesis.Actions))
	}
	first, second := y.cfg.Nemesis.Actions[0], y.cfg.Nemesis.Actions[1]
	ev := NemesisEvent{
		Action:  "slow_disk",
		Targets: []string{"node_0"},
		Details: actionDetails(second, "slow_disk_node=0"),
	}
	if !strings.Contains(ev.Details, "slow_disk_latency=80ms") || !strings.Contains(ev.Details, "slow_disk_jitter=4ms") {
		t.Fatalf("details = %q", ev.Details)
	}
	got := y.actionForReplay(ev)
	if got.latency != 80*time.Millisecond {
		t.Fatalf("latency = %s, want 80ms (first action was %s)", got.latency, first.Latency)
	}
	if got.jitter != 4*time.Millisecond {
		t.Fatalf("jitter = %s, want 4ms", got.jitter)
	}
	if strings.Join(got.Ops, ",") != "fsync" {
		t.Fatalf("ops = %v, want [fsync]", got.Ops)
	}
	if got.slowDiskFor != 2*time.Second {
		t.Fatalf("duration = %s, want 2s", got.slowDiskFor)
	}
}

func TestReplayExplainRoundTripDiskErrorReadAndSlowDiskLatencies(t *testing.T) {
	scenario := `name: fixture
binary:
  default: "true"
topology:
  nodes: 1
  crash_fs: true
  crash_fs_io_mode: direct
  start: ["true"]
nemesis:
  duration: 1s
  interval: 1s
  actions:
    - type: disk_error
      target: "0"
      duration: 1s
      error: eio
      ops: [read]
    - type: slow_disk
      target: "0"
      latency: 20ms
      jitter: 1ms
      duration: 1s
      ops: [write]
    - type: slow_disk
      target: "0"
      latency: 80ms
      jitter: 4ms
      duration: 2s
      ops: [fsync]
`
	path := writeYAML(t, scenario)
	y, err := LoadYAMLTarget(path)
	if err != nil {
		t.Fatal(err)
	}
	readAction, slowA, slowB := y.cfg.Nemesis.Actions[0], y.cfg.Nemesis.Actions[1], y.cfg.Nemesis.Actions[2]
	events := []NemesisEvent{
		{Action: "disk_error", Targets: []string{"node_0"}, Details: actionDetails(readAction, "disk_error_node=0 disk_error_code=eio"), TimestampNS: 1},
		{Action: "slow_disk", Targets: []string{"node_0"}, Details: actionDetails(slowA, "slow_disk_node=0"), TimestampNS: 2},
		{Action: "slow_disk", Targets: []string{"node_0"}, Details: actionDetails(slowB, "slow_disk_node=0"), TimestampNS: 3},
	}
	dir := t.TempDir()
	facts := replayFacts{Verdict: "FAIL", FailureSummary: "FAIL\n", HasNemesis: true, Nemesis: events}
	if err := writeReplayBundle(dir, path, "/bin/true", "fixture", 7, facts); err != nil {
		t.Fatal(err)
	}

	body, err := os.ReadFile(filepath.Join(dir, "nemesis_events.json"))
	if err != nil {
		t.Fatal(err)
	}
	var saved []NemesisEvent
	if err := json.Unmarshal(body, &saved); err != nil {
		t.Fatal(err)
	}
	if len(saved) != 3 {
		t.Fatalf("saved events = %d", len(saved))
	}
	if !strings.Contains(saved[0].Details, "disk_error_ops=read") {
		t.Fatalf("disk_error details = %q", saved[0].Details)
	}
	if !strings.Contains(saved[1].Details, "slow_disk_latency=20ms") || !strings.Contains(saved[2].Details, "slow_disk_latency=80ms") {
		t.Fatalf("slow_disk details = %q / %q", saved[1].Details, saved[2].Details)
	}

	replayed, err := LoadYAMLTarget(filepath.Join(dir, "scenario.yaml"))
	if err != nil {
		t.Fatal(err)
	}
	gotRead := replayed.actionForReplay(saved[0])
	if strings.Join(gotRead.Ops, ",") != "read" || gotRead.Error != "eio" {
		t.Fatalf("replayed disk_error = %+v", gotRead)
	}
	gotA := replayed.actionForReplay(saved[1])
	gotB := replayed.actionForReplay(saved[2])
	if gotA.latency != 20*time.Millisecond || gotB.latency != 80*time.Millisecond {
		t.Fatalf("replayed latencies = %s / %s", gotA.latency, gotB.latency)
	}
	if gotA.jitter != time.Millisecond || gotB.jitter != 4*time.Millisecond {
		t.Fatalf("replayed jitters = %s / %s", gotA.jitter, gotB.jitter)
	}

	exp, err := ExplainBundle(dir, ExplainOptions{NoLogs: true})
	if err != nil {
		t.Fatal(err)
	}
	text := formatAll(t, exp)
	for _, want := range []string{"disk_error", "slow_disk"} {
		if !strings.Contains(text.text, want) && !strings.Contains(text.json, want) {
			t.Fatalf("explain missing %q\n%s", want, text.text)
		}
	}
}

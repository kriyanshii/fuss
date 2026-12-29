package engine

import (
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

const corruptReadYAMLHead = `name: fixture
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
`

func TestValidateCorruptReadGuards(t *testing.T) {
	valid := corruptReadYAMLHead + `    - type: corrupt_read
      target: "0"
      duration: 1s
`
	loaded, err := LoadYAMLTarget(writeYAML(t, valid))
	if err != nil {
		t.Fatal(err)
	}
	got := loaded.cfg.Nemesis.Actions[0]
	if got.corruptReadBits != 1 || got.corruptReadProb != 1 || got.Mode != "flip" {
		t.Fatalf("defaults bits=%d probability=%v mode=%q", got.corruptReadBits, got.corruptReadProb, got.Mode)
	}

	cases := []struct {
		name string
		body string
		want string
	}{
		{"crashfs disabled", strings.Replace(valid, "crash_fs: true", "crash_fs: false", 1), "crash_fs"},
		{"write_through", strings.Replace(valid, "  crash_fs_io_mode: direct\n", "", 1), "crash_fs_io_mode: direct"},
		{"zero duration", strings.Replace(valid, "duration: 1s", "duration: 0s", 1), "must be > 0"},
		{"bits zero", valid + "      bits: 0\n", "1..64"},
		{"bits too big", valid + "      bits: 65\n", "1..64"},
		{"probability zero", valid + "      probability: 0\n", "(0, 1]"},
		{"probability high", valid + "      probability: 1.1\n", "(0, 1]"},
		{"invalid mode", valid + "      mode: invert\n", "flip or zero"},
		{"invalid glob", valid + "      glob: \"[\"\n", "glob"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			_, err := LoadYAMLTarget(writeYAML(t, tc.body))
			if err == nil || !strings.Contains(err.Error(), tc.want) {
				t.Fatalf("error = %v, want %q", err, tc.want)
			}
		})
	}

	t.Run("two node both replicas", func(t *testing.T) {
		body := strings.Replace(corruptReadYAMLHead, "nodes: 1", "nodes: 2", 1) + `    - type: corrupt_read
      target: "0"
      duration: 1s
    - type: corrupt_read
      target: "1"
      duration: 1s
`
		_, err := LoadYAMLTarget(writeYAML(t, body))
		if err == nil || !strings.Contains(err.Error(), "minority budget") {
			t.Fatalf("error = %v", err)
		}
	})

	t.Run("explore template requires direct", func(t *testing.T) {
		path := writeExploreScenario(t, "name: crash-wt\ntopology: {nodes: 1, crash_fs: true}\n")
		err := CheckExploreTemplates(path, []string{"corrupt_read"}, "")
		if err == nil || !strings.Contains(err.Error(), "corrupt_read") || !strings.Contains(err.Error(), "illegal") {
			t.Fatalf("error = %v", err)
		}
		direct := writeExploreScenario(t, "name: crash-direct\ntopology: {nodes: 1, crash_fs: true, crash_fs_io_mode: direct}\n")
		if err := CheckExploreTemplates(direct, []string{"corrupt_read"}, ""); err != nil {
			t.Fatal(err)
		}
	})
}

func TestCorruptReadReplayAndExplain(t *testing.T) {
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
    - type: corrupt_read
      target: "0"
      duration: 1s
      glob: "*.wal"
      bits: 1
      mode: flip
    - type: corrupt_read
      target: "0"
      duration: 2s
      glob: "*.db"
      bits: 4
      mode: zero
      probability: 0.5
`
	path := writeYAML(t, scenario)
	y, err := LoadYAMLTarget(path)
	if err != nil {
		t.Fatal(err)
	}
	first, second := y.cfg.Nemesis.Actions[0], y.cfg.Nemesis.Actions[1]
	first.corruptReadSeed = 7
	first.corruptReadSeedSet = true
	second.corruptReadSeed = 7
	second.corruptReadSeedSet = true
	events := []NemesisEvent{
		{Action: "corrupt_read", Targets: []string{"node_0"}, Mode: first.Mode, Details: actionDetails(first, "corrupt_read_node=0"), TimestampNS: 1},
		{Action: "corrupt_read", Targets: []string{"node_0"}, Mode: second.Mode, Details: actionDetails(second, "corrupt_read_node=0"), TimestampNS: 2},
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
	if len(saved) != 2 {
		t.Fatalf("saved events = %d", len(saved))
	}
	if !strings.Contains(saved[0].Details, "corrupt_read_glob=*.wal") || !strings.Contains(saved[0].Details, "corrupt_read_bits=1") {
		t.Fatalf("first details = %q", saved[0].Details)
	}
	if !strings.Contains(saved[1].Details, "corrupt_read_glob=*.db") || !strings.Contains(saved[1].Details, "corrupt_read_bits=4") {
		t.Fatalf("second details = %q", saved[1].Details)
	}
	for _, key := range []string{"corrupt_read_probability=", "corrupt_read_mode=", "corrupt_read_seed=", "corrupt_read_duration="} {
		if !strings.Contains(saved[0].Details, key) || !strings.Contains(saved[1].Details, key) {
			t.Fatalf("missing %s in %q / %q", key, saved[0].Details, saved[1].Details)
		}
	}

	replayed, err := LoadYAMLTarget(filepath.Join(dir, "scenario.yaml"))
	if err != nil {
		t.Fatal(err)
	}
	gotA := replayed.actionForReplay(saved[0])
	gotB := replayed.actionForReplay(saved[1])
	if gotA.Glob != "*.wal" || gotA.corruptReadBits != 1 || gotA.Mode != "flip" {
		t.Fatalf("replayed first = glob=%q bits=%d mode=%q", gotA.Glob, gotA.corruptReadBits, gotA.Mode)
	}
	if gotB.Glob != "*.db" || gotB.corruptReadBits != 4 || gotB.Mode != "zero" {
		t.Fatalf("replayed second = glob=%q bits=%d mode=%q", gotB.Glob, gotB.corruptReadBits, gotB.Mode)
	}
	if gotB.corruptReadProb != 0.5 {
		t.Fatalf("replayed probability = %v, want 0.5", gotB.corruptReadProb)
	}
	if gotA.corruptReadFor != time.Second || gotB.corruptReadFor != 2*time.Second {
		t.Fatalf("replayed duration = %s / %s", gotA.corruptReadFor, gotB.corruptReadFor)
	}
	if !gotA.corruptReadSeedSet || !gotB.corruptReadSeedSet || gotA.corruptReadSeed != 7 {
		t.Fatalf("replayed seed = %d set=%v", gotA.corruptReadSeed, gotA.corruptReadSeedSet)
	}

	exp, err := ExplainBundle(dir, ExplainOptions{NoLogs: true})
	if err != nil {
		t.Fatal(err)
	}
	text := formatAll(t, exp)
	if !strings.Contains(text.text, "corrupt_read") && !strings.Contains(text.json, "corrupt_read") {
		t.Fatalf("explain missing corrupt_read\n%s", text.text)
	}
}

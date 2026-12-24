package engine

import (
	"os"
	"strings"
	"testing"
)

func TestUnknownAdapterErrorDirectsToTargetConfig(t *testing.T) {
	for _, adapter := range []string{"toykv", "unregistered-adapter"} {
		code, _, stderr := callCLI(t, "-adapter", adapter)
		if code != exitSetup {
			t.Fatalf("adapter %q: exit = %d, want %d; stderr=%q", adapter, code, exitSetup, stderr)
		}
		if !strings.Contains(stderr, "unknown adapter") || !strings.Contains(stderr, "-target-config=") {
			t.Fatalf("adapter %q: stderr = %q, want unknown-adapter error with -target-config= guidance", adapter, stderr)
		}
		if !strings.Contains(stderr, "examples/<name>/<name>.yaml") {
			t.Fatalf("adapter %q: stderr = %q, want examples/<name>/<name>.yaml guidance", adapter, stderr)
		}
	}
}

func TestDeterminePhaseFakeAdapterKeepsRecordScan(t *testing.T) {
	dir := t.TempDir()
	trial := NewBaseTrial(1, dir, "/bin/true", "fake")
	adapter := NewFakeAdapter()
	runID := trial.RunID()

	cases := []struct {
		name   string
		record string
		want   string
	}{
		{name: "empty", record: "", want: "before-start"},
		{name: "no start", record: "ack 1-0\n", want: "before-start"},
		{name: "start", record: "start " + runID + "\n", want: "in-start"},
		{name: "middle", record: "start " + runID + "\nmiddle " + runID + "\n", want: "in-middle"},
		{name: "end", record: "start " + runID + "\nmiddle " + runID + "\nend " + runID + "\n", want: "after-end"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if err := os.WriteFile(trial.Record(), []byte(tc.record), 0o644); err != nil {
				t.Fatal(err)
			}
			if got := determinePhase(adapter, trial); got != tc.want {
				t.Fatalf("fake phase = %q, want %q", got, tc.want)
			}
		})
	}
}

func TestDeterminePhaseYAMLUsesAckState(t *testing.T) {
	dir := t.TempDir()
	trial := NewBaseTrial(1, dir, "/bin/true", "toykv")
	y := &YAMLAdapter{cfg: yamlTarget{
		Name: "toykv",
		Workload: yamlWorkload{
			WaitFirstAck: true,
			HTTP:         yamlHTTP{URL: "http://127.0.0.1/k/${key}"},
			Ack:          yamlAck{Record: "ack ${key}\n"},
		},
		Check: yamlCheck{ForEach: "ack"},
	}}

	if got := determinePhase(y, trial); got != "pre-ack" {
		t.Fatalf("empty YAML record phase = %q, want pre-ack", got)
	}
	if got := determinePhase(y, trial); got == "before-start" {
		t.Fatal("YAML phase must not fall back to before-start")
	}

	if err := os.WriteFile(trial.Record(), []byte("ack 1-0\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	if got := determinePhase(y, trial); got != "post-ack" {
		t.Fatalf("acked YAML record phase = %q, want post-ack", got)
	}
	if got := determinePhase(y, trial); got == "before-start" {
		t.Fatal("YAML phase must not fall back to before-start")
	}

	noAck := &YAMLAdapter{cfg: yamlTarget{Name: "plain"}}
	if err := os.WriteFile(trial.Record(), []byte("start leftover\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	if got := determinePhase(noAck, trial); got != "" {
		t.Fatalf("YAML target without ack log phase = %q, want empty", got)
	}
	if got := determinePhase(noAck, trial); got == "before-start" {
		t.Fatal("YAML phase must not fall back to before-start")
	}
}

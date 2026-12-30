package engine

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"syscall"
	"testing"
	"time"
)

func TestDEFER1ControlContextCancellationCleansTempAndChild(t *testing.T) {
	pidFile := filepath.Join(t.TempDir(), "child.pid")
	cfg := `
name: ctl-cancel
binary:
  default: /bin/sh
check:
  command:
    command: ["/bin/sh", "-c", "echo $$ > ` + pidFile + `; exec /bin/sleep 30"]
    as: out
    contains: NEVER
  rules:
    - if: {out_hits: {eq: 0}}
      verdict: FAIL
controls:
  slow:
    expect_verdict: FAIL
`
	y, err := LoadYAMLTarget(writeYAML(t, cfg))
	if err != nil {
		t.Fatal(err)
	}

	t.Run("pre-cancelled context creates no temp dir", func(t *testing.T) {
		tmpRoot := t.TempDir()
		t.Setenv("TMPDIR", tmpRoot)
		ctx, cancel := context.WithCancel(context.Background())
		cancel()
		err := y.RunControlContext(ctx, "slow", 1, "/bin/sh")
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("err = %v; want context.Canceled", err)
		}
		matches, _ := filepath.Glob(filepath.Join(tmpRoot, "fuss-ctl-*"))
		if len(matches) != 0 {
			t.Fatalf("leftover fuss-ctl temp dirs: %v", matches)
		}
	})

	t.Run("mid-control cancel reaps child and removes temp dir", func(t *testing.T) {
		tmpRoot := t.TempDir()
		t.Setenv("TMPDIR", tmpRoot)
		ctx, cancel := context.WithCancel(context.Background())
		done := make(chan error, 1)
		go func() {
			done <- y.RunControlContext(ctx, "slow", 2, "/bin/sh")
		}()

		deadline := time.Now().Add(3 * time.Second)
		var childPID int
		for time.Now().Before(deadline) {
			b, err := os.ReadFile(pidFile)
			if err == nil {
				if p, perr := strconv.Atoi(strings.TrimSpace(string(b))); perr == nil && p > 0 {
					childPID = p
					break
				}
			}
			time.Sleep(10 * time.Millisecond)
		}
		if childPID == 0 {
			cancel()
			t.Fatal("control child never wrote pid file")
		}
		cancel()
		select {
		case err := <-done:
			if !errors.Is(err, context.Canceled) {
				t.Fatalf("err = %v; want context.Canceled", err)
			}
		case <-time.After(3 * time.Second):
			t.Fatal("RunControlContext did not return promptly after cancel")
		}
		// Child process must be reaped and fuss-ctl-* temp dir removed.
		if alive, _ := inspectProc(childPID); alive {
			_ = syscall.Kill(-childPID, syscall.SIGKILL)
			t.Fatalf("control child pid %d still alive after cancel", childPID)
		}
		matches, _ := filepath.Glob(filepath.Join(tmpRoot, "fuss-ctl-*"))
		if len(matches) != 0 {
			t.Fatalf("leftover fuss-ctl temp dirs: %v", matches)
		}
	})
}

func TestDEFER1ControlSIGTERMExits143AndCleansUp(t *testing.T) {
	if testing.Short() {
		t.Skip("skipping subprocess build in short mode")
	}
	bin := filepath.Join(t.TempDir(), "fuss-bin")
	build := exec.Command("go", "build", "-o", bin, ".")
	if out, err := build.CombinedOutput(); err != nil {
		t.Fatalf("go build: %v\n%s", err, out)
	}
	tmpRoot := t.TempDir()
	pidFile := filepath.Join(t.TempDir(), "ctl.pid")
	cfg := writeYAML(t, `
name: ctl-sigterm
binary:
  default: /bin/sh
check:
  command:
    command: ["/bin/sh", "-c", "echo $$ > `+pidFile+`; exec /bin/sleep 30"]
    as: out
    contains: NEVER
  rules:
    - if: {out_hits: {eq: 0}}
      verdict: FAIL
controls:
  slow:
    expect_verdict: FAIL
`)
	cmd := exec.Command(bin, "-target-config", cfg, "-control", "slow")
	cmd.Env = append(os.Environ(), "TMPDIR="+tmpRoot)
	var stderr bytes.Buffer
	cmd.Stderr = &stderr
	if err := cmd.Start(); err != nil {
		t.Fatal(err)
	}
	deadline := time.Now().Add(5 * time.Second)
	var childPID int
	for time.Now().Before(deadline) {
		b, err := os.ReadFile(pidFile)
		if err == nil {
			if p, perr := strconv.Atoi(strings.TrimSpace(string(b))); perr == nil && p > 0 {
				childPID = p
				break
			}
		}
		time.Sleep(20 * time.Millisecond)
	}
	if childPID == 0 {
		_ = cmd.Process.Kill()
		_ = cmd.Wait()
		t.Fatalf("control child never started; stderr=%s", stderr.String())
	}
	if err := cmd.Process.Signal(syscall.SIGTERM); err != nil {
		t.Fatal(err)
	}
	err := cmd.Wait()
	var exitErr *exec.ExitError
	if !errors.As(err, &exitErr) || exitErr.ExitCode() != 143 {
		t.Fatalf("wait err=%v (stderr=%q); want exit 143", err, stderr.String())
	}
	if alive, _ := inspectProc(childPID); alive {
		_ = syscall.Kill(-childPID, syscall.SIGKILL)
		t.Fatalf("control child pid %d leaked after SIGTERM", childPID)
	}
	if matches, _ := filepath.Glob(filepath.Join(tmpRoot, "fuss-ctl-*")); len(matches) != 0 {
		t.Fatalf("fuss-ctl-* temp dirs leaked after SIGTERM: %v", matches)
	}
}

func TestDEFER3BundleEvidenceOmitZero(t *testing.T) {
	empty := replayBundle{Format: 1, Verdict: "PASS"}
	raw, err := json.Marshal(empty)
	if err != nil {
		t.Fatal(err)
	}
	if bytes.Contains(raw, []byte(`"evidence"`)) {
		t.Fatalf("empty bundleEvidence should be omitted, got %s", raw)
	}

	nonEmpty := replayBundle{
		Format:   1,
		Verdict:  "PASS",
		Evidence: bundleEvidence{Topology: []TopologyNode{{I: 0, ID: "node_0", PID: 123}}},
	}
	raw2, err := json.Marshal(nonEmpty)
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Contains(raw2, []byte(`"evidence":{"topology":[`)) {
		t.Fatalf("non-empty bundleEvidence missing from %s", raw2)
	}
}

func TestDEFER4StrictYAMLEdgeCases(t *testing.T) {
	t.Run("trailing yaml documents rejected", func(t *testing.T) {
		cases := []struct {
			name string
			body string
		}{
			{"second mapping doc", "name: ok\n---\nextra: 1\n"},
			{"bare trailing separator", "name: ok\n---\n"},
			{"trailing separator with comment", "name: ok\n---\n# comment\n"},
		}
		for _, tc := range cases {
			t.Run(tc.name, func(t *testing.T) {
				var cfg yamlTarget
				if err := unmarshalStrictYAML([]byte(tc.body), &cfg); err == nil {
					t.Fatalf("unmarshalStrictYAML(%q) succeeded; want error", tc.body)
				}
			})
		}
	})

	t.Run("yamlFlag rejects unrecognized scalars", func(t *testing.T) {
		for _, bad := range []string{"maybe", "tru", "2", "enabled", "on", "off"} {
			cfg := "name: bad\ntopology:\n  nodes: 1\n  start: [/bin/sleep, '1']\ncheck:\n  all_nodes_ready: " + bad + "\n"
			if _, err := LoadYAMLTarget(writeYAML(t, cfg)); err == nil {
				t.Fatalf("yamlFlag accepted unrecognized scalar %q", bad)
			}
		}
		for _, good := range []string{"true", "false", "yes", "no", "1", "0", "{}"} {
			cfg := "name: ok\ntopology:\n  nodes: 1\n  start: [/bin/sleep, '1']\ncheck:\n  all_nodes_ready: " + good + "\n"
			if _, err := LoadYAMLTarget(writeYAML(t, cfg)); err != nil {
				t.Fatalf("yamlFlag rejected valid scalar %q: %v", good, err)
			}
		}
	})
}

func TestDEFER7BundleAuxiliaryValidationAndReplayPrefix(t *testing.T) {
	scenario := writeYAML(t, `
name: aux-check
binary:
  default: /bin/sh
topology:
  nodes: 1
  start: [/bin/sleep, "5"]
nemesis:
  duration: 1s
  interval: 1s
  quiet_period: 1s
  actions:
    - type: heal_all
`)
	makeBundle := func(t *testing.T) string {
		t.Helper()
		dir := filepath.Join(t.TempDir(), "bundle")
		facts := replayFacts{
			Verdict:    "FAIL",
			HasNemesis: true,
			Nemesis:    []NemesisEvent{{TimestampNS: 100, Action: "heal_all"}},
			HasHistory: true,
		}
		if err := writeReplayBundle(dir, scenario, "/bin/sh", "aux-check", 1, facts); err != nil {
			t.Fatal(err)
		}
		return dir
	}

	t.Run("valid bundle passes openReplayBundle and records nemesis checksum", func(t *testing.T) {
		dir := makeBundle(t)
		b, err := openReplayBundle(dir)
		if err != nil {
			t.Fatalf("openReplayBundle valid: %v", err)
		}
		if b.NemesisEventsSHA256 == "" {
			t.Fatal("expected nemesis_events_sha256 to be populated")
		}
	})

	t.Run("tampered nemesis_events.json rejected by checksum", func(t *testing.T) {
		dir := makeBundle(t)
		if err := os.WriteFile(filepath.Join(dir, "nemesis_events.json"), []byte("[]\n"), 0o644); err != nil {
			t.Fatal(err)
		}
		if _, err := openReplayBundle(dir); err == nil || !strings.Contains(err.Error(), "nemesis_events.json checksum") {
			t.Fatalf("err = %v; want nemesis_events.json checksum mismatch", err)
		}
	})

	t.Run("truncated history.jsonl rejected on openReplayBundle", func(t *testing.T) {
		dir := makeBundle(t)
		if err := os.WriteFile(filepath.Join(dir, "history.jsonl"), []byte(`{"process":1,"op":"put"`), 0o644); err != nil {
			t.Fatal(err)
		}
		if _, err := openReplayBundle(dir); err == nil || !strings.Contains(err.Error(), "history.jsonl") {
			t.Fatalf("err = %v; want history.jsonl error", err)
		}
	})

	t.Run("legacy bundle without nemesis_events_sha256 remains compatible", func(t *testing.T) {
		dir := makeBundle(t)
		b, err := loadReplayBundle(dir)
		if err != nil {
			t.Fatal(err)
		}
		b.NemesisEventsSHA256 = ""
		body, _ := json.MarshalIndent(b, "", "  ")
		if err := os.WriteFile(filepath.Join(dir, "bundle.json"), body, 0o644); err != nil {
			t.Fatal(err)
		}
		if _, err := openReplayBundle(dir); err != nil {
			t.Fatalf("legacy bundle rejected: %v", err)
		}
	})

	t.Run("loadNemesisEvents validates events and omits shrink prefix", func(t *testing.T) {
		dir := t.TempDir()
		badCases := []struct {
			name string
			body string
		}{
			{"invalid json", "{"},
			{"negative timestamp", `[{"timestamp_ns":-1,"action":"heal_all"}]`},
			{"empty run_command cmd", `[{"timestamp_ns":1,"action":"run_command","phase":"inject"}]`},
			{"empty heal_cmd", `[{"timestamp_ns":1,"action":"run_command","phase":"heal"}]`},
			{"bad phase", `[{"timestamp_ns":1,"action":"run_command","phase":"bogus","cmd":["/bin/sh"]}]`},
		}
		for _, tc := range badCases {
			t.Run(tc.name, func(t *testing.T) {
				if err := os.WriteFile(filepath.Join(dir, "nemesis_events.json"), []byte(tc.body), 0o644); err != nil {
					t.Fatal(err)
				}
				_, err := loadNemesisEvents(dir)
				if err == nil {
					t.Fatalf("loadNemesisEvents(%s) succeeded; want error", tc.name)
				}
				if strings.Contains(err.Error(), "shrink bundle:") {
					t.Fatalf("loadNemesisEvents leaked shrink prefix: %v", err)
				}
			})
		}
	})

	t.Run("DEFER-9 replaySavedBundle error uses replay prefix not shrink prefix", func(t *testing.T) {
		dir := makeBundle(t)
		// Strip nemesis_events_sha256 so openReplayBundle succeeds and replaySavedBundle hits loadNemesisEvents.
		b, err := loadReplayBundle(dir)
		if err != nil {
			t.Fatal(err)
		}
		b.NemesisEventsSHA256 = ""
		body, _ := json.MarshalIndent(b, "", "  ")
		if err := os.WriteFile(filepath.Join(dir, "bundle.json"), body, 0o644); err != nil {
			t.Fatal(err)
		}
		if err := os.Remove(filepath.Join(dir, "nemesis_events.json")); err != nil {
			t.Fatal(err)
		}
		oldStderr := os.Stderr
		r, w, err := os.Pipe()
		if err != nil {
			t.Fatal(err)
		}
		os.Stderr = w
		code := replaySavedBundle(dir, "", false, 1, false, 0)
		_ = w.Close()
		os.Stderr = oldStderr
		var buf bytes.Buffer
		_, _ = buf.ReadFrom(r)
		_ = r.Close()
		if code != exitSetup {
			t.Fatalf("replaySavedBundle exit = %d; want %d", code, exitSetup)
		}
		out := buf.String()
		if !strings.Contains(out, "replay bundle: nemesis_events.json:") || strings.Contains(out, "shrink bundle:") {
			t.Fatalf("stderr = %q; want replay bundle prefix without shrink bundle", out)
		}
	})
}

func TestDEFER9T4LeaderWipeUsesPerTrialNodeFile(t *testing.T) {
	path := filepath.Join("examples", "t4", "t4-leader-wipe-mode-b.yaml")
	a, err := LoadYAMLTarget(path)
	if err != nil {
		t.Fatal(err)
	}
	if a.cfg.Nemesis.NodeFile != "${dir}/leader_node" {
		t.Fatalf("t4-leader-wipe-mode-b node_file = %q; want ${dir}/leader_node", a.cfg.Nemesis.NodeFile)
	}
}

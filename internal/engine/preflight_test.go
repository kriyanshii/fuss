package engine

import (
	"errors"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

const missingKVCLIScenario = `
name: missing-kvcli
binary:
  default: sh
topology:
  nodes: 1
  start:
    - /bin/sh
    - -c
    - |
      echo READY > "${data_dir}/ready"
      sleep 60
  ready: {file: "${data_dir}/ready", contains: READY, timeout: 2s}
  stop_grace: 100ms
nemesis:
  warmup: 10ms
  duration: 50ms
  interval: 50ms
  quiet_period: 10ms
  actions:
    - { type: pause_node, target: "0", pause_duration: 10ms }
workload:
  driver: exec_op
  workers: 1
  rate: 10
  keyspace: 1
  timeout: 200ms
  targets: "${client_addrs}"
  exec:
    put: ["./kvcli.sh", "put", "${target}", "${key}", "${value}"]
    get: ["./kvcli.sh", "get", "${target}", "${key}"]
check:
  set: {}
`

func TestPreflightWorkloadExecutableSkipsTemplates(t *testing.T) {
	if err := preflightWorkloadExecutable("workload.exec.put", "{{binary}}"); err != nil {
		t.Fatalf("templated argv[0] should skip: %v", err)
	}
	if err := preflightWorkloadExecutable("workload.exec.put", ""); err != nil {
		t.Fatalf("empty argv[0] should skip: %v", err)
	}
}

func TestPreflightWorkloadExecutableMissingAndPermission(t *testing.T) {
	dir := t.TempDir()
	t.Chdir(dir)
	err := preflightWorkloadExecutable("workload.exec.put", "./kvcli.sh")
	if err == nil || !strings.Contains(err.Error(), "./kvcli.sh") || !strings.Contains(err.Error(), dir) {
		t.Fatalf("missing script: %v", err)
	}
	script := filepath.Join(dir, "kvcli.sh")
	if err := os.WriteFile(script, []byte("#!/bin/sh\nexit 0\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	err = preflightWorkloadExecutable("workload.exec.put", "./kvcli.sh")
	if err == nil || !strings.Contains(err.Error(), "./kvcli.sh") {
		t.Fatalf("non-executable: %v", err)
	}
	if err := os.Chmod(script, 0o755); err != nil {
		t.Fatal(err)
	}
	if err := preflightWorkloadExecutable("workload.exec.put", "./kvcli.sh"); err != nil {
		t.Fatalf("executable script: %v", err)
	}
}

func TestPreflightWorkloadExecutableAnchorRelativeTo(t *testing.T) {
	root := t.TempDir()
	if err := os.MkdirAll(filepath.Join(root, "examples/rqlite"), 0o755); err != nil {
		t.Fatal(err)
	}
	script := filepath.Join(root, "examples/rqlite/kv-op.sh")
	if err := os.WriteFile(script, []byte("#!/bin/sh\nexit 0\n"), 0o755); err != nil {
		t.Fatal(err)
	}
	away := t.TempDir()
	t.Chdir(away)
	got := anchorRelativeTo("examples/rqlite/kv-op.sh", root)
	if got != script {
		t.Fatalf("anchor = %s want %s", got, script)
	}
	if _, err := exec.LookPath(got); err != nil {
		t.Fatalf("LookPath after anchor: %v", err)
	}
}

func TestPreflightWorkloadExecsCollectsFields(t *testing.T) {
	y := &YAMLAdapter{cfg: yamlTarget{
		Workload: yamlWorkload{
			Driver: "exec_op",
			Exec: yamlExecWorkload{
				Put:         []string{"/bin/true", "put"},
				Get:         []string{"/bin/true", "get"},
				TransferCmd: []string{"{{templated}}", "x"},
			},
		},
	}}
	if err := y.preflightWorkloadExecs(); err != nil {
		t.Fatalf("preflight: %v", err)
	}
	y.cfg.Workload.Exec.Put = []string{"./missing-put", "put"}
	err := y.preflightWorkloadExecs()
	if err == nil || !strings.Contains(err.Error(), "workload.exec.put") || !strings.Contains(err.Error(), "./missing-put") {
		t.Fatalf("want put field error, got %v", err)
	}
}

func TestReplayBundleMissingKVCLIExitsSetup(t *testing.T) {
	bin := buildFuss(t)
	root := t.TempDir()
	bundle := filepath.Join(root, "bundle")
	if err := writeReplayBundle(bundle, writeYAML(t, missingKVCLIScenario), "/bin/sh", "missing-kvcli", 1, replayFacts{
		Verdict:        "FAIL",
		HasNemesis:     true,
		Nemesis:        []NemesisEvent{{TimestampNS: int64(time.Millisecond), Action: "pause_node", Targets: []string{"node_0"}, Details: "scope=single pause_duration=10ms"}},
		FailureSummary: "FAIL\n",
	}); err != nil {
		t.Fatal(err)
	}
	moved := filepath.Join(root, "moved")
	if err := os.Rename(bundle, moved); err != nil {
		t.Fatal(err)
	}
	cmd := exec.Command(bin, "-replay-bundle", ".")
	cmd.Dir = moved
	out, err := cmd.CombinedOutput()
	var ee *exec.ExitError
	if !errors.As(err, &ee) || ee.ExitCode() != exitSetup {
		t.Fatalf("exit %v (want %d)\n%s", err, exitSetup, out)
	}
	text := string(out)
	if !strings.Contains(text, "./kvcli.sh") {
		t.Fatalf("stderr missing ./kvcli.sh:\n%s", text)
	}
	if !strings.Contains(text, moved) {
		t.Fatalf("stderr missing cwd %s:\n%s", moved, text)
	}
	if strings.Contains(text, "no_acknowledged_writes") {
		t.Fatalf("should fail before trial workload:\n%s", text)
	}
}

func TestReplayBundleKVCLIPresentPassesPreflight(t *testing.T) {
	bin := buildFuss(t)
	root := t.TempDir()
	bundle := filepath.Join(root, "bundle")
	if err := writeReplayBundle(bundle, writeYAML(t, missingKVCLIScenario), "/bin/sh", "missing-kvcli", 1, replayFacts{
		Verdict:        "FAIL",
		HasNemesis:     true,
		Nemesis:        []NemesisEvent{{TimestampNS: int64(time.Millisecond), Action: "pause_node", Targets: []string{"node_0"}, Details: "scope=single pause_duration=10ms"}},
		FailureSummary: "FAIL\n",
	}); err != nil {
		t.Fatal(err)
	}
	moved := filepath.Join(root, "moved")
	if err := os.Rename(bundle, moved); err != nil {
		t.Fatal(err)
	}
	script := filepath.Join(moved, "kvcli.sh")
	if err := os.WriteFile(script, []byte("#!/bin/sh\nexit 0\n"), 0o755); err != nil {
		t.Fatal(err)
	}
	y, err := LoadYAMLTarget(filepath.Join(moved, "scenario.yaml"))
	if err != nil {
		t.Fatal(err)
	}
	t.Chdir(moved)
	if err := y.preflightWorkloadExecs(); err != nil {
		t.Fatalf("preflight with present kvcli.sh: %v", err)
	}
	// Subprocess also gets past the early preflight (may later fail replay match).
	cmd := exec.Command(bin, "-replay-bundle", ".")
	cmd.Dir = moved
	out, err := cmd.CombinedOutput()
	text := string(out)
	if strings.Contains(text, "executable \"./kvcli.sh\" not available") {
		t.Fatalf("preflight still failed:\n%s", text)
	}
	if err != nil {
		var ee *exec.ExitError
		if !errors.As(err, &ee) {
			t.Fatalf("run: %v\n%s", err, text)
		}
	}
}

func TestReplayBundleNonExecutableKVCLIExitsSetup(t *testing.T) {
	bin := buildFuss(t)
	root := t.TempDir()
	bundle := filepath.Join(root, "bundle")
	if err := writeReplayBundle(bundle, writeYAML(t, missingKVCLIScenario), "/bin/sh", "missing-kvcli", 1, replayFacts{
		Verdict:        "FAIL",
		HasNemesis:     true,
		Nemesis:        []NemesisEvent{{TimestampNS: int64(time.Millisecond), Action: "pause_node", Targets: []string{"node_0"}, Details: "scope=single pause_duration=10ms"}},
		FailureSummary: "FAIL\n",
	}); err != nil {
		t.Fatal(err)
	}
	moved := filepath.Join(root, "moved")
	if err := os.Rename(bundle, moved); err != nil {
		t.Fatal(err)
	}
	script := filepath.Join(moved, "kvcli.sh")
	if err := os.WriteFile(script, []byte("#!/bin/sh\nexit 0\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	cmd := exec.Command(bin, "-replay-bundle", ".")
	cmd.Dir = moved
	out, err := cmd.CombinedOutput()
	var ee *exec.ExitError
	if !errors.As(err, &ee) || ee.ExitCode() != exitSetup {
		t.Fatalf("exit %v (want %d)\n%s", err, exitSetup, out)
	}
	if !strings.Contains(string(out), "./kvcli.sh") {
		t.Fatalf("stderr:\n%s", out)
	}
}

func TestReplayBundleAnchoredHelperPassesPreflight(t *testing.T) {
	src := buildFuss(t)
	root := t.TempDir()
	fussDir := filepath.Join(root, "bin")
	if err := os.MkdirAll(filepath.Join(fussDir, "examples/rqlite"), 0o755); err != nil {
		t.Fatal(err)
	}
	bin := filepath.Join(fussDir, "fuss")
	data, err := os.ReadFile(src)
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(bin, data, 0o755); err != nil {
		t.Fatal(err)
	}
	helper := filepath.Join(fussDir, "examples/rqlite/kv-op.sh")
	if err := os.WriteFile(helper, []byte("#!/bin/sh\nexit 0\n"), 0o755); err != nil {
		t.Fatal(err)
	}
	scenario := strings.ReplaceAll(missingKVCLIScenario, "./kvcli.sh", "examples/rqlite/kv-op.sh")
	bundle := filepath.Join(root, "bundle")
	if err := writeReplayBundle(bundle, writeYAML(t, scenario), "/bin/sh", "missing-kvcli", 1, replayFacts{
		Verdict:        "FAIL",
		HasNemesis:     true,
		Nemesis:        []NemesisEvent{{TimestampNS: int64(time.Millisecond), Action: "pause_node", Targets: []string{"node_0"}, Details: "scope=single pause_duration=10ms"}},
		FailureSummary: "FAIL\n",
	}); err != nil {
		t.Fatal(err)
	}
	moved := filepath.Join(root, "moved")
	if err := os.Rename(bundle, moved); err != nil {
		t.Fatal(err)
	}
	cmd := exec.Command(bin, "-replay-bundle", ".")
	cmd.Dir = moved
	out, err := cmd.CombinedOutput()
	text := string(out)
	if strings.Contains(text, "executable \"examples/rqlite/kv-op.sh\" not available") {
		t.Fatalf("anchored helper failed preflight:\n%s", text)
	}
	if err != nil {
		var ee *exec.ExitError
		if !errors.As(err, &ee) {
			t.Fatalf("run: %v\n%s", err, text)
		}
	}
}

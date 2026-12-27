package ursula_test

import (
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"

	"github.com/kriyanshii/fuss/internal/engine"
)

func TestScenariosLoad(t *testing.T) {
	for _, name := range []string{
		"scenario_ursula.yaml",
		"scenario_ursula_partition.yaml",
		"scenario_ursula_crashfs_always.yaml",
		"scenario_ursula_crashfs_never.yaml",
		"scenario_ursula_protocol.yaml",
	} {
		t.Run(name, func(t *testing.T) {
			if _, err := engine.LoadYAMLTarget(name); err != nil {
				t.Fatal(err)
			}
		})
	}
}

func TestPartitionScenarioUsesBlackholeCutLink(t *testing.T) {
	raw, err := os.ReadFile("scenario_ursula_partition.yaml")
	if err != nil {
		t.Fatal(err)
	}
	text := string(raw)
	if !strings.Contains(text, "type: cut_link") || !strings.Contains(text, "mode: blackhole") {
		t.Fatal("partition scenario must use cut_link blackhole")
	}
	if strings.Contains(text, "mode: reset") {
		t.Fatal("partition scenario must not use reset cuts")
	}
	if !strings.Contains(text, "proxy_mode: per_node_owned") {
		t.Fatal("partition scenario must use per_node_owned")
	}
}

func TestVerifyConvergenceScriptRejectsUnexpandedPlaceholders(t *testing.T) {
	cmd := exec.Command("/bin/sh", "scripts/verify-convergence.sh", "${dir}", "${i}")
	out, err := cmd.CombinedOutput()
	if err == nil {
		t.Fatalf("expected unexpanded placeholder rejection, got success: %s", out)
	}
	if !strings.Contains(string(out), "unexpanded placeholder") {
		t.Fatalf("unexpected placeholder error: %s", out)
	}
}

func TestProtocolScenarioDisablesPorcupine(t *testing.T) {
	raw, err := os.ReadFile("scenario_ursula_protocol.yaml")
	if err != nil {
		t.Fatal(err)
	}
	text := string(raw)
	if strings.Contains(text, "porcupine:") {
		t.Fatal("protocol scenario must disable KV Porcupine")
	}
	if !strings.Contains(text, "kind: invariants") || !strings.Contains(text, "-mode") || !strings.Contains(text, "protocol") {
		t.Fatal("protocol scenario must run protocol mode and invariants")
	}
}

func TestWorkerBinaryBuilds(t *testing.T) {
	bin := filepath.Join(t.TempDir(), "ursulaworker")
	build := exec.Command("go", "build", "-o", bin, "./cmd/ursulaworker")
	if out, err := build.CombinedOutput(); err != nil {
		t.Fatalf("go build: %v\n%s", err, out)
	}
}

func TestStartScriptExecsUrsula(t *testing.T) {
	raw, err := os.ReadFile("scripts/start-node.sh")
	if err != nil {
		t.Fatal(err)
	}
	text := string(raw)
	if !strings.Contains(text, `exec "$binary" server --config "$cfg"`) {
		t.Fatal("start script must exec ursula")
	}
	if strings.Contains(text, `${data_dir}/ursula`) {
		t.Fatal("config must not be written under data_dir")
	}
	if !strings.Contains(text, `URSULA_WAL_FSYNC`) || !strings.Contains(text, `--fsync`) {
		t.Fatal("start script must accept URSULA_WAL_FSYNC and --fsync")
	}
}

func TestStartScriptRejectsInvalidFsync(t *testing.T) {
	cmd := exec.Command("/bin/sh", "scripts/start-node.sh",
		"0", t.TempDir(), t.TempDir(), "/bin/true",
		"1", "2", "3", "4",
		"127.0.0.1:1", "127.0.0.1:2", "127.0.0.1:3",
		"127.0.0.1:4", "127.0.0.1:5", "127.0.0.1:6",
		"--fsync", "sometimes",
	)
	out, err := cmd.CombinedOutput()
	if err == nil {
		t.Fatalf("expected invalid fsync rejection, got success: %s", out)
	}
	if !strings.Contains(string(out), "never or always") {
		t.Fatalf("unexpected fsync error: %s", out)
	}
}

package nats_test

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
		"scenario_nats_partition.yaml",
		"scenario_nats_faults.yaml",
		"scenario_nats_crashfs.yaml",
	} {
		t.Run(name, func(t *testing.T) {
			if _, err := engine.LoadYAMLTarget(name); err != nil {
				t.Fatal(err)
			}
		})
	}
}

func TestPartitionScenarioUsesBlackholeCutLink(t *testing.T) {
	raw, err := os.ReadFile("scenario_nats_partition.yaml")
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
	cmd := exec.Command("/bin/sh", "scripts/verify-convergence.sh", "${dir}/acked_kv.txt", "${dir}", "${dir}")
	out, err := cmd.CombinedOutput()
	if err == nil {
		t.Fatalf("expected unexpanded placeholder rejection, got success: %s", out)
	}
	if !strings.Contains(string(out), "unexpanded placeholder") {
		t.Fatalf("unexpected placeholder error: %s", out)
	}
}

func TestWorkerBinaryBuilds(t *testing.T) {
	bin := filepath.Join(t.TempDir(), "natsworker")
	build := exec.Command("go", "build", "-o", bin, "./worker")
	if out, err := build.CombinedOutput(); err != nil {
		t.Fatalf("go build: %v\n%s", err, out)
	}
}

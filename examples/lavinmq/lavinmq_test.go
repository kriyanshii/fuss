package lavinmq_test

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
		"scenario_lavinmq.yaml",
		"scenario_lavinmq_partition.yaml",
		"scenario_lavinmq_crashfs.yaml",
		"scenario_lavinmq_crashfs_eio.yaml",
		"scenario_lavinmq_corrupt.yaml",
	} {
		t.Run(name, func(t *testing.T) {
			if _, err := engine.LoadYAMLTarget(name); err != nil {
				t.Fatal(err)
			}
		})
	}
}

func TestBaseScenarioIsZeroFault(t *testing.T) {
	raw, err := os.ReadFile("scenario_lavinmq.yaml")
	if err != nil {
		t.Fatal(err)
	}
	text := string(raw)
	if strings.Contains(text, "type: cut_link") || strings.Contains(text, "type: kill_node") || strings.Contains(text, "type: power_cut") {
		t.Fatal("base scenario must stay zero-fault")
	}
	if !strings.Contains(text, "crash_fs: false") {
		t.Fatal("macOS base scenario must leave crash_fs off")
	}
	if !strings.Contains(text, "proxy_mode: per_node_owned") {
		t.Fatal("base scenario must use per_node_owned")
	}
}

func TestVerifyScriptRejectsUnexpandedPlaceholders(t *testing.T) {
	cmd := exec.Command("/bin/sh", "scripts/verify-confirmed-messages.sh", "${dir}")
	out, err := cmd.CombinedOutput()
	if err == nil {
		t.Fatalf("expected unexpanded placeholder rejection, got success: %s", out)
	}
	if !strings.Contains(string(out), "unexpanded placeholder") {
		t.Fatalf("unexpected placeholder error: %s", out)
	}
}

func TestWorkerBinaryBuilds(t *testing.T) {
	bin := filepath.Join(t.TempDir(), "lavinmqworker")
	build := exec.Command("go", "build", "-o", bin, "./cmd/lavinmqworker")
	if out, err := build.CombinedOutput(); err != nil {
		t.Fatalf("go build: %v\n%s", err, out)
	}
}

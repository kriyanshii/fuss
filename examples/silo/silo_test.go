package silo_test

import (
	"os/exec"
	"strings"
	"testing"

	"github.com/kriyanshii/fuss/internal/engine"
)

func TestScenariosLoad(t *testing.T) {
	for _, name := range []string{
		"scenario_silo.yaml",
		"scenario_silo_crashfs.yaml",
		"scenario_silo_storage_faults.yaml",
		"scenario_silo_client_process.yaml",
	} {
		t.Run(name, func(t *testing.T) {
			if _, err := engine.LoadYAMLTarget(name); err != nil {
				t.Fatal(err)
			}
		})
	}
}

func TestVerifyConvergenceScriptRejectsUnexpandedPlaceholders(t *testing.T) {
	cmd := exec.Command("/bin/sh", "scripts/verify-convergence.sh", "${dir}", "${addr}")
	out, err := cmd.CombinedOutput()
	if err == nil {
		t.Fatalf("expected unexpanded placeholder rejection, got success: %s", out)
	}
	if !strings.Contains(string(out), "unexpanded placeholder") {
		t.Fatalf("unexpected placeholder error: %s", out)
	}
}

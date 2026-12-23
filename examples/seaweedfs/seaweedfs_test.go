package seaweedfs_test

import (
	"os"
	"os/exec"
	"path/filepath"
	"testing"

	"github.com/kriyanshii/fuss/internal/engine"
)

func TestThreeFilerYAMLLoads(t *testing.T) {
	if _, err := engine.LoadYAMLTarget("seaweedfs-3filer.yaml"); err != nil {
		t.Fatal(err)
	}
}

func TestExistingSeaweedfsYAMLStillLoads(t *testing.T) {
	if _, err := engine.LoadYAMLTarget("seaweedfs.yaml"); err != nil {
		t.Fatal(err)
	}
}

func TestVerifyConvergenceCommandExitCodes(t *testing.T) {
	bin := filepath.Join(t.TempDir(), "seaweedworker")
	build := exec.Command("go", "build", "-o", bin, "./worker")
	if out, err := build.CombinedOutput(); err != nil {
		t.Fatalf("go build: %v\n%s", err, out)
	}

	acks := filepath.Join(t.TempDir(), "acked_kv.txt")
	if err := os.WriteFile(acks, []byte("k0 v1\n"), 0o644); err != nil {
		t.Fatal(err)
	}

	t.Run("empty_ack_log", func(t *testing.T) {
		empty := filepath.Join(t.TempDir(), "empty.txt")
		if err := os.WriteFile(empty, nil, 0o644); err != nil {
			t.Fatal(err)
		}
		cmd := exec.Command(bin, "-verify-convergence", "-ack-log", empty, "-filers", "127.0.0.1:1,127.0.0.1:2,127.0.0.1:3")
		if err := cmd.Run(); err == nil {
			t.Fatal("expected non-zero exit for empty ack log")
		}
	})
}

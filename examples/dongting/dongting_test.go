package dongting_test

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
		"scenario_dongting.yaml",
		"scenario_dongting_partition.yaml",
		"scenario_dongting_crashfs.yaml",
		"scenario_dongting_crashfs_eio.yaml",
	} {
		t.Run(name, func(t *testing.T) {
			if _, err := engine.LoadYAMLTarget(name); err != nil {
				t.Fatal(err)
			}
		})
	}
}

func TestPartitionScenarioUsesBlackholeCutLink(t *testing.T) {
	raw, err := os.ReadFile("scenario_dongting_partition.yaml")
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

func TestStartScriptKeepsConfigOutsideDataDir(t *testing.T) {
	raw, err := os.ReadFile("scripts/start-node.sh")
	if err != nil {
		t.Fatal(err)
	}
	text := string(raw)
	if !strings.Contains(text, `exec "$JAVA"`) {
		t.Fatal("start script must exec java Bootstrap")
	}
	if strings.Contains(text, `${data_dir}/dongting`) || strings.Contains(text, `"$data_dir/"`) {
		t.Fatal("config must not be written under data_dir")
	}
	if !strings.Contains(text, `electTimeout = 1500`) || !strings.Contains(text, `syncForce = true`) {
		t.Fatal("start script must set electTimeout=1500 and syncForce=true")
	}
}

func TestCodecHermetic(t *testing.T) {
	javac, err := exec.LookPath("javac")
	java, err2 := exec.LookPath("java")
	if home := os.Getenv("JAVA_HOME"); home != "" {
		javac = filepath.Join(home, "bin", "javac")
		java = filepath.Join(home, "bin", "java")
		err, err2 = nil, nil
	}
	if err != nil || err2 != nil {
		t.Skip("javac/java not available")
	}
	dir := t.TempDir()
	build := exec.Command(javac, "--release", "17", "-d", dir,
		"worker/src/dongtingworker/Codec.java",
		"worker/test/dongtingworker/CodecTest.java",
	)
	if out, err := build.CombinedOutput(); err != nil {
		t.Fatalf("javac: %v\n%s", err, out)
	}
	run := exec.Command(java, "-cp", dir, "dongtingworker.CodecTest")
	if out, err := run.CombinedOutput(); err != nil {
		t.Fatalf("CodecTest: %v\n%s", err, out)
	}
}

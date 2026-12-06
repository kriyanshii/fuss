package engine

import (
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
)

func TestFailedBundleSeedDir(t *testing.T) {
	if failedBundleSeedDir("/tmp/out", 4, "PASS") != "" {
		t.Fatal("PASS wrote a path")
	}
	if failedBundleSeedDir("", 4, "FAIL") != "" {
		t.Fatal("empty root wrote a path")
	}
	got := failedBundleSeedDir("/tmp/out", 4, "NONLINEARIZABLE")
	want := filepath.Join("/tmp/out", "seed-4")
	if got != want {
		t.Fatalf("path %s, want %s", got, want)
	}
	if failedBundleSeedDir("/tmp/out", 9, "UNKNOWN") == "" {
		t.Fatal("UNKNOWN skipped")
	}
}

func TestSaveFailedBundleFlags(t *testing.T) {
	if err := validateBundleFlags("/a", "/b", "", "", 1); err == nil || !strings.Contains(err.Error(), "cannot be set together") {
		t.Fatal(err)
	}
	if err := validateBundleFlags("/a", "", "/r", "", 1); err == nil {
		t.Fatal("save-bundle with replay-bundle was accepted")
	}
	if err := validateBundleFlags("", "/b", "/r", "", 1); err == nil {
		t.Fatal("save-failed-bundle with replay-bundle was accepted")
	}
	if err := validateBundleFlags("/a", "", "", "/s", 1); err == nil || !strings.Contains(err.Error(), "-shrink-bundle") {
		t.Fatal(err)
	}
	err := validateBundleFlags("/a", "", "", "", 3)
	if err == nil || err.Error() != "-save-bundle records one seed; -n must be 1" {
		t.Fatalf("save-bundle -n: %v", err)
	}
	if err := validateBundleFlags("", "/b", "", "", 10); err != nil {
		t.Fatal(err)
	}

	bin := buildFuss(t)
	cmd := exec.Command(bin, "-save-bundle", "a", "-save-failed-bundle", "b")
	out, err := cmd.CombinedOutput()
	var ee *exec.ExitError
	if !errors.As(err, &ee) || ee.ExitCode() != exitSetup {
		t.Fatalf("exit %v\n%s", err, out)
	}
	if !strings.Contains(string(out), "cannot be set together") {
		t.Fatalf("stderr/stdout:\n%s", out)
	}
}

func TestSaveFailedBundleSkipsPassWritesFail(t *testing.T) {
	buildRepkv(t)
	old := bundleRun
	oldJSON := jsonOut
	t.Cleanup(func() {
		bundleRun = old
		jsonOut = oldJSON
	})

	passDir := t.TempDir()
	jsonOut = false
	bundleRun = bundleCLI{failedDir: passDir}
	pass, err := LoadYAMLTarget("examples/repkv/repkv-http.yaml")
	if err != nil {
		t.Fatal(err)
	}
	if code := runAdapter(pass, "", 1, 2, true, ""); code != exitPass {
		t.Fatalf("passing seeds exit %d", code)
	}
	ents, err := os.ReadDir(passDir)
	if err != nil {
		t.Fatal(err)
	}
	if len(ents) != 0 {
		t.Fatalf("passing seeds wrote %v", ents)
	}

	bugDir := t.TempDir()
	jsonOut = true
	bundleRun = bundleCLI{failedDir: bugDir}
	bug, err := LoadYAMLTarget("examples/repkv/repkv-http-bug.yaml")
	if err != nil {
		t.Fatal(err)
	}
	code, stdout, stderr := captureOutput(t, func() int {
		return runAdapter(bug, "", 1, 2, true, "")
	})
	if code != exitFail {
		t.Fatalf("failing seeds exit %d\n%s\n%s", code, stdout, stderr)
	}
	if !strings.Contains(stderr, "first illegal:") {
		t.Fatalf("stderr missing failure slice:\n%s", stderr)
	}
	summary := summaryObject(t, stdout)
	raw, ok := summary["failed_bundles"].([]any)
	if !ok || len(raw) != 2 {
		t.Fatalf("failed_bundles %#v", summary["failed_bundles"])
	}
	for _, seed := range []int64{1, 2} {
		dir := filepath.Join(bugDir, fmt.Sprintf("seed-%d", seed))
		for _, name := range []string{"porcupine.html", "summary.txt", "history.jsonl", "nemesis_events.json", "history.edn", "scenario.yaml", "bundle.json", "target.log", "triage.json"} {
			st, err := os.Stat(filepath.Join(dir, name))
			if err != nil {
				t.Fatalf("%s/%s: %v", dir, name, err)
			}
			if name != "target.log" && st.Size() == 0 {
				t.Fatalf("%s/%s is empty", dir, name)
			}
		}
		b, err := openReplayBundle(dir)
		if err != nil {
			t.Fatal(err)
		}
		if b.Seed != seed || b.Verdict != "NONLINEARIZABLE" {
			t.Fatalf("seed %d bundle seed %d verdict %s", seed, b.Seed, b.Verdict)
		}
		sum, err := os.ReadFile(filepath.Join(dir, "summary.txt"))
		if err != nil {
			t.Fatal(err)
		}
		if !strings.Contains(string(sum), "NONLINEARIZABLE") || !strings.Contains(string(sum), "first illegal:") || !strings.Contains(string(sum), "nemesis:") {
			t.Fatalf("seed %d summary.txt:\n%s", seed, sum)
		}
		triageBody, err := os.ReadFile(filepath.Join(dir, "triage.json"))
		if err != nil {
			t.Fatal(err)
		}
		if len(triageBody) > triageMaxBytes {
			t.Fatalf("seed %d triage.json is %d bytes", seed, len(triageBody))
		}
		var triage triageDoc
		if err := json.Unmarshal(triageBody, &triage); err != nil {
			t.Fatal(err)
		}
		if triage.Verdict != "NONLINEARIZABLE" || triage.Seed != seed || triage.ReplayCommand != triageReplayCommand {
			t.Fatalf("seed %d triage %+v", seed, triage)
		}
		if len(triage.LogTails) != 3 {
			t.Fatalf("seed %d log tails %+v", seed, triage.LogTails)
		}
		for i, tail := range triage.LogTails {
			name := fmt.Sprintf("node_%d.log", i)
			if tail.Source != name {
				t.Fatalf("seed %d log tails %+v", seed, triage.LogTails)
			}
			if _, err := os.Stat(filepath.Join(dir, name)); err != nil {
				t.Fatalf("seed %d bundle missing %s: %v", seed, name, err)
			}
		}
		found := false
		for _, p := range raw {
			if p == dir {
				found = true
			}
		}
		if !found {
			t.Fatalf("summary missing %s in %#v", dir, raw)
		}
	}

	jsonOut = false
	humanDir := t.TempDir()
	bundleRun = bundleCLI{failedDir: humanDir}
	code, stdout, stderr = captureOutput(t, func() int {
		return runAdapter(bug, "", 1, 1, true, "")
	})
	if code != exitFail {
		t.Fatalf("human seed exit %d\n%s", code, stderr)
	}
	humanPath := filepath.Join(humanDir, "seed-1")
	if !strings.Contains(stdout, "failed bundle: "+humanPath) {
		t.Fatalf("stdout missing bundle path:\n%s", stdout)
	}
	if !strings.Contains(stdout, "first illegal:") {
		t.Fatalf("stdout missing failure slice:\n%s", stdout)
	}

	code, stdout, stderr = callCLI(t, "-replay-bundle", filepath.Join(bugDir, "seed-1"))
	if code != exitPass && code != exitFail {
		t.Fatalf("replay exit %d\n%s\n%s", code, stdout, stderr)
	}
	if !strings.Contains(stdout, "verdict: NONLINEARIZABLE") {
		t.Fatalf("replay output:\n%s", stdout)
	}
}

func TestSaveBundleKeepsTargetLogOnPass(t *testing.T) {
	old := bundleRun
	t.Cleanup(func() { bundleRun = old })
	dir := t.TempDir()
	bundleRun = bundleCLI{saveDir: dir}
	a, err := LoadYAMLTarget("testdata/yaml/steps/target.yaml")
	if err != nil {
		t.Fatal(err)
	}
	if code := runAdapter(a, "", 1, 1, true, ""); code != exitPass {
		t.Fatalf("exit %d", code)
	}
	logPath := filepath.Join(dir, "target.log")
	st, err := os.Stat(logPath)
	if err != nil {
		t.Fatal(err)
	}
	if st.IsDir() {
		t.Fatal("target.log is a directory")
	}
	if _, err := os.Stat(filepath.Join(dir, "scenario.yaml")); err != nil {
		t.Fatal(err)
	}
}

func buildFuss(t *testing.T) string {
	t.Helper()
	bin := filepath.Join(t.TempDir(), "fuss")
	cmd := exec.Command("go", "build", "-o", bin, ".")
	cmd.Stdout = os.Stdout
	cmd.Stderr = os.Stderr
	if err := cmd.Run(); err != nil {
		t.Fatal(err)
	}
	return bin
}

func buildRepkv(t *testing.T) {
	t.Helper()
	cmd := exec.Command("go", "build", "-o", "examples/repkv/repkv", "./examples/repkv")
	cmd.Stdout = os.Stdout
	cmd.Stderr = os.Stderr
	if err := cmd.Run(); err != nil {
		t.Fatal(err)
	}
}

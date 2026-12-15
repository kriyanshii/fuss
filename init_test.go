package main

import (
	"bytes"
	"io"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/kriyanshii/fuss/internal/engine"
	"gopkg.in/yaml.v3"
)

func TestInitDefaultAndRaftParse(t *testing.T) {
	code, stdout, stderr := runInitCapture(t, nil)
	if code != 0 || stderr != "" {
		t.Fatalf("default init exit %d stderr %q", code, stderr)
	}
	if strings.Count(stdout, "\n") < 10 || !strings.Contains(stdout, "porcupine: true") {
		t.Fatalf("default init is not a multi-line porcupine scenario:\n%s", stdout)
	}
	if strings.Contains(stdout, "all_nodes_ready:") {
		t.Fatalf("kv starter must not set all_nodes_ready:\n%s", stdout)
	}
	loadInitYAML(t, stdout)
	assertStart(t, stdout, "./my-server")

	code, stdout, stderr = runInitCapture(t, []string{"--template", "raft", "--binary", "/tmp/my server"})
	if code != 0 || stderr != "" {
		t.Fatalf("raft init exit %d stderr %q", code, stderr)
	}
	if strings.Count(stdout, "\n") < 10 || !strings.Contains(stdout, "porcupine: true") || !strings.Contains(stdout, "all_nodes_ready: true") {
		t.Fatalf("raft starter missing required keys:\n%s", stdout)
	}
	if !strings.Contains(stdout, "eventually:") || !strings.Contains(stdout, "sometimes:") {
		t.Fatalf("raft starter missing properties:\n%s", stdout)
	}
	loadInitYAML(t, stdout)
	assertStart(t, stdout, "/tmp/my server")
}

func TestInitOutForce(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "my.yaml")
	code, stdout, stderr := runInitCapture(t, []string{"-o", path})
	if code != 0 || stdout != "" || stderr != "" {
		t.Fatalf("create exit %d stdout %q stderr %q", code, stdout, stderr)
	}
	first, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	loadInitYAML(t, string(first))

	code, _, stderr = runInitCapture(t, []string{"--out", path, "--template", "raft"})
	if code != 2 || !strings.Contains(stderr, "already exists") {
		t.Fatalf("overwrite without --force exit %d stderr %q", code, stderr)
	}
	got, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(got, first) {
		t.Fatal("refused overwrite changed the file")
	}

	code, stdout, stderr = runInitCapture(t, []string{"-o", path, "--force", "--template", "raft", "--binary", "/tmp/my server"})
	if code != 0 || stdout != "" || stderr != "" {
		t.Fatalf("force exit %d stdout %q stderr %q", code, stdout, stderr)
	}
	second, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	if bytes.Equal(second, first) {
		t.Fatal("force did not replace the file")
	}
	loadInitYAML(t, string(second))
	assertStart(t, string(second), "/tmp/my server")
}

func TestInitRejectsBadTemplateAndFlag(t *testing.T) {
	code, stdout, stderr := runInitCapture(t, []string{"--template", "nope"})
	if code != 2 || stdout != "" || !strings.Contains(stderr, "unknown template") {
		t.Fatalf("bad template exit %d stdout %q stderr %q", code, stdout, stderr)
	}
	code, stdout, stderr = runInitCapture(t, []string{"--not-a-flag"})
	if code != 2 || stdout != "" || stderr == "" {
		t.Fatalf("unknown flag exit %d stdout %q stderr %q", code, stdout, stderr)
	}
	code, stdout, stderr = runInitCapture(t, []string{"-h"})
	if code != 0 || stdout != "" || !strings.Contains(stderr, "fuss init") {
		t.Fatalf("help exit %d stdout %q stderr %q", code, stdout, stderr)
	}
}

func TestRootFlagsUnaffectedByInit(t *testing.T) {
	oldArgs, oldExit := os.Args, exitProcess
	t.Cleanup(func() { os.Args, exitProcess = oldArgs, oldExit })

	os.Args = []string{"fuss", "-self-check"}
	code := -1
	exitProcess = func(status int) { code = status }
	main()
	if code != 0 {
		t.Fatalf("-self-check exited %d, want 0", code)
	}

	os.Args = []string{"fuss", "-not-a-fuss-flag"}
	code = -1
	main()
	if code != 2 {
		t.Fatalf("unknown root flag exited %d, want 2", code)
	}
}

func runInitCapture(t *testing.T, args []string) (code int, stdout, stderr string) {
	t.Helper()
	outR, outW, err := os.Pipe()
	if err != nil {
		t.Fatal(err)
	}
	errR, errW, err := os.Pipe()
	if err != nil {
		t.Fatal(err)
	}
	oldOut, oldErr := os.Stdout, os.Stderr
	os.Stdout, os.Stderr = outW, errW
	code = runInit(args)
	outW.Close()
	errW.Close()
	os.Stdout, os.Stderr = oldOut, oldErr
	var outBuf, errBuf bytes.Buffer
	if _, err := io.Copy(&outBuf, outR); err != nil {
		t.Fatal(err)
	}
	if _, err := io.Copy(&errBuf, errR); err != nil {
		t.Fatal(err)
	}
	return code, outBuf.String(), errBuf.String()
}

func loadInitYAML(t *testing.T, body string) {
	t.Helper()
	path := filepath.Join(t.TempDir(), "scenario.yaml")
	if err := os.WriteFile(path, []byte(body), 0o644); err != nil {
		t.Fatal(err)
	}
	if _, err := engine.LoadYAMLTarget(path); err != nil {
		t.Fatalf("LoadYAMLTarget: %v\n%s", err, body)
	}
}

func assertStart(t *testing.T, body, want string) {
	t.Helper()
	var doc struct {
		Topology struct {
			Start []string `yaml:"start"`
		} `yaml:"topology"`
	}
	if err := yaml.Unmarshal([]byte(body), &doc); err != nil {
		t.Fatal(err)
	}
	if len(doc.Topology.Start) == 0 || doc.Topology.Start[0] != want {
		t.Fatalf("start[0] = %#v, want %q", doc.Topology.Start, want)
	}
}

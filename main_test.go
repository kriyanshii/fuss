package main

import (
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
)

func TestMainForwardsCLIExitCode(t *testing.T) {
	oldArgs, oldExit := os.Args, exitProcess
	t.Cleanup(func() { os.Args, exitProcess = oldArgs, oldExit })
	os.Args = []string{"fuss", "-not-a-fuss-flag"}
	code := -1
	exitProcess = func(status int) { code = status }
	main()
	if code != 2 {
		t.Errorf("main exited with %d, want setup error (2)", code)
	}
}

func TestVersionFlag(t *testing.T) {
	bin := filepath.Join(t.TempDir(), "fuss")
	build := exec.Command("go", "build", "-ldflags", "-X main.version=v9.9.9-test", "-o", bin, ".")
	if out, err := build.CombinedOutput(); err != nil {
		t.Fatalf("build: %v\n%s", err, out)
	}
	cmd := exec.Command(bin, "-version")
	out, err := cmd.Output()
	if err != nil {
		t.Fatalf("fuss -version: %v\n%s", err, out)
	}
	if strings.TrimSpace(string(out)) != "v9.9.9-test" {
		t.Fatalf("version = %q", out)
	}
}

package main

import (
	"os"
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

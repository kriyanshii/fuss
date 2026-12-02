package engine

import (
	"fmt"
	"os"
	"os/signal"
	"path/filepath"
	"strings"
	"syscall"
)

// Workers must never share a mount point. Require fresh directories within
// the trial so teardown can remove them without touching existing state.
func makeTopologyMountDir(trialDir, mountDir string) error {
	root, err := filepath.Abs(trialDir)
	if err != nil {
		return err
	}
	dir, err := filepath.Abs(mountDir)
	if err != nil {
		return err
	}
	rel, err := filepath.Rel(root, dir)
	if err != nil {
		return err
	}
	if rel == "." || rel == ".." || strings.HasPrefix(rel, ".."+string(filepath.Separator)) {
		return fmt.Errorf("%s must be a fresh subdirectory of the trial directory", mountDir)
	}

	trial, err := os.OpenRoot(root)
	if err != nil {
		return err
	}
	defer trial.Close()
	if err := trial.MkdirAll(filepath.Dir(rel), 0o755); err != nil {
		return err
	}
	return trial.Mkdir(rel, 0o755)
}

// Interrupts have to run teardown before exiting the process. Cancel startup
// first so readiness waits abort promptly, then wait for Start to publish its
// resources before running cleanup.
func watchCrashTrialInterrupt(dir string, started <-chan struct{}, cancel func(), cleanup func() error) func() {
	signals := make(chan os.Signal, 1)
	stop := make(chan struct{})
	signal.Notify(signals, os.Interrupt, syscall.SIGTERM)
	go func() {
		select {
		case <-stop:
			return
		case sig := <-signals:
			if cancel != nil {
				cancel()
			}
			<-started
			if err := cleanup(); err != nil {
				fmt.Fprintf(os.Stderr, "fuss: interrupt cleanup: %v\n", err)
			} else {
				_ = os.RemoveAll(dir)
			}
			os.Exit(128 + int(sig.(syscall.Signal)))
		}
	}()
	return func() {
		signal.Stop(signals)
		close(stop)
	}
}

package engine

import (
	"fmt"
	"os"
	"os/signal"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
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

// crashInterruptWatcher coordinates SIGINT/SIGTERM teardown so the main trial
// goroutine cannot race ahead of signal cleanup and exit with exitSetup (2).
type crashInterruptWatcher struct {
	signals  chan os.Signal
	stopCh   chan struct{}
	done     chan struct{}
	sig      atomic.Int32
	stopOnce sync.Once
}

// Signal returns the received signal if an interrupt fired, or 0 otherwise.
func (w *crashInterruptWatcher) Signal() syscall.Signal {
	if w == nil {
		return 0
	}
	return syscall.Signal(w.sig.Load())
}

// Stop unregisters signal handling and waits for the watcher goroutine. If a
// signal already arrived, Stop blocks until the watcher finishes teardown and
// exits with 128+sig, preventing the caller from racing out with exit code 2.
func (w *crashInterruptWatcher) Stop() {
	if w == nil {
		return
	}
	w.stopOnce.Do(func() {
		signal.Stop(w.signals)
		close(w.stopCh)
	})
	<-w.done
}

// Interrupts have to run teardown before exiting the process. Cancel startup
// first so readiness waits abort promptly, then wait for Start to publish its
// resources before running cleanup.
func watchCrashTrialInterrupt(dir string, started <-chan struct{}, cancel func(), cleanup func() error) *crashInterruptWatcher {
	signals := make(chan os.Signal, 1)
	signal.Notify(signals, os.Interrupt, syscall.SIGTERM)
	return newCrashInterruptWatcher(signals, dir, started, cancel, cleanup, os.Exit)
}

func newCrashInterruptWatcher(signals chan os.Signal, dir string, started <-chan struct{}, cancel func(), cleanup func() error, exitFn func(int)) *crashInterruptWatcher {
	w := &crashInterruptWatcher{
		signals: signals,
		stopCh:  make(chan struct{}),
		done:    make(chan struct{}),
	}
	go func() {
		defer close(w.done)
		select {
		case <-w.stopCh:
			return
		case sig := <-w.signals:
			s, _ := sig.(syscall.Signal)
			w.sig.Store(int32(s))
			if cancel != nil {
				cancel()
			}
			<-started
			if err := cleanup(); err != nil {
				fmt.Fprintf(os.Stderr, "fuss: interrupt cleanup: %v\n", err)
			} else if dir != "" {
				_ = os.RemoveAll(dir)
			}
			exitFn(128 + int(s))
		}
	}()
	return w
}

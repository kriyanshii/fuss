package engine

import (
	"os"
	"path/filepath"
	"testing"
	"time"
)

// orderMount records whether Close ran before the in-flight heal finished.
type orderMount struct {
	fakeCrashFS
	finished string
	early    bool
	closed   chan struct{}
}

func (m *orderMount) Close() error {
	if _, err := os.Stat(m.finished); err != nil {
		m.early = true
	}
	close(m.closed)
	return nil
}

func TestTeardownDrainsRunCommandHealsBeforeCrashFSUnmount(t *testing.T) {
	dir := t.TempDir()
	release := filepath.Join(dir, "release")
	started := filepath.Join(dir, "started")
	finished := filepath.Join(dir, "finished")
	pendingRan := filepath.Join(dir, "pending-ran")
	t.Cleanup(func() {
		_ = os.WriteFile(release, []byte("x"), 0o644)
	})

	block := filepath.Join(dir, "block.sh")
	script := "#!/bin/sh\ntouch \"$1/started\"\nwhile [ ! -f \"$1/release\" ]; do sleep 0.01; done\ntouch \"$1/finished\"\n"
	if err := os.WriteFile(block, []byte(script), 0o755); err != nil {
		t.Fatal(err)
	}
	pending := filepath.Join(dir, "pending.sh")
	if err := os.WriteFile(pending, []byte("#!/bin/sh\ntouch \"$1/pending-ran\"\n"), 0o755); err != nil {
		t.Fatal(err)
	}

	mount := &orderMount{finished: finished, closed: make(chan struct{})}
	y := &YAMLAdapter{}
	rt := &topologyRuntime{
		Nemesis:     &nemesisRun{},
		crashMounts: []nodeCrashFS{mount},
	}
	trial := NewBaseTrial(1, t.TempDir(), "/bin/sh", "heal-drain")
	origin := time.Now()

	y.armRunHeal(trial, rt, yamlNemesisAction{
		Type:       "run_command",
		Name:       "inflight",
		HealCmd:    []string{"/bin/sh", block, dir},
		holdFor:    time.Millisecond,
		cmdTimeout: 3 * time.Second,
		OnError:    "record",
	}, 0, "1", origin, true)
	y.armRunHeal(trial, rt, yamlNemesisAction{
		Type:       "run_command",
		Name:       "pending",
		HealCmd:    []string{"/bin/sh", pending, dir},
		holdFor:    time.Hour,
		cmdTimeout: time.Second,
		OnError:    "record",
	}, 0, "2", origin, true)

	deadline := time.Now().Add(2 * time.Second)
	for {
		if _, err := os.Stat(started); err == nil {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("in-flight heal command did not start")
		}
		time.Sleep(5 * time.Millisecond)
	}

	errCh := make(chan error, 1)
	go func() {
		errCh <- y.teardownTopology(rt)
	}()

	select {
	case <-mount.closed:
		t.Fatal("crashfs unmounted before the in-flight heal finished")
	case <-time.After(150 * time.Millisecond):
	}
	if _, err := os.Stat(pendingRan); err == nil {
		t.Fatal("pending heal timer fired")
	}

	if err := os.WriteFile(release, []byte("x"), 0o644); err != nil {
		t.Fatal(err)
	}
	select {
	case err := <-errCh:
		if err != nil {
			t.Fatal(err)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("teardown did not return after the heal command finished")
	}
	if mount.early {
		t.Fatal("crashfs unmount ran before the heal command finished")
	}
	if _, err := os.Stat(finished); err != nil {
		t.Fatal("in-flight heal command did not finish")
	}
	if _, err := os.Stat(pendingRan); err == nil {
		t.Fatal("cancelled heal timer still ran")
	}
}

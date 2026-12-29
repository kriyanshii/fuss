//go:build linux

package engine

import (
	"errors"
	"os"
	"path/filepath"
	"syscall"
	"testing"
	"time"

	"github.com/kriyanshii/fuss/internal/crashfs"
)

func TestTopologyMountRemountKeepsDiskError(t *testing.T) {
	requireFuseDevice(t)
	if err := crashfs.CheckSupport(); err != nil {
		t.Skipf("crashfs unsupported: %v", err)
	}

	backing, mountDir := t.TempDir(), t.TempDir()
	fs, err := crashfs.Mount(backing, mountDir)
	if err != nil {
		t.Fatal(err)
	}
	m := &topologyMount{FS: fs, backing: backing, path: mountDir}
	t.Cleanup(func() {
		if m.FS != nil {
			_ = m.Close()
		}
	})

	path := filepath.Join(mountDir, "node.wal")
	if err := os.WriteFile(path, []byte("seed"), 0o600); err != nil {
		t.Fatal(err)
	}

	ctrl := m.DiskFaults()
	gen := ctrl.Activate(crashfs.DiskFaultRule{Code: crashfs.DiskErrEIO, OnWrite: true})
	if err := m.Unmount(); err != nil {
		t.Fatal(err)
	}
	if err := m.Remount(); err != nil {
		t.Fatal(err)
	}
	m.Unfreeze()
	if m.DiskFaults() != ctrl {
		t.Fatal("topologyMount.Remount replaced the disk fault controller")
	}
	if m.DiskFaults().Gen() != gen {
		t.Fatalf("generation after remount = %d, want %d", m.DiskFaults().Gen(), gen)
	}

	f, err := os.OpenFile(path, os.O_RDWR, 0)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := f.Write([]byte("blocked")); !errors.Is(err, syscall.EIO) {
		_ = f.Close()
		t.Fatalf("write after remount = %v, want EIO", err)
	}
	if err := f.Close(); err != nil {
		t.Fatal(err)
	}
	ctrl.Clear()
	if err := os.WriteFile(path, []byte("ok"), 0o600); err != nil {
		t.Fatalf("write after Clear = %v", err)
	}
}

func TestTopologyMountRemountKeepsSlowDisk(t *testing.T) {
	requireFuseDevice(t)
	if err := crashfs.CheckSupport(); err != nil {
		t.Skipf("crashfs unsupported: %v", err)
	}

	backing, mountDir := t.TempDir(), t.TempDir()
	fs, err := crashfs.Mount(backing, mountDir)
	if err != nil {
		t.Fatal(err)
	}
	m := &topologyMount{FS: fs, backing: backing, path: mountDir}
	t.Cleanup(func() {
		if m.FS != nil {
			_ = m.Close()
		}
	})

	path := filepath.Join(mountDir, "node.wal")
	if err := os.WriteFile(path, []byte("seed"), 0o600); err != nil {
		t.Fatal(err)
	}

	ctrl := m.SlowDisks()
	gen := ctrl.Activate(crashfs.SlowDiskRule{OnWrite: true, Latency: 80 * time.Millisecond})
	done := make(chan error, 1)
	go func() {
		done <- os.WriteFile(path, []byte("slow"), 0o600)
	}()
	time.Sleep(20 * time.Millisecond)
	if err := m.Unmount(); err != nil {
		t.Fatal(err)
	}
	select {
	case err := <-done:
		if err != nil {
			t.Fatal(err)
		}
	case <-time.After(time.Second):
		t.Fatal("write did not return after unmount WakeWaiters")
	}
	if err := m.Remount(); err != nil {
		t.Fatal(err)
	}
	m.Unfreeze()
	if m.SlowDisks() != ctrl {
		t.Fatal("topologyMount.Remount replaced the slow_disk controller")
	}
	if !m.SlowDisks().Active() || m.SlowDisks().Gen() != gen {
		t.Fatalf("slow_disk after remount active=%v gen=%d, want gen %d", m.SlowDisks().Active(), m.SlowDisks().Gen(), gen)
	}

	start := time.Now()
	if err := os.WriteFile(path, []byte("still-slow"), 0o600); err != nil {
		t.Fatal(err)
	}
	if elapsed := time.Since(start); elapsed < 70*time.Millisecond {
		t.Fatalf("write after remount elapsed %s, want at least 70ms", elapsed)
	}
	hits, delay, ok := ctrl.ClearGen(gen)
	if !ok {
		t.Fatal("ClearGen missed the remounted slow_disk window")
	}
	if hits == 0 || delay <= 0 {
		t.Fatalf("clear hits=%d delay=%d, want non-zero hits and delay", hits, delay)
	}
}

func TestTopologyMountRemountKeepsCorruptRead(t *testing.T) {
	requireFuseDevice(t)
	if err := crashfs.CheckSupport(); err != nil {
		t.Skipf("crashfs unsupported: %v", err)
	}

	backing, mountDir := t.TempDir(), t.TempDir()
	fs, err := crashfs.MountWithOptions(backing, mountDir, crashfs.MountOptions{IOMode: crashfs.IOModeDirect})
	if err != nil {
		t.Fatal(err)
	}
	m := &topologyMount{FS: fs, backing: backing, path: mountDir, ioMode: crashfs.IOModeDirect}
	t.Cleanup(func() {
		if m.FS != nil {
			_ = m.Close()
		}
	})

	orig := []byte("corrupt-read-seed")
	path := filepath.Join(mountDir, "node.wal")
	wf, err := os.OpenFile(path, os.O_CREATE|os.O_RDWR, 0o600)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := wf.Write(orig); err != nil {
		_ = wf.Close()
		t.Fatal(err)
	}
	if err := wf.Sync(); err != nil {
		_ = wf.Close()
		t.Fatal(err)
	}
	if err := wf.Close(); err != nil {
		t.Fatal(err)
	}

	ctrl := m.CorruptReads()
	ctrl.Activate(3, 11, crashfs.CorruptReadConfig{Bits: 2, Probability: 1, Mode: "flip"})
	if err := m.Unmount(); err != nil {
		t.Fatal(err)
	}
	if err := m.Remount(); err != nil {
		t.Fatal(err)
	}
	m.Unfreeze()
	if m.CorruptReads() != ctrl {
		t.Fatal("topologyMount.Remount replaced the corrupt_read controller")
	}
	if !m.CorruptReads().Active() || m.CorruptReads().Gen() != 3 {
		t.Fatalf("corrupt_read after remount active=%v gen=%d, want gen 3", m.CorruptReads().Active(), m.CorruptReads().Gen())
	}

	got, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	if string(got) == string(orig) {
		t.Fatal("read after remount was not corrupted")
	}
	hits, flipped, ok := ctrl.ClearGen(3)
	if !ok {
		t.Fatal("ClearGen missed the remounted corrupt_read window")
	}
	if hits == 0 || flipped == 0 {
		t.Fatalf("clear hits=%d bytes=%d, want non-zero hits and bytes", hits, flipped)
	}
}

//go:build linux

package engine

import (
	"errors"
	"os"
	"path/filepath"
	"syscall"
	"testing"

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

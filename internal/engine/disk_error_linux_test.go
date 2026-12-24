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

	path := filepath.Join(mountDir, "node.wal")
	if err := os.WriteFile(path, []byte("seed"), 0o600); err != nil {
		t.Fatal(err)
	}
	f, err := os.OpenFile(path, os.O_RDWR, 0)
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()
	if _, err := f.Write([]byte("blocked")); !errors.Is(err, syscall.EIO) {
		t.Fatalf("write after remount = %v, want EIO", err)
	}
}

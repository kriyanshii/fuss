//go:build linux

package crashfs

import (
	"errors"
	"os"
	"path/filepath"
	"syscall"
	"testing"
)

func TestCrashFSWriteAndFsyncENOSPCAndEIO(t *testing.T) {
	device, err := os.OpenFile("/dev/fuse", os.O_RDWR, 0)
	if err != nil {
		t.Skipf("/dev/fuse unavailable: %v", err)
	}
	device.Close()
	if err := CheckSupport(); err != nil {
		t.Skipf("crashfs unsupported: %v", err)
	}

	backingDir, mountDir := t.TempDir(), t.TempDir()
	mount, err := Mount(backingDir, mountDir)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := mount.Close(); err != nil {
			t.Error(err)
		}
	})

	path := filepath.Join(mountDir, "data.wal")
	if err := os.WriteFile(path, []byte("seed"), 0o600); err != nil {
		t.Fatal(err)
	}

	ctrl := mount.DiskFaults()
	ctrl.Activate(DiskFaultRule{Code: DiskErrENOSPC, OnWrite: true})
	f, err := os.OpenFile(path, os.O_RDWR, 0)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := f.Write([]byte("blocked")); !errors.Is(err, syscall.ENOSPC) {
		t.Fatalf("write error = %v, want ENOSPC", err)
	}
	if err := f.Close(); err != nil {
		t.Fatal(err)
	}
	got, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	if string(got) != "seed" {
		t.Fatalf("file content = %q, want seed", got)
	}

	ctrl.Activate(DiskFaultRule{Code: DiskErrEIO, OnFsync: true})
	f, err = os.OpenFile(path, os.O_RDWR, 0)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := f.Write([]byte("dirty")); err != nil {
		t.Fatal(err)
	}
	if err := f.Sync(); !errors.Is(err, syscall.EIO) {
		t.Fatalf("fsync error = %v, want EIO", err)
	}
	ctrl.Clear()
	if _, err := f.WriteAt([]byte("ok"), 0); err != nil {
		t.Fatal(err)
	}
	if err := f.Sync(); err != nil {
		t.Fatal(err)
	}
	if err := f.Close(); err != nil {
		t.Fatal(err)
	}
}

func TestCrashFSOSyncWriteHonorsFsyncFaultAndLeavesPagesDirty(t *testing.T) {
	device, err := os.OpenFile("/dev/fuse", os.O_RDWR, 0)
	if err != nil {
		t.Skipf("/dev/fuse unavailable: %v", err)
	}
	device.Close()
	if err := CheckSupport(); err != nil {
		t.Skipf("crashfs unsupported: %v", err)
	}

	backingDir, mountDir := t.TempDir(), t.TempDir()
	mount, err := Mount(backingDir, mountDir)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		_ = mount.Close()
	})

	path := filepath.Join(mountDir, "sync.wal")
	if err := os.WriteFile(path, []byte("seed"), 0o600); err != nil {
		t.Fatal(err)
	}
	f, err := os.OpenFile(path, os.O_RDWR, 0)
	if err != nil {
		t.Fatal(err)
	}
	if err := f.Sync(); err != nil {
		t.Fatal(err)
	}
	if err := f.Close(); err != nil {
		t.Fatal(err)
	}
	parent, err := os.Open(mountDir)
	if err != nil {
		t.Fatal(err)
	}
	if err := parent.Sync(); err != nil {
		_ = parent.Close()
		t.Fatal(err)
	}
	if err := parent.Close(); err != nil {
		t.Fatal(err)
	}

	ctrl := mount.DiskFaults()
	ctrl.Activate(DiskFaultRule{Code: DiskErrEIO, OnFsync: true})
	f, err = os.OpenFile(path, os.O_RDWR|syscall.O_SYNC, 0)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := f.Write([]byte("DIRT")); !errors.Is(err, syscall.EIO) {
		t.Fatalf("O_SYNC write error = %v, want EIO", err)
	}
	if err := f.Close(); err != nil {
		t.Fatal(err)
	}
	if err := mount.Unmount(); err != nil {
		t.Fatal(err)
	}
	if stats := mount.Rollback(CutOptions{}); stats.Err != nil {
		t.Fatal(stats.Err)
	}
	got, err := os.ReadFile(filepath.Join(backingDir, "sync.wal"))
	if err != nil {
		t.Fatal(err)
	}
	if string(got) != "seed" {
		t.Fatalf("backing after O_SYNC fsync fault = %q, want seed", got)
	}
}

func TestCrashFSRemountKeepsActiveDiskFault(t *testing.T) {
	device, err := os.OpenFile("/dev/fuse", os.O_RDWR, 0)
	if err != nil {
		t.Skipf("/dev/fuse unavailable: %v", err)
	}
	device.Close()
	if err := CheckSupport(); err != nil {
		t.Skipf("crashfs unsupported: %v", err)
	}

	backingDir, mountDir := t.TempDir(), t.TempDir()
	mount, err := Mount(backingDir, mountDir)
	if err != nil {
		t.Fatal(err)
	}
	path := filepath.Join(mountDir, "keep.wal")
	if err := os.WriteFile(path, []byte("seed"), 0o600); err != nil {
		t.Fatal(err)
	}
	f, err := os.OpenFile(path, os.O_RDWR, 0)
	if err != nil {
		t.Fatal(err)
	}
	if err := f.Sync(); err != nil {
		_ = f.Close()
		t.Fatal(err)
	}
	if err := f.Close(); err != nil {
		t.Fatal(err)
	}
	parent, err := os.Open(mountDir)
	if err != nil {
		t.Fatal(err)
	}
	if err := parent.Sync(); err != nil {
		_ = parent.Close()
		t.Fatal(err)
	}
	if err := parent.Close(); err != nil {
		t.Fatal(err)
	}

	ctrl := mount.DiskFaults()
	ctrl.Activate(DiskFaultRule{Code: DiskErrENOSPC, OnWrite: true})
	if err := mount.Unmount(); err != nil {
		t.Fatal(err)
	}
	next, err := MountWithOptions(backingDir, mountDir, MountOptions{DiskFaults: ctrl})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		_ = next.Close()
	})
	if next.DiskFaults() != ctrl {
		t.Fatal("remount allocated a new DiskFaultController")
	}
	f, err = os.OpenFile(path, os.O_WRONLY, 0)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := f.Write([]byte("blocked")); !errors.Is(err, syscall.ENOSPC) {
		_ = f.Close()
		t.Fatalf("write after remount = %v, want ENOSPC", err)
	}
	if err := f.Close(); err != nil {
		t.Fatal(err)
	}
	got, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	if string(got) != "seed" {
		t.Fatalf("keep.wal after faulted write = %q, want seed", got)
	}
	ctrl.Clear()
	if err := os.WriteFile(path, []byte("ok"), 0o600); err != nil {
		t.Fatalf("WriteFile after Clear = %v", err)
	}
}

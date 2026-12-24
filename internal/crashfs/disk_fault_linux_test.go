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

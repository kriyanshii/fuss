//go:build linux

package crashfs

import (
	"errors"
	"os"
	"path/filepath"
	"syscall"
	"testing"

	"golang.org/x/sys/unix"
)

func TestClearDiskErrorDrainsSyncfs(t *testing.T) {
	device, err := os.OpenFile("/dev/fuse", os.O_RDWR, 0)
	if err != nil {
		t.Skipf("/dev/fuse unavailable: %v", err)
	}
	device.Close()
	if err := CheckSupport(); err != nil {
		t.Skipf("crashfs unsupported: %v", err)
	}

	for _, tc := range []struct {
		name string
		rule DiskFaultRule
		trip func(*testing.T, *os.File)
	}{
		{
			name: "eio",
			rule: DiskFaultRule{Code: DiskErrEIO, OnFsync: true},
			trip: func(t *testing.T, f *os.File) {
				t.Helper()
				if _, err := f.Write([]byte("dirty")); err != nil {
					t.Fatal(err)
				}
				if err := f.Sync(); !errors.Is(err, syscall.EIO) {
					t.Fatalf("fsync error = %v, want EIO", err)
				}
			},
		},
		{
			name: "enospc",
			rule: DiskFaultRule{Code: DiskErrENOSPC, OnWrite: true},
			trip: func(t *testing.T, f *os.File) {
				t.Helper()
				if _, err := f.Write([]byte("blocked")); !errors.Is(err, syscall.ENOSPC) {
					t.Fatalf("write error = %v, want ENOSPC", err)
				}
			},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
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
			f, err := os.OpenFile(path, os.O_RDWR, 0)
			if err != nil {
				t.Fatal(err)
			}
			mount.DiskFaults().Activate(tc.rule)
			tc.trip(t, f)
			if err := f.Close(); err != nil {
				t.Fatal(err)
			}

			mount.ClearDiskError()

			fd, err := unix.Open(mountDir, unix.O_RDONLY|unix.O_DIRECTORY|unix.O_CLOEXEC, 0)
			if err != nil {
				t.Fatal(err)
			}
			syncErr := unix.Syncfs(fd)
			_ = unix.Close(fd)
			if syncErr != nil {
				t.Fatalf("syncfs after ClearDiskError = %v, want nil", syncErr)
			}

			f, err = os.OpenFile(path, os.O_RDWR, 0)
			if err != nil {
				t.Fatal(err)
			}
			if _, err := f.WriteAt([]byte("ok"), 0); err != nil {
				_ = f.Close()
				t.Fatalf("write after ClearDiskError = %v", err)
			}
			if err := f.Sync(); err != nil {
				_ = f.Close()
				t.Fatalf("fsync after ClearDiskError = %v", err)
			}
			if err := f.Close(); err != nil {
				t.Fatal(err)
			}
		})
	}

	t.Run("unmounted no-op", func(t *testing.T) {
		backingDir, mountDir := t.TempDir(), t.TempDir()
		mount, err := Mount(backingDir, mountDir)
		if err != nil {
			t.Fatal(err)
		}
		if err := mount.Unmount(); err != nil {
			t.Fatal(err)
		}
		mount.ClearDiskError()
		if err := mount.Close(); err != nil {
			t.Fatal(err)
		}
	})
}

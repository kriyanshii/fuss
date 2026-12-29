//go:build linux

package crashfs

import (
	"errors"
	"io"
	"os"
	"path/filepath"
	"syscall"
	"testing"
)

func TestDiskErrorReadEIO(t *testing.T) {
	device, err := os.OpenFile("/dev/fuse", os.O_RDWR, 0)
	if err != nil {
		t.Skipf("/dev/fuse unavailable: %v", err)
	}
	device.Close()
	if err := CheckSupport(); err != nil {
		t.Skipf("crashfs unsupported: %v", err)
	}

	backingDir, mountDir := t.TempDir(), t.TempDir()
	mount, err := MountWithOptions(backingDir, mountDir, MountOptions{IOMode: IOModeDirect})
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

	mount.DiskFaults().Activate(DiskFaultRule{Code: DiskErrEIO, OnRead: true})
	if _, err := os.ReadFile(path); !errors.Is(err, syscall.EIO) {
		t.Fatalf("read error = %v, want EIO", err)
	}

	f, err := os.OpenFile(path, os.O_RDWR, 0)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := f.Write([]byte("next")); err != nil {
		_ = f.Close()
		t.Fatal(err)
	}
	if _, err := f.Seek(0, io.SeekStart); err != nil {
		_ = f.Close()
		t.Fatal(err)
	}
	buf := make([]byte, 4)
	if _, err := f.Read(buf); !errors.Is(err, syscall.EIO) {
		_ = f.Close()
		t.Fatalf("same-handle read error = %v, want EIO", err)
	}
	if err := f.Close(); err != nil {
		t.Fatal(err)
	}

	mount.DiskFaults().Clear()
	got, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	if string(got) != "next" {
		t.Fatalf("read after clear = %q", got)
	}
}

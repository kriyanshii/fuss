//go:build linux

package crashfs

import (
	"io"
	"os"
	"path/filepath"
	"testing"
	"time"
)

func TestSlowDiskLatencyAndCancel(t *testing.T) {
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

	mount.SlowDisks().Activate(SlowDiskRule{OnRead: true, Latency: 80 * time.Millisecond})
	start := time.Now()
	if _, err := os.ReadFile(path); err != nil {
		t.Fatal(err)
	}
	if elapsed := time.Since(start); elapsed < 70*time.Millisecond {
		t.Fatalf("read elapsed %s, want at least 70ms", elapsed)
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
	start = time.Now()
	if _, err := f.Read(buf); err != nil {
		_ = f.Close()
		t.Fatal(err)
	}
	if elapsed := time.Since(start); elapsed < 70*time.Millisecond {
		_ = f.Close()
		t.Fatalf("same-handle read elapsed %s, want at least 70ms", elapsed)
	}
	if err := f.Close(); err != nil {
		t.Fatal(err)
	}

	mount.SlowDisks().Activate(SlowDiskRule{OnRead: true, Latency: 400 * time.Millisecond})
	done := make(chan error, 1)
	go func() {
		_, err := os.ReadFile(path)
		done <- err
	}()
	time.Sleep(30 * time.Millisecond)
	mount.ClearSlowDisk()
	select {
	case err := <-done:
		if err != nil {
			t.Fatal(err)
		}
	case <-time.After(time.Second):
		t.Fatal("read did not return after ClearSlowDisk")
	}
}

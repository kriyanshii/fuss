//go:build linux

package crashfs

import (
	"os"
	"strings"
	"syscall"
	"testing"
)

func TestPowerCutRotatesStDev(t *testing.T) {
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
		if mount != nil {
			if err := mount.Close(); err != nil {
				t.Error(err)
			}
		}
		if n := countDevPinMounts(t); n != 0 {
			t.Errorf("leftover fuss-devpin mounts after cleanup: %d", n)
		}
	})

	for cycle := 1; cycle <= 3; cycle++ {
		oldDev := statDev(t, mountDir)
		if err := mount.Unmount(); err != nil {
			t.Fatalf("cycle %d unmount: %v", cycle, err)
		}
		next, err := MountFrozenRotated(backingDir, mountDir, MountOptions{DiskFaults: mount.DiskFaults()}, mount.MountDev())
		if err != nil {
			t.Fatalf("cycle %d remount: %v", cycle, err)
		}
		mount = next
		mount.Unfreeze()
		newDev := statDev(t, mountDir)
		if newDev == oldDev {
			t.Fatalf("cycle %d st_dev = %d, want different from %d", cycle, newDev, oldDev)
		}
		if n := countDevPinMounts(t); n != 0 {
			t.Fatalf("cycle %d leftover fuss-devpin mounts: %d", cycle, n)
		}
	}
}

func statDev(t *testing.T, path string) uint64 {
	t.Helper()
	var st syscall.Stat_t
	if err := syscall.Stat(path, &st); err != nil {
		t.Fatal(err)
	}
	return uint64(st.Dev)
}

func countDevPinMounts(t *testing.T) int {
	t.Helper()
	data, err := os.ReadFile("/proc/mounts")
	if err != nil {
		t.Fatal(err)
	}
	n := 0
	for _, line := range strings.Split(string(data), "\n") {
		if strings.Contains(line, "fuss-devpin") {
			n++
		}
	}
	return n
}

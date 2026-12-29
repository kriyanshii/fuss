//go:build linux

package crashfs

import (
	"golang.org/x/sys/unix"
)

// ClearDiskError deactivates the active disk-error rule and drains the Linux
// superblock errseq so a later syncfs does not replay the fault-window EIO/ENOSPC.
func (m *FS) ClearDiskError() int64 {
	var hits int64
	if m != nil && m.diskFault != nil {
		hits = m.diskFault.Clear()
	}
	m.DrainDiskError()
	return hits
}

// DrainDiskError issues syncfs on the live mount root. It is a no-op when the
// mount is gone. Expected EIO/ENOSPC from the fault window are consumed.
func (m *FS) DrainDiskError() {
	if m == nil {
		return
	}
	m.closeMu.Lock()
	mountDir := m.mountDir
	unmounted := m.unmounted
	m.closeMu.Unlock()
	if unmounted || mountDir == "" {
		return
	}
	mounted, err := isMounted(mountDir)
	if err != nil || !mounted {
		return
	}
	fd, err := unix.Open(mountDir, unix.O_RDONLY|unix.O_DIRECTORY|unix.O_CLOEXEC, 0)
	if err != nil {
		return
	}
	_ = unix.Syncfs(fd)
	_ = unix.Close(fd)
}

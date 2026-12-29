//go:build !linux

package crashfs

import "fmt"

type FS struct{}

func CheckSupport() error {
	return fmt.Errorf("%w: requires Linux and /dev/fuse", ErrPowerCutUnsupported)
}

func Mount(backingDir, mountDir string) (*FS, error) {
	return MountWithOptions(backingDir, mountDir, MountOptions{})
}

func MountWithOptions(backingDir, mountDir string, opts MountOptions) (*FS, error) {
	if _, err := ParseIOMode(string(opts.IOMode)); err != nil {
		return nil, err
	}
	return nil, CheckSupport()
}

func (*FS) IOMode() IOMode { return IOModeWriteThrough }

func (*FS) FencedOpsDropped() int64 { return 0 }

func (*FS) Freeze() {}

func (*FS) Unfreeze() {}

func (*FS) Rollback(CutOptions) DropStats { return DropStats{Err: CheckSupport()} }

func (*FS) Close() error { return nil }

func MountFrozen(backingDir, mountDir string) (*FS, error) {
	return MountFrozenWithOptions(backingDir, mountDir, MountOptions{})
}

func MountFrozenWithOptions(backingDir, mountDir string, opts MountOptions) (*FS, error) {
	if _, err := ParseIOMode(string(opts.IOMode)); err != nil {
		return nil, err
	}
	return nil, CheckSupport()
}
func (*FS) Unmount() error { return CheckSupport() }

func (*FS) DiskFaults() *DiskFaultController { return nil }

func (*FS) SlowDisks() *SlowDiskController { return nil }

func (*FS) CorruptReads() *CorruptReadController { return nil }

func (*FS) ClearSlowDisk() (int64, int64) { return 0, 0 }

func (*FS) WakeSlowDisk() {}

func (*FS) ClearDiskError() int64 { return 0 }

func (*FS) DrainDiskError() {}

func (*FS) MountDev() uint64 { return 0 }

func MountFrozenRotated(backingDir, mountDir string, opts MountOptions, oldDev uint64) (*FS, error) {
	_ = oldDev
	return MountFrozenWithOptions(backingDir, mountDir, opts)
}

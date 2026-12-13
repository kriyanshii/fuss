//go:build !linux

package crashfs

import "fmt"

type FS struct{}

func CheckSupport() error {
	return fmt.Errorf("%w: requires Linux and /dev/fuse", ErrPowerCutUnsupported)
}

func Mount(backingDir, mountDir string) (*FS, error) { return nil, CheckSupport() }

func (*FS) Freeze() {}

func (*FS) Unfreeze() {}

func (*FS) Rollback(CutOptions) DropStats { return DropStats{Err: CheckSupport()} }

func (*FS) Close() error { return nil }

func MountFrozen(backingDir, mountDir string) (*FS, error) { return nil, CheckSupport() }
func (*FS) Unmount() error                                 { return CheckSupport() }

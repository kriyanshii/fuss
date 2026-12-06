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

func (*FS) DropDirty() DropStats { return DropStats{} }

func (*FS) PowerCut(CutOptions) DropStats { return DropStats{} }

func (*FS) Close() error { return nil }

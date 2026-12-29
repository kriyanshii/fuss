package engine

import (
	"fmt"
	"github.com/kriyanshii/fuss/internal/crashfs"
	"os"
	"path/filepath"
	"strings"
)

// Workers must never share a mount point. Require fresh directories within
// the trial so teardown can remove them without touching existing state.
func makeTopologyMountDir(trialDir, mountDir string) error {
	root, err := filepath.Abs(trialDir)
	if err != nil {
		return err
	}
	dir, err := filepath.Abs(mountDir)
	if err != nil {
		return err
	}
	rel, err := filepath.Rel(root, dir)
	if err != nil {
		return err
	}
	if rel == "." || rel == ".." || strings.HasPrefix(rel, ".."+string(filepath.Separator)) {
		return fmt.Errorf("%s must be a fresh subdirectory of the trial directory", mountDir)
	}

	trial, err := os.OpenRoot(root)
	if err != nil {
		return err
	}
	defer trial.Close()
	if err := trial.MkdirAll(filepath.Dir(rel), 0o755); err != nil {
		return err
	}
	return trial.Mkdir(rel, 0o755)
}

// The topology owns this handle across cuts. Only the FUSE session changes.
type topologyMount struct {
	*crashfs.FS
	backing, path string
	ioMode        crashfs.IOMode
}

func (m *topologyMount) DrainDiskError() {
	if m == nil || m.FS == nil {
		return
	}
	m.FS.DrainDiskError()
}

func (m *topologyMount) Remount() error {
	opts := crashfs.MountOptions{IOMode: m.ioMode}
	var oldDev uint64
	if m.FS != nil {
		opts.DiskFaults = m.DiskFaults()
		opts.SlowDisks = m.SlowDisks()
		opts.CorruptReads = m.CorruptReads()
		oldDev = m.FS.MountDev()
	}
	next, err := crashfs.MountFrozenRotated(m.backing, m.path, opts, oldDev)
	if err == nil {
		m.FS = next
	}
	return err
}

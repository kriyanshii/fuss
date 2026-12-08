//go:build linux

package crashfs

import (
	"context"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync"
	"time"

	"github.com/hanwen/go-fuse/v2/fs"
	"github.com/hanwen/go-fuse/v2/fuse"
	"golang.org/x/sys/unix"
)

// FS owns one FUSE mount and its simulated volatile file data.
type FS struct {
	cache     pageCache
	journal   dirJournal
	mountDir  string
	server    *fuse.Server
	closeMu   sync.Mutex
	unmounted bool
}

func CheckSupport() error {
	f, err := os.OpenFile("/dev/fuse", os.O_RDWR, 0)
	if err != nil {
		return fmt.Errorf("%w: open /dev/fuse: %w", ErrPowerCutUnsupported, err)
	}
	_ = f.Close()
	if len(mountHelpers()) == 0 {
		return fmt.Errorf("%w: install fusermount3 or fusermount", ErrPowerCutUnsupported)
	}
	return nil
}

func mountHelpers() []string {
	var helpers []string
	for _, name := range []string{"fusermount3", "fusermount"} {
		path, err := exec.LookPath(name)
		if err != nil {
			path, err = exec.LookPath(filepath.Join("/bin", name))
		}
		if err == nil {
			helpers = append(helpers, path)
		}
	}
	return helpers
}

// Mount exposes an existing backing directory at a separate, empty directory.
func Mount(backingDir, mountDir string) (*FS, error) {
	if err := CheckSupport(); err != nil {
		return nil, err
	}
	backingDir, err := resolvedDir(backingDir)
	if err != nil {
		return nil, fmt.Errorf("crashfs backing directory: %w", err)
	}
	mountDir, err = resolvedDir(mountDir)
	if err != nil {
		return nil, fmt.Errorf("crashfs mount directory: %w", err)
	}
	if backingDir == mountDir || strings.HasPrefix(backingDir, strings.TrimSuffix(mountDir, "/")+"/") ||
		strings.HasPrefix(mountDir, strings.TrimSuffix(backingDir, "/")+"/") {
		return nil, fmt.Errorf("crashfs backing and mount directories must be separate")
	}
	entries, err := os.ReadDir(mountDir)
	if err != nil {
		return nil, err
	}
	mounted, err := isMounted(mountDir)
	if err != nil {
		return nil, err
	}
	if mounted || len(entries) != 0 {
		return nil, fmt.Errorf("crashfs mount directory must be empty and unmounted: %s", mountDir)
	}

	m := &FS{mountDir: mountDir}
	var st unix.Stat_t
	if err := unix.Stat(backingDir, &st); err != nil {
		return nil, err
	}
	root := &fs.LoopbackRoot{Path: backingDir, Dev: uint64(st.Dev)}
	root.NewNode = m.newNode
	root.RootNode = &cacheNode{
		LoopbackNode: fs.LoopbackNode{RootData: root},
		mount:        m,
		id:           fileID{uint64(st.Dev), st.Ino},
	}

	zero := time.Duration(0)
	opts := &fs.Options{
		EntryTimeout: &zero, AttrTimeout: &zero, NegativeTimeout: &zero,
		MountOptions: fuse.MountOptions{
			Name: "crashfs", FsName: "fuss-crashfs", Options: []string{"default_permissions"},
			DisableReadDirPlus:   true,
			DisabledCapabilities: fuse.CAP_WRITEBACK_CACHE | fuse.CAP_PASSTHROUGH | fuse.CAP_DIRECT_IO_ALLOW_MMAP,
		},
	}
	server, err := fuse.NewServer(fs.NewNodeFS(root.RootNode, opts), mountDir, &opts.MountOptions)
	if err != nil {
		// The helper can succeed before the FUSE protocol handshake fails.
		if mounted, checkErr := isMounted(mountDir); mounted || checkErr != nil {
			err = errors.Join(err, checkErr, detach(mountDir))
		}
		return nil, fmt.Errorf("mount crashfs at %s: %w", mountDir, err)
	}
	m.server = server
	go server.Serve()
	if err := server.WaitMount(); err != nil {
		return nil, errors.Join(fmt.Errorf("initialize crashfs at %s: %w", mountDir, err), m.Close())
	}
	return m, nil
}

func resolvedDir(path string) (string, error) {
	path, err := filepath.Abs(path)
	if err != nil {
		return "", err
	}
	path, err = filepath.EvalSymlinks(path)
	if err != nil {
		return "", err
	}
	st, err := os.Stat(path)
	if err != nil {
		return "", err
	}
	if !st.IsDir() {
		return "", fmt.Errorf("%s is not a directory", path)
	}
	return path, nil
}

// Freeze blocks mutating FUSE handlers until Unfreeze is called.
func (m *FS) Freeze() {
	m.cache.mu.Lock()
	defer m.cache.mu.Unlock()
	m.cache.freeze()
}

// Unfreeze resumes mutating FUSE handlers after a power-cut barrier.
func (m *FS) Unfreeze() {
	m.cache.mu.Lock()
	defer m.cache.mu.Unlock()
	m.cache.unfreeze()
}

// DropDirty discards pending data and fences mutations from pre-cut handles.
func (m *FS) DropDirty() DropStats {
	return m.PowerCut(CutOptions{})
}

// PowerCut applies opts, then rolls back unsynced directory operations.
// Synced file data is already absent from the cache. Inodes whose remaining
// visible links will be removed by directory rollback are not partially flushed.
func (m *FS) PowerCut(opts CutOptions) DropStats {
	m.cache.mu.Lock()
	defer m.cache.mu.Unlock()
	// Snapshot removals before rollback clears the journal operations.
	removed := m.journal.removedInodes(&m.cache)
	stats := m.cache.powerCut(m.cache.visibleLinks, opts, m.journal.rollbackDeletedInodes(&m.cache))
	dirOps, err := m.journal.rollback(&m.cache)
	stats.DirOps = dirOps
	stats.RemovedInodes = len(removed)
	stats.Err = errors.Join(stats.Err, err)
	return stats
}

// Close discards dirty data and unmounts. It may be called more than once.
func (m *FS) Close() error {
	m.closeMu.Lock()
	defer m.closeMu.Unlock()
	if m.unmounted {
		return nil
	}
	m.cache.mu.Lock()
	m.cache.closed = true
	m.cache.discard()
	cleanupErr := m.journal.clear(&m.cache)
	m.cache.mu.Unlock()

	if err := m.server.Unmount(); err != nil {
		mounted, checkErr := isMounted(m.mountDir)
		if mounted || checkErr != nil {
			if detachErr := detach(m.mountDir); detachErr != nil {
				return errors.Join(err, checkErr, detachErr, cleanupErr)
			}
		}
	}
	m.unmounted = true
	return cleanupErr
}

func detach(path string) error {
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	var errs []error
	for _, helper := range mountHelpers() {
		out, err := exec.CommandContext(ctx, helper, "-uz", "--", path).CombinedOutput()
		if err == nil {
			return nil
		}
		errs = append(errs, fmt.Errorf("%s -uz %s: %w: %s", helper, path, err, strings.TrimSpace(string(out))))
	}
	if len(errs) == 0 {
		return fmt.Errorf("detach crashfs at %s: no fusermount helper", path)
	}
	return errors.Join(errs...)
}

func isMounted(path string) (bool, error) {
	info, err := os.ReadFile("/proc/self/mountinfo")
	if err != nil {
		return false, err
	}
	escape := strings.NewReplacer("\\", `\134`, " ", `\040`, "\t", `\011`, "\n", `\012`)
	path = escape.Replace(path)
	for line := range strings.SplitSeq(string(info), "\n") {
		fields := strings.Fields(line)
		if len(fields) >= 5 && fields[4] == path {
			return true, nil
		}
	}
	return false, nil
}

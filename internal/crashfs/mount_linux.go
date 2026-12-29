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
	"syscall"
	"time"

	"github.com/hanwen/go-fuse/v2/fs"
	"github.com/hanwen/go-fuse/v2/fuse"
	"golang.org/x/sys/unix"
)

// FS owns one FUSE mount and its simulated volatile file data.
type FS struct {
	cache       pageCache
	journal     dirJournal
	diskFault   *DiskFaultController
	slowDisk    *SlowDiskController
	corruptRead *CorruptReadController
	mountDir    string
	ioMode      IOMode
	served      chan struct{}
	detached    bool
	closeMu     sync.Mutex
	unmounted   bool
	lastDev     uint64
}

// DiskFaults returns the mount's Write/Fsync fault controller.
func (m *FS) DiskFaults() *DiskFaultController {
	if m == nil {
		return nil
	}
	return m.diskFault
}

// SlowDisks returns the mount's latency controller.
func (m *FS) SlowDisks() *SlowDiskController {
	if m == nil {
		return nil
	}
	return m.slowDisk
}

// CorruptReads returns the mount's non-mutating read-corruption controller.
func (m *FS) CorruptReads() *CorruptReadController {
	if m == nil {
		return nil
	}
	return m.corruptRead
}

// ClearSlowDisk deactivates latency injection and wakes in-flight sleeps.
func (m *FS) ClearSlowDisk() (int64, int64) {
	if m == nil || m.slowDisk == nil {
		return 0, 0
	}
	return m.slowDisk.Clear()
}

// WakeSlowDisk cancels in-flight slow_disk sleeps and leaves the rule active.
func (m *FS) WakeSlowDisk() {
	if m == nil || m.slowDisk == nil {
		return
	}
	m.slowDisk.WakeWaiters()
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

// Mount exposes an existing backing directory at a separate, empty directory
// using the default cached write-through I/O mode.
func Mount(backingDir, mountDir string) (*FS, error) {
	return MountWithOptions(backingDir, mountDir, MountOptions{})
}

// MountWithOptions exposes an existing backing directory at a separate, empty
// directory with explicit crashfs mount options.
func MountWithOptions(backingDir, mountDir string, opts MountOptions) (*FS, error) {
	return mount(backingDir, mountDir, false, opts)
}

// MountFrozen keeps writers fenced until every node in a correlated cut is remounted.
func MountFrozen(backingDir, mountDir string) (*FS, error) {
	return MountFrozenWithOptions(backingDir, mountDir, MountOptions{})
}

// MountFrozenWithOptions mounts in the frozen state using explicit crashfs options.
func MountFrozenWithOptions(backingDir, mountDir string, opts MountOptions) (*FS, error) {
	return mount(backingDir, mountDir, true, opts)
}

func mount(backingDir, mountDir string, frozen bool, mountOpts MountOptions) (*FS, error) {
	ioMode, err := ParseIOMode(string(mountOpts.IOMode))
	if err != nil {
		return nil, err
	}
	if err := CheckSupport(); err != nil {
		return nil, err
	}
	backingDir, err = resolvedDir(backingDir)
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

	ctrl := mountOpts.DiskFaults
	if ctrl == nil {
		ctrl = &DiskFaultController{}
	}
	slow := mountOpts.SlowDisks
	if slow == nil {
		slow = &SlowDiskController{}
	}
	corrupt := mountOpts.CorruptReads
	if corrupt == nil {
		corrupt = &CorruptReadController{}
	}
	m := &FS{mountDir: mountDir, ioMode: ioMode, diskFault: ctrl, slowDisk: slow, corruptRead: corrupt}
	if frozen {
		m.cache.cutFence.Store(true)
		m.cache.freeze()
	}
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
			DisableReadDirPlus: true,
			// Reads already materialize the overlay in memory. Avoid retaining
			// splice pipe pages across kernel read cancellation and teardown.
			DisableSplice:            true,
			EnableLocks:              false,
			ExplicitDataCacheControl: false,
			DisabledCapabilities:     fuse.CAP_WRITEBACK_CACHE | fuse.CAP_PASSTHROUGH | fuse.CAP_POSIX_LOCKS | fuse.CAP_FLOCK_LOCKS,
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
	m.served = make(chan struct{})
	go func() { defer close(m.served); server.Serve() }()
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

// IOMode returns the active crashfs I/O mode for this mount.
func (m *FS) IOMode() IOMode {
	if m == nil || m.ioMode == "" {
		return IOModeWriteThrough
	}
	return m.ioMode
}

func (m *FS) openFlags() uint32 {
	if m != nil && m.ioMode == IOModeDirect {
		return fuse.FOPEN_DIRECT_IO
	}
	return 0
}

// FencedOpsDropped returns the total number of mutating FUSE requests rejected
// with EIO while the power-cut freeze fence was active on this mount.
func (m *FS) FencedOpsDropped() int64 {
	if m == nil {
		return 0
	}
	return m.cache.fencedTotal.Load()
}

// Freeze closes the request admission gate, including writes from kernel writeback.
func (m *FS) Freeze() {
	m.cache.cutFence.Store(true)
}

// Unfreeze resumes mutating FUSE handlers after a power-cut barrier.
func (m *FS) Unfreeze() {
	m.cache.mu.Lock()
	defer m.cache.mu.Unlock()
	m.cache.unfreeze()
	m.cache.cutFence.Store(false)
}

// Rollback applies a cut to the backing directory after a strict unmount.
func (m *FS) Rollback(opts CutOptions) DropStats {
	m.closeMu.Lock()
	defer m.closeMu.Unlock()
	if !m.unmounted {
		return DropStats{Err: fmt.Errorf("rollback requires unmounted crashfs at %s", m.mountDir)}
	}
	return m.rollback(opts)
}

func (m *FS) rollback(opts CutOptions) DropStats {
	m.cache.mu.Lock()
	defer m.cache.mu.Unlock()
	// Snapshot removals and pre-rollback reachability before journal rollback
	// mutates directory entries and clears hidden counts.
	removed := m.journal.removedInodes(&m.cache)
	preLinks := make(map[*os.File]uint64, len(m.cache.dirty))
	for _, d := range m.cache.dirty {
		if n, err := m.cache.visibleLinks(d.backing); err == nil {
			preLinks[d.backing] = n
		}
	}
	dirOps, err := m.journal.rollback(&m.cache)
	// After directory rollback has reversed unsynced renames and removed
	// unsynced creates/mkdir trees, any dirty inode with 0 remaining links on
	// disk was deleted by rollback and must not be torn-flushed (#45).
	var skip map[fileID]bool
	for id, d := range m.cache.dirty {
		if n, nerr := m.cache.visibleLinks(d.backing); nerr == nil && n == 0 {
			if skip == nil {
				skip = make(map[fileID]bool)
			}
			skip[id] = true
		}
	}
	nlink := func(f *os.File) (uint64, error) {
		if n, ok := preLinks[f]; ok {
			return n, nil
		}
		return m.cache.visibleLinks(f)
	}
	stats := m.cache.powerCut(nlink, opts, skip)
	stats.DirOps = dirOps
	stats.RemovedInodes = len(removed)
	stats.Err = errors.Join(stats.Err, err)
	return stats
}

// Unmount retains the undo journal and dirty extents for offline rollback.
func (m *FS) Unmount() error {
	m.closeMu.Lock()
	defer m.closeMu.Unlock()
	return m.unmountLocked()
}

func (m *FS) recordMountDev() {
	if m == nil || m.mountDir == "" {
		return
	}
	var st syscall.Stat_t
	if err := syscall.Stat(m.mountDir, &st); err == nil {
		m.lastDev = uint64(st.Dev)
	}
}

// MountDev returns the st_dev recorded for the last live mount of this FS.
func (m *FS) MountDev() uint64 {
	if m == nil {
		return 0
	}
	return m.lastDev
}

func (m *FS) unmountLocked() error {
	if m.unmounted {
		return nil
	}
	if m.slowDisk != nil {
		m.slowDisk.WakeWaiters()
	}
	m.recordMountDev()
	ctx, cancel := context.WithTimeout(context.Background(), 1500*time.Millisecond)
	defer cancel()
	if !m.detached {
		helpers := mountHelpers()
		if len(helpers) == 0 {
			return fmt.Errorf("unmount %s: no fusermount helper", m.mountDir)
		}
		for {
			cmd := exec.CommandContext(ctx, helpers[0], "-u", "--", m.mountDir)
			cmd.Env = append(os.Environ(), "LC_ALL=C")
			output, err := cmd.CombinedOutput()
			if err == nil {
				break
			}
			if mounted, checkErr := isMounted(m.mountDir); checkErr == nil && !mounted {
				break
			}
			if !strings.Contains(strings.ToLower(string(output)), "busy") || ctx.Err() != nil {
				return fmt.Errorf("unmount %s: %w: %s", m.mountDir, err, strings.TrimSpace(string(output)))
			}
			select {
			case <-ctx.Done():
				return fmt.Errorf("unmount %s: %w after retry: %w", m.mountDir, unix.EBUSY, ctx.Err())
			case <-time.After(25 * time.Millisecond):
			}
		}
		m.detached = true
	}
	drainTimer := time.NewTimer(1500 * time.Millisecond)
	defer drainTimer.Stop()
	select {
	case <-m.served:
		m.unmounted = true
		return nil
	case <-drainTimer.C:
		return fmt.Errorf("drain FUSE server %s: %w", m.mountDir, context.DeadlineExceeded)
	}
}

// Close unmounts before releasing journal pins, falling back to lazy detach
// on final teardown so a busy mount does not leak in mountinfo. A failed
// unmount retains ownership so callers do not delete a live backing directory.
func (m *FS) Close() error {
	m.closeMu.Lock()
	defer m.closeMu.Unlock()
	m.Freeze()
	if err := m.unmountLocked(); err != nil {
		mounted, checkErr := isMounted(m.mountDir)
		if mounted || checkErr != nil {
			if detachErr := detach(m.mountDir); detachErr != nil {
				return errors.Join(err, checkErr, detachErr)
			}
		}
		m.detached = true
		m.unmounted = true
	}
	m.cache.mu.Lock()
	defer m.cache.mu.Unlock()
	m.cache.closed = true
	m.cache.discard()
	return m.journal.clear(&m.cache)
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

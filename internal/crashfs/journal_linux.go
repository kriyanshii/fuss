package crashfs

import (
	"context"
	"errors"
	"fmt"
	iofs "io/fs"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"syscall"

	"github.com/hanwen/go-fuse/v2/fs"
	"github.com/hanwen/go-fuse/v2/fuse"
	"golang.org/x/sys/unix"
)

type dirPin struct {
	file  *os.File
	users int
}

type entry struct {
	parent fileID
	name   string
}

type dirOp struct {
	group      uint64
	exchange   bool
	reversed   bool
	fromSynced bool
	toSynced   bool
	from, to   entry
	backup     string
	hidden     fileID
	savedDir   fileID
	created    fileID // new inode whose unsynced create rollback removes
}

func (op dirOp) twoParents() bool {
	return op.from.name != "" && op.to.name != "" && op.from.parent != op.to.parent
}

type dirJournal struct {
	pins   map[fileID]*dirPin
	ops    []dirOp
	stash  string
	serial uint64
}

func (j *dirJournal) pin(n *cacheNode, name string) (entry, error) {
	key := entry{n.id, name}
	if pin := j.pins[n.id]; pin != nil {
		pin.users++
		return key, nil
	}
	fd, err := unix.Open(n.backingPath(), unix.O_DIRECTORY|unix.O_PATH|unix.O_CLOEXEC, 0)
	if err != nil {
		return entry{}, err
	}
	var st unix.Stat_t
	if err := unix.Fstat(fd, &st); err != nil {
		_ = unix.Close(fd)
		return entry{}, err
	}
	if (fileID{uint64(st.Dev), st.Ino}) != n.id {
		_ = unix.Close(fd)
		return entry{}, syscall.ESTALE
	}
	if j.pins == nil {
		j.pins = make(map[fileID]*dirPin)
	}
	j.pins[n.id] = &dirPin{os.NewFile(uintptr(fd), "crashfs-parent"), 1}
	return key, nil
}

func (j *dirJournal) release(key entry) {
	if key.name == "" {
		return
	}
	pin := j.pins[key.parent]
	if pin == nil {
		return
	}
	pin.users--
	if pin.users == 0 {
		pin.file.Close()
		delete(j.pins, key.parent)
	}
}

func (j *dirJournal) path(key entry) string {
	return fmt.Sprintf("/proc/self/fd/%d/%s", j.pins[key.parent].file.Fd(), key.name)
}

func (j *dirJournal) save(n *cacheNode, op *dirOp, key entry, isDir bool) error {
	path := j.path(key)
	var st unix.Stat_t
	if err := unix.Lstat(path, &st); err != nil {
		return err
	}
	if isDir != (st.Mode&unix.S_IFMT == unix.S_IFDIR) {
		if isDir {
			return syscall.ENOTDIR
		}
		return syscall.EISDIR
	}
	if isDir {
		names, err := os.ReadDir(path)
		if err != nil {
			return err
		}
		if len(names) != 0 {
			return syscall.ENOTEMPTY
		}
	}
	if j.stash == "" {
		var err error
		j.stash, err = os.MkdirTemp(filepath.Dir(n.RootData.Path), ".crashfs-undo-")
		if err != nil {
			return err
		}
	}
	j.serial++
	dest := filepath.Join(j.stash, strconv.FormatUint(j.serial, 10))
	if isDir {
		if err := os.Rename(path, dest); err != nil {
			return err
		}
		op.savedDir = fileID{uint64(st.Dev), st.Ino}
	} else {
		if err := os.Link(path, dest); err != nil {
			return err
		}
		op.hidden = fileID{uint64(st.Dev), st.Ino}
		cache := &n.mount.cache
		if cache.hidden == nil {
			cache.hidden = make(map[fileID]uint64)
		}
		cache.hidden[op.hidden]++
	}
	op.backup = dest
	return nil
}

func (j *dirJournal) finish(cache *pageCache, op dirOp) error {
	var err error
	if op.backup != "" {
		if rmErr := os.Remove(op.backup); rmErr != nil && !os.IsNotExist(rmErr) {
			err = rmErr
		}
	}
	if op.hidden != (fileID{}) {
		if cache.hidden[op.hidden] > 1 {
			cache.hidden[op.hidden]--
		} else {
			delete(cache.hidden, op.hidden)
		}
	}
	j.release(op.from)
	j.release(op.to)
	return err
}

func (j *dirJournal) tidy() error {
	if j.stash == "" {
		return nil
	}
	err := os.Remove(j.stash)
	if errors.Is(err, syscall.ENOTEMPTY) || errors.Is(err, syscall.EEXIST) {
		return nil
	}
	if err != nil && !os.IsNotExist(err) {
		return err
	}
	j.stash = ""
	return nil
}

func (j *dirJournal) commit(cache *pageCache, parent fileID) error {
	defer func() { j.ops = slices.DeleteFunc(j.ops, func(op dirOp) bool { return op == (dirOp{}) }) }()
	blocked := make(map[entry]bool)
	blockedDirs := make(map[fileID]bool)
	isBlocked := make([]bool, len(j.ops))
	for i := range j.ops {
		op := &j.ops[i]
		if op.twoParents() {
			if op.from.parent == parent {
				op.fromSynced = true
			}
			if op.to.parent == parent {
				op.toSynced = true
			}
			if !(op.fromSynced && op.toSynced) {
				isBlocked[i] = true
				blocked[op.from] = true
				blocked[op.to] = true
				blockedDirs[op.from.parent] = true
				blockedDirs[op.to.parent] = true
				continue
			}
		}
		if (op.from.name != "" && blocked[op.from]) ||
			(op.to.name != "" && blocked[op.to]) ||
			(op.savedDir != (fileID{}) && blockedDirs[op.savedDir]) {
			isBlocked[i] = true
			if op.from.name != "" {
				blocked[op.from] = true
			}
			if op.to.name != "" {
				blocked[op.to] = true
			}
			if op.savedDir != (fileID{}) {
				blockedDirs[op.savedDir] = true
			}
		}
	}

	deps := make(map[entry]bool)
	prunedDirs := make(map[fileID]bool)
	var err error
	for i := len(j.ops) - 1; i >= 0; i-- {
		if isBlocked[i] {
			continue
		}
		op := j.ops[i]
		matched := (op.from.name != "" && (op.from.parent == parent || prunedDirs[op.from.parent])) ||
			(op.to.name != "" && (op.to.parent == parent || prunedDirs[op.to.parent])) ||
			deps[op.from] || deps[op.to]
		if !matched {
			continue
		}
		if op.from.name != "" {
			deps[op.from] = true
		}
		if op.to.name != "" {
			deps[op.to] = true
		}
		if op.savedDir != (fileID{}) {
			prunedDirs[op.savedDir] = true
		}
		err = errors.Join(err, j.finish(cache, op))
		j.ops[i] = dirOp{}
	}
	return errors.Join(err, j.tidy())
}

// rollbackDeletedInodes returns file inodes whose remaining visible link count
// drops to 0 after rollback executes its os.RemoveAll(j.path(op.to)) operations.
// PowerCut skips torn-flushing these inodes so TornFiles and TornBytes never
// report files that rollback immediately deletes. This set is unsynced creates,
// not unsynced removals; removal telemetry is removedInodes.
func (j *dirJournal) rollbackDeletedInodes(cache *pageCache) map[fileID]bool {
	removed := make(map[fileID]uint64)
	nlinks := make(map[fileID]uint64)
	visitedEntries := make(map[entry]bool)
	visitedDirs := make(map[fileID]bool)
	var forced map[fileID]bool

	recordFile := func(id fileID, nlink uint64) {
		removed[id]++
		nlinks[id] = nlink
	}

	walkDir := func(rootPath string, rootID fileID) {
		if visitedDirs[rootID] {
			return
		}
		visitedDirs[rootID] = true
		dirIDs := map[string]fileID{rootPath: rootID}
		_ = filepath.WalkDir(rootPath, func(p string, d iofs.DirEntry, walkErr error) error {
			if walkErr != nil {
				return nil
			}
			if p == rootPath {
				return nil
			}
			if parentID, ok := dirIDs[filepath.Dir(p)]; ok {
				e := entry{parent: parentID, name: d.Name()}
				if visitedEntries[e] {
					if d.IsDir() {
						return filepath.SkipDir
					}
					return nil
				}
				visitedEntries[e] = true
			}
			var st unix.Stat_t
			if err := unix.Lstat(p, &st); err != nil {
				return nil
			}
			id := fileID{uint64(st.Dev), st.Ino}
			if st.Mode&unix.S_IFMT == unix.S_IFDIR {
				if visitedDirs[id] {
					return filepath.SkipDir
				}
				visitedDirs[id] = true
				dirIDs[p] = id
				return nil
			}
			recordFile(id, uint64(st.Nlink))
			return nil
		})
	}

	for i, op := range j.ops {
		if op.reversed || op.to.name == "" || op.from.name != "" {
			continue
		}
		cur := op.to
		for _, next := range j.ops[i+1:] {
			if next.reversed {
				continue
			}
			if next.exchange {
				if next.from == cur {
					cur = next.to
				} else if next.to == cur {
					cur = next.from
				}
			} else if next.from == cur {
				if next.to.name != "" {
					cur = next.to
				} else {
					cur = entry{}
					break
				}
			} else if next.to == cur {
				cur = entry{}
				break
			}
		}
		matchedCreated := false
		if cur.name != "" && j.pins[cur.parent] != nil && !visitedEntries[cur] {
			visitedEntries[cur] = true
			p := j.path(cur)
			var st unix.Stat_t
			if err := unix.Lstat(p, &st); err == nil {
				id := fileID{uint64(st.Dev), st.Ino}
				if id == op.created {
					matchedCreated = true
				}
				if st.Mode&unix.S_IFMT == unix.S_IFDIR {
					walkDir(p, id)
				} else {
					recordFile(id, uint64(st.Nlink))
				}
			}
		} else if cur.name != "" && visitedEntries[cur] && op.created != (fileID{}) {
			matchedCreated = true
		}
		if op.created != (fileID{}) && !matchedCreated {
			if forced == nil {
				forced = make(map[fileID]bool)
			}
			forced[op.created] = true
		}
	}

	if len(removed) == 0 && len(forced) == 0 {
		return nil
	}
	var out map[fileID]bool
	add := func(id fileID) {
		if out == nil {
			out = make(map[fileID]bool)
		}
		out[id] = true
	}
	for id := range forced {
		add(id)
	}
	for id, count := range removed {
		if cache.visibleLinkCount(id, nlinks[id]) <= count {
			add(id)
		}
	}
	return out
}

// removedInodes returns inodes whose unsynced removal is still in the journal.
// A removal is an unlink, an rmdir, or the destination of an overwriting rename
// (the stashed backup). A file counts only when its visible link count is
// already 0, so a hard link that still names the inode is not a removed inode.
// Caller must hold cache.mu; the journal has no separate lock.
//
// Parent fsync commits the matching operations and drops them from j.ops, so
// they are absent here. PowerCut reports len of this set and then rollback
// clears those operations. A later cut with no new removals returns nil.
func (j *dirJournal) removedInodes(cache *pageCache) map[fileID]struct{} {
	var out map[fileID]struct{}
	add := func(id fileID) {
		if id == (fileID{}) {
			return
		}
		if out == nil {
			out = make(map[fileID]struct{})
		}
		out[id] = struct{}{}
	}
	for _, op := range j.ops {
		if op.reversed || op.backup == "" {
			continue
		}
		if op.savedDir != (fileID{}) {
			add(op.savedDir)
			continue
		}
		if op.hidden == (fileID{}) {
			continue
		}
		var st unix.Stat_t
		if err := unix.Lstat(op.backup, &st); err != nil {
			continue
		}
		if cache.visibleLinkCount(op.hidden, uint64(st.Nlink)) == 0 {
			add(op.hidden)
		}
	}
	return out
}

func (j *dirJournal) rollback(cache *pageCache) (int, error) {
	defer func() { j.ops = slices.DeleteFunc(j.ops, func(op dirOp) bool { return op == (dirOp{}) }) }()
	count := 0
	var previous uint64
	failed := make(map[entry]bool)
	var err error
	for i := len(j.ops) - 1; i >= 0; i-- {
		op := &j.ops[i]
		if (op.from.name != "" && failed[op.from]) || (op.to.name != "" && failed[op.to]) {
			if op.from.name != "" {
				failed[op.from] = true
			}
			if op.to.name != "" {
				failed[op.to] = true
			}
			continue
		}
		var opErr error
		if op.to.name != "" && !op.reversed {
			if op.exchange {
				opErr = unix.Renameat2(unix.AT_FDCWD, j.path(op.from), unix.AT_FDCWD, j.path(op.to), unix.RENAME_EXCHANGE)
			} else if op.from.name != "" {
				opErr = os.Rename(j.path(op.to), j.path(op.from))
			} else {
				opErr = os.RemoveAll(j.path(op.to))
			}
			if opErr == nil {
				op.reversed = true
			}
		}
		if opErr == nil && op.backup != "" {
			key := op.from
			if op.to.name != "" {
				key = op.to
			}
			opErr = os.Rename(op.backup, j.path(key))
			if opErr == nil {
				op.backup = ""
				op.reversed = true
			}
		}
		if opErr != nil {
			err = errors.Join(err, opErr)
			if op.from.name != "" {
				failed[op.from] = true
			}
			if op.to.name != "" {
				failed[op.to] = true
			}
			continue
		}
		err = errors.Join(err, j.finish(cache, *op))
		if op.group == 0 || op.group != previous {
			count++
		}
		previous = op.group
		j.ops[i] = dirOp{}
	}
	return count, errors.Join(err, j.tidy())
}

func (j *dirJournal) clear(cache *pageCache) error {
	var err error
	for _, op := range j.ops {
		err = errors.Join(err, j.finish(cache, op))
	}
	j.ops = nil
	return errors.Join(err, j.tidy())
}

type loopDir interface {
	fs.FileFsyncdirer
	fs.FileReaddirenter
	fs.FileReleasedirer
	fs.FileSeekdirer
	fs.FileIoctler
}
type cacheDir struct {
	loopDir
	node       *cacheNode
	generation uint64
}

func (n *cacheNode) OpendirHandle(ctx context.Context, flags uint32) (fs.FileHandle, uint32, syscall.Errno) {
	cache := &n.mount.cache
	cache.mu.Lock()
	defer cache.mu.Unlock()
	if cache.closed || ctx.Err() != nil {
		return nil, 0, syscall.EINTR
	}
	handle, opts, errno := n.LoopbackNode.OpendirHandle(ctx, flags)
	if errno != 0 {
		return nil, 0, errno
	}
	dir, ok := handle.(loopDir)
	if !ok {
		if rel, ok := handle.(fs.FileReleasedirer); ok {
			rel.Releasedir(ctx, 0)
		}
		return nil, 0, syscall.ENOTSUP
	}
	// Never allow kernel directory caching so rolled-back entries are never served stale.
	opts &^= fuse.FOPEN_CACHE_DIR | fuse.FOPEN_KEEP_CACHE
	return &cacheDir{dir, n, cache.generation}, opts, 0
}
func (dir *cacheDir) Fsyncdir(ctx context.Context, flags uint32) syscall.Errno {
	if dir.node.mount.cache.cutFence.Load() {
		dir.node.mount.cache.recordFenced()
		return syscall.EIO
	}
	cache := &dir.node.mount.cache
	cache.mu.Lock()
	defer cache.mu.Unlock()
	if cache.cutFence.Load() || cache.frozen {
		cache.recordFenced()
		return syscall.EIO
	}
	if cache.closed || cache.generation != dir.generation {
		return syscall.EIO
	}
	if ctx.Err() != nil {
		return syscall.EINTR
	}
	if errno := dir.loopDir.Fsyncdir(ctx, flags); errno != 0 {
		return errno
	}
	return fs.ToErrno(dir.node.mount.journal.commit(cache, dir.node.id))
}

func (n *cacheNode) created(ctx context.Context, name string, fresh bool, makeNode func() (*fs.Inode, syscall.Errno)) (*fs.Inode, syscall.Errno) {
	if n.mount.cache.cutFence.Load() {
		n.mount.cache.recordFenced()
		return nil, syscall.EIO
	}
	cache := &n.mount.cache
	cache.mu.Lock()
	defer cache.mu.Unlock()
	if cache.cutFence.Load() || cache.frozen {
		cache.recordFenced()
		return nil, syscall.EIO
	}
	if cache.closed || ctx.Err() != nil {
		return nil, syscall.EINTR
	}
	j := &n.mount.journal
	key, err := j.pin(n, name)
	if err != nil {
		return nil, fs.ToErrno(err)
	}
	node, errno := makeNode()
	if errno != 0 {
		j.release(key)
	} else {
		op := dirOp{to: key}
		if fresh {
			if cn, ok := node.Operations().(*cacheNode); ok {
				op.created = cn.id
			}
		}
		j.ops = append(j.ops, op)
	}
	return node, errno
}
func (n *cacheNode) Mkdir(ctx context.Context, name string, mode uint32, out *fuse.EntryOut) (*fs.Inode, syscall.Errno) {
	return n.created(ctx, name, true, func() (*fs.Inode, syscall.Errno) { return n.LoopbackNode.Mkdir(ctx, name, mode, out) })
}
func (n *cacheNode) Mknod(ctx context.Context, name string, mode, rdev uint32, out *fuse.EntryOut) (*fs.Inode, syscall.Errno) {
	return n.created(ctx, name, true, func() (*fs.Inode, syscall.Errno) { return n.LoopbackNode.Mknod(ctx, name, mode, rdev, out) })
}
func (n *cacheNode) Symlink(ctx context.Context, target, name string, out *fuse.EntryOut) (*fs.Inode, syscall.Errno) {
	return n.created(ctx, name, true, func() (*fs.Inode, syscall.Errno) { return n.LoopbackNode.Symlink(ctx, target, name, out) })
}

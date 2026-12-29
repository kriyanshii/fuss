//go:build linux

package crashfs

import (
	"context"
	"math"
	"os"
	"path/filepath"
	"syscall"
	"time"

	"github.com/hanwen/go-fuse/v2/fs"
	"github.com/hanwen/go-fuse/v2/fuse"
	"golang.org/x/sys/unix"
)

var (
	_ fs.NodeStatxer        = (*cacheNode)(nil)
	_ fs.FileStatxer        = (*cacheFile)(nil)
	_ fs.FileAllocater      = (*cacheFile)(nil)
	_ fs.NodeLinker         = (*cacheNode)(nil)
	_ fs.NodeUnlinker       = (*cacheNode)(nil)
	_ fs.NodeRenamer        = (*cacheNode)(nil)
	_ fs.NodeCopyFileRanger = (*cacheNode)(nil)
)

type cacheNode struct {
	fs.LoopbackNode
	mount *FS
	id    fileID
}

func (m *FS) newNode(root *fs.LoopbackRoot, _ *fs.Inode, _ string, st *syscall.Stat_t) fs.InodeEmbedder {
	return &cacheNode{
		LoopbackNode: fs.LoopbackNode{RootData: root},
		mount:        m, id: fileID{uint64(st.Dev), st.Ino},
	}
}

func (c *pageCache) overlayAttr(id fileID, attr *fuse.Attr) {
	attr.Nlink -= min(attr.Nlink, uint32(c.hidden[id]))
	d := c.dirty[id]
	if d == nil {
		return
	}
	attr.Size = uint64(d.size)
	attr.Blocks = (attr.Size + 511) / 512
	if !d.mtime.IsZero() {
		attr.Mtime = uint64(d.mtime.Unix())
		attr.Mtimensec = uint32(d.mtime.Nanosecond())
	}
}

func (c *pageCache) overlayStatx(id fileID, out *fuse.StatxOut) {
	out.Nlink -= min(out.Nlink, uint32(c.hidden[id]))
	d := c.dirty[id]
	if d == nil {
		return
	}
	out.Size = uint64(d.size)
	out.Blocks = (out.Size + 511) / 512
	out.Mask |= unix.STATX_SIZE | unix.STATX_BLOCKS
	if !d.mtime.IsZero() {
		out.Mtime = fuse.SxTime{
			Sec:  uint64(d.mtime.Unix()),
			Nsec: uint32(d.mtime.Nanosecond()),
		}
		out.Mask |= unix.STATX_MTIME
	}
}

func (c *pageCache) visibleLinkCount(id fileID, nlink uint64) uint64 {
	if c == nil {
		return nlink
	}
	hidden := c.hidden[id]
	if nlink <= hidden {
		return 0
	}
	return nlink - hidden
}

func (c *pageCache) visibleLinks(f *os.File) (uint64, error) {
	var st unix.Stat_t
	if err := unix.Fstat(int(f.Fd()), &st); err != nil {
		return 0, err
	}
	return c.visibleLinkCount(fileID{uint64(st.Dev), st.Ino}, uint64(st.Nlink)), nil
}

func (c *pageCache) evictIfUnlinked(id fileID) {
	c.maybeEvict(id, c.visibleLinks)
}

func (n *cacheNode) backingPath() string {
	return filepath.Join(n.RootData.Path, n.Path(n.RootData.RootNode.EmbeddedInode()))
}

func (n *cacheNode) childID(name string) (fileID, bool) {
	full := filepath.Join(n.backingPath(), name)
	var st unix.Stat_t
	if err := unix.Lstat(full, &st); err != nil {
		return fileID{}, false
	}
	return fileID{uint64(st.Dev), st.Ino}, true
}

func (n *cacheNode) Lookup(ctx context.Context, name string, out *fuse.EntryOut) (*fs.Inode, syscall.Errno) {
	c := &n.mount.cache
	c.mu.Lock()
	defer c.mu.Unlock()
	child, errno := n.LoopbackNode.Lookup(ctx, name, out)
	if errno == 0 {
		if cn, ok := child.Operations().(*cacheNode); ok {
			c.overlayAttr(cn.id, &out.Attr)
		}
	}
	return child, errno
}

func isMutatingOpen(flags uint32) bool {
	return flags&(syscall.O_TRUNC|syscall.O_CREAT) != 0 || flags&syscall.O_ACCMODE != syscall.O_RDONLY
}

func (n *cacheNode) Open(ctx context.Context, flags uint32) (fs.FileHandle, uint32, syscall.Errno) {
	if isMutatingOpen(flags) && n.mount.cache.cutFence.Load() {
		n.mount.cache.recordFenced()
		return nil, 0, syscall.EIO
	}
	if n.StableAttr().Mode != syscall.S_IFREG {
		return nil, 0, syscall.ENOTSUP
	}
	c := &n.mount.cache
	c.mu.Lock()
	defer c.mu.Unlock()
	if (c.cutFence.Load() || c.frozen) && isMutatingOpen(flags) {
		c.recordFenced()
		return nil, 0, syscall.EIO
	}
	if c.closed || ctx.Err() != nil {
		return nil, 0, syscall.EINTR
	}
	handle, _, errno := n.LoopbackNode.Open(ctx, backingFlags(flags))
	if errno != 0 {
		return nil, 0, errno
	}
	f, errno := c.wrap(ctx, handle, flags, n.mount.DiskFaults(), n.mount.SlowDisks(), n.mount.CorruptReads(), n.relPath())
	if errno != 0 {
		return nil, 0, errno
	}
	if f.id != n.id {
		_ = f.releaseLocked(ctx)
		return nil, 0, syscall.ESTALE
	}
	if flags&syscall.O_TRUNC != 0 {
		if errno := f.truncate(0); errno != 0 {
			_ = f.releaseLocked(ctx)
			return nil, 0, errno
		}
	}
	return f, n.mount.openFlags(), 0
}

func (n *cacheNode) Create(ctx context.Context, name string, flags, mode uint32, out *fuse.EntryOut) (*fs.Inode, fs.FileHandle, uint32, syscall.Errno) {
	if n.mount.cache.cutFence.Load() {
		n.mount.cache.recordFenced()
		return nil, nil, 0, syscall.EIO
	}
	c := &n.mount.cache
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.cutFence.Load() || c.frozen {
		c.recordFenced()
		return nil, nil, 0, syscall.EIO
	}
	if c.closed || ctx.Err() != nil {
		return nil, nil, 0, syscall.EINTR
	}
	// O_EXCL prevents a stale negative lookup from opening a replacement file.
	j := &n.mount.journal
	key, err := j.pin(n, name)
	if err != nil {
		return nil, nil, 0, fs.ToErrno(err)
	}
	child, handle, _, errno := n.LoopbackNode.Create(ctx, name, backingFlags(flags)|syscall.O_EXCL, mode, out)
	if errno != 0 {
		j.release(key)
		return nil, nil, 0, errno
	}
	childPath := name
	if parent := n.relPath(); parent != "" {
		childPath = parent + "/" + name
	}
	f, errno := c.wrap(ctx, handle, flags, n.mount.DiskFaults(), n.mount.SlowDisks(), n.mount.CorruptReads(), childPath)
	if errno != 0 {
		_ = n.LoopbackNode.Unlink(ctx, name)
		j.release(key)
		return nil, nil, 0, errno
	}
	op := dirOp{to: key}
	if cn, ok := child.Operations().(*cacheNode); ok {
		op.created = cn.id
	}
	j.ops = append(j.ops, op)
	return child, f, n.mount.openFlags(), 0
}

func backingFlags(flags uint32) uint32 {
	if flags&syscall.O_TRUNC != 0 && flags&syscall.O_ACCMODE == syscall.O_RDONLY {
		flags |= syscall.O_RDWR
	}
	return flags&^(syscall.O_TRUNC|syscall.O_APPEND|syscall.O_DIRECT|syscall.O_SYNC|syscall.O_DSYNC) |
		syscall.O_CLOEXEC | syscall.O_NOFOLLOW
}

func (n *cacheNode) Getattr(ctx context.Context, handle fs.FileHandle, out *fuse.AttrOut) syscall.Errno {
	c := &n.mount.cache
	c.mu.Lock()
	defer c.mu.Unlock()
	return n.getattr(ctx, handle, out)
}

func (n *cacheNode) getattr(ctx context.Context, handle fs.FileHandle, out *fuse.AttrOut) syscall.Errno {
	id := n.id
	if f, ok := handle.(*cacheFile); ok {
		handle = f.loop
		id = f.id
	}
	if errno := n.LoopbackNode.Getattr(ctx, handle, out); errno != 0 {
		return errno
	}
	n.mount.cache.overlayAttr(id, &out.Attr)
	return 0
}

func (n *cacheNode) Statx(ctx context.Context, handle fs.FileHandle, flags uint32, mask uint32, out *fuse.StatxOut) syscall.Errno {
	c := &n.mount.cache
	c.mu.Lock()
	defer c.mu.Unlock()
	if f, ok := handle.(*cacheFile); ok {
		return f.statxLocked(flags, mask, out)
	}
	errno := n.LoopbackNode.Statx(ctx, handle, flags, mask, out)
	if errno == syscall.ENOENT && c.openCount[n.id] > 0 {
		if d := c.dirty[n.id]; d != nil {
			return c.statxFD(int(d.backing.Fd()), n.id, flags, mask, out)
		}
	}
	if errno != 0 {
		return errno
	}
	c.overlayStatx(n.id, out)
	return 0
}

func (n *cacheNode) Link(ctx context.Context, target fs.InodeEmbedder, name string, out *fuse.EntryOut) (*fs.Inode, syscall.Errno) {
	return n.created(ctx, name, false, func() (*fs.Inode, syscall.Errno) {
		child, errno := n.LoopbackNode.Link(ctx, target, name, out)
		if errno == 0 {
			if cn, ok := child.Operations().(*cacheNode); ok {
				n.mount.cache.overlayAttr(cn.id, &out.Attr)
			}
		}
		return child, errno
	})
}

func (n *cacheNode) Unlink(ctx context.Context, name string) syscall.Errno {
	return n.remove(ctx, name, false)
}
func (n *cacheNode) Rmdir(ctx context.Context, name string) syscall.Errno {
	return n.remove(ctx, name, true)
}
func (n *cacheNode) remove(ctx context.Context, name string, directory bool) syscall.Errno {
	if n.mount.cache.cutFence.Load() {
		n.mount.cache.recordFenced()
		return syscall.EIO
	}
	c := &n.mount.cache
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.cutFence.Load() || c.frozen {
		c.recordFenced()
		return syscall.EIO
	}
	if c.closed || ctx.Err() != nil {
		return syscall.EINTR
	}
	j := &n.mount.journal
	key, err := j.pin(n, name)
	if err != nil {
		return fs.ToErrno(err)
	}
	op := dirOp{from: key}
	if err = j.save(n, &op, key, directory); err != nil {
		j.release(key)
		_ = j.tidy()
		return fs.ToErrno(err)
	}
	if !directory {
		if errno := n.LoopbackNode.Unlink(ctx, name); errno != 0 {
			_ = j.finish(c, op)
			_ = j.tidy()
			return errno
		}
		c.evictIfUnlinked(op.hidden)
	}
	j.ops = append(j.ops, op)
	return 0
}

func (n *cacheNode) Rename(ctx context.Context, name string, newParent fs.InodeEmbedder, newName string, flags uint32) syscall.Errno {
	if n.mount.cache.cutFence.Load() {
		n.mount.cache.recordFenced()
		return syscall.EIO
	}
	c := &n.mount.cache
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.cutFence.Load() || c.frozen {
		c.recordFenced()
		return syscall.EIO
	}
	if c.closed || ctx.Err() != nil {
		return syscall.EINTR
	}
	np, ok := newParent.(*cacheNode)
	if !ok || np.mount != n.mount {
		return syscall.EXDEV
	}
	if flags != 0 && flags != unix.RENAME_NOREPLACE && flags != unix.RENAME_EXCHANGE {
		return syscall.ENOTSUP
	}
	srcID, srcExists := n.childID(name)
	dstID, hasDst := np.childID(newName)
	if !srcExists {
		return syscall.ENOENT
	}
	if hasDst && flags == unix.RENAME_NOREPLACE {
		return syscall.EEXIST
	}
	if hasDst && srcID == dstID {
		return 0
	}
	j := &n.mount.journal
	from, err := j.pin(n, name)
	if err != nil {
		return fs.ToErrno(err)
	}
	to, err := j.pin(np, newName)
	if err != nil {
		j.release(from)
		return fs.ToErrno(err)
	}
	op := dirOp{from: from, to: to}
	op.exchange = flags == unix.RENAME_EXCHANGE
	info, err := os.Lstat(j.path(from))
	var source dirOp
	if err == nil && !op.exchange && from.parent != to.parent && !info.IsDir() {
		source.from = from
		err = j.save(n, &source, from, false)
	}
	if err == nil && hasDst && !op.exchange {
		err = j.save(n, &op, to, info.IsDir())
	}
	if err != nil {
		if source.backup != "" {
			op.from = entry{}
			_ = j.finish(c, source)
		}
		_ = j.finish(c, op)
		_ = j.tidy()
		return fs.ToErrno(err)
	}
	errno := n.LoopbackNode.Rename(ctx, name, newParent, newName, flags)
	if errno != 0 {
		var restoreErr error
		if op.backup != "" && op.hidden == (fileID{}) {
			if err := os.Rename(op.backup, j.path(to)); err != nil {
				restoreErr = err
			} else {
				op.backup = ""
			}
		}
		if source.backup != "" {
			op.from = entry{}
			_ = j.finish(c, source)
		}
		_ = j.finish(c, op)
		_ = j.tidy()
		if restoreErr != nil {
			return fs.ToErrno(restoreErr)
		}
		return errno
	}
	if source.backup != "" {
		op.from = entry{}
		source.group = j.serial
		op.group = j.serial
		j.ops = append(j.ops, source)
	}
	j.ops = append(j.ops, op)
	if hasDst {
		c.evictIfUnlinked(dstID)
	}
	return errno
}

func (n *cacheNode) Setattr(ctx context.Context, handle fs.FileHandle, in *fuse.SetAttrIn, out *fuse.AttrOut) syscall.Errno {
	if n.mount.cache.cutFence.Load() {
		n.mount.cache.recordFenced()
		return syscall.EIO
	}
	c := &n.mount.cache
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.cutFence.Load() || c.frozen {
		c.recordFenced()
		return syscall.EIO
	}
	if c.closed || ctx.Err() != nil {
		return syscall.EINTR
	}
	f, _ := handle.(*cacheFile)
	if f != nil && f.generation != c.generation {
		return syscall.EIO
	}
	size, resize := in.GetSize()
	if resize && n.StableAttr().Mode != syscall.S_IFREG {
		return syscall.EINVAL
	}
	if resize && size > math.MaxInt64 {
		return syscall.EFBIG
	}
	metadata := *in
	metadata.Valid &^= fuse.FATTR_SIZE
	if f != nil {
		if errno := f.loop.Setattr(ctx, &metadata, out); errno != 0 {
			return errno
		}
	} else if errno := n.LoopbackNode.Setattr(ctx, handle, &metadata, out); errno != 0 {
		return errno
	}
	if in.Valid&fuse.FATTR_MTIME != 0 {
		id := n.id
		if f != nil {
			id = f.id
		}
		if d := c.dirty[id]; d != nil {
			d.mtime = time.Time{}
		}
	}
	if resize {
		if f == nil {
			file, _, errno := n.LoopbackNode.Open(ctx, syscall.O_WRONLY|syscall.O_CLOEXEC|syscall.O_NOFOLLOW)
			if errno != 0 {
				return errno
			}
			f, errno = c.wrap(ctx, file, syscall.O_WRONLY, n.mount.DiskFaults(), n.mount.SlowDisks(), n.mount.CorruptReads(), n.relPath())
			if errno != 0 {
				return errno
			}
			defer f.releaseLocked(ctx)
			if f.id != n.id {
				return syscall.ESTALE
			}
		}
		if errno := f.truncate(int64(size)); errno != 0 {
			return errno
		}
		handle = f
	}
	return n.getattr(ctx, handle, out)
}

type cacheFile struct {
	cache       *pageCache
	diskFault   *DiskFaultController
	slowDisk    *SlowDiskController
	corruptRead *CorruptReadController
	relPath     string
	loop        *fs.LoopbackFile
	fd          int
	id          fileID
	flags       uint32
	generation  uint64
}

func (c *pageCache) wrap(ctx context.Context, handle fs.FileHandle, flags uint32, diskFault *DiskFaultController, slowDisk *SlowDiskController, corruptRead *CorruptReadController, relPath string) (*cacheFile, syscall.Errno) {
	loop := handle.(*fs.LoopbackFile)
	fd, _ := loop.PassthroughFd()
	var st unix.Stat_t
	err := unix.Fstat(fd, &st)
	if err == nil && st.Mode&syscall.S_IFMT != syscall.S_IFREG {
		err = syscall.ENOTSUP
	}
	if err != nil {
		_ = loop.Release(ctx)
		return nil, fs.ToErrno(err)
	}
	f := &cacheFile{cache: c, diskFault: diskFault, slowDisk: slowDisk, corruptRead: corruptRead, relPath: relPath, loop: loop, fd: fd, id: fileID{uint64(st.Dev), st.Ino}, flags: flags, generation: c.generation}
	c.addHandle(f.id)
	return f, 0
}

func (n *cacheNode) relPath() string {
	if n == nil || n.RootData == nil || n.RootData.RootNode == nil {
		return ""
	}
	return n.Path(n.RootData.RootNode.EmbeddedInode())
}

func (f *cacheFile) edit() (*dirtyFile, error) {
	if d := f.cache.dirty[f.id]; d != nil {
		return d, nil
	}
	var st unix.Stat_t
	if err := unix.Fstat(f.fd, &st); err != nil {
		return nil, err
	}
	return f.cache.edit(f.id, st.Size, func() (*os.File, error) {
		fd, err := unix.FcntlInt(uintptr(f.fd), unix.F_DUPFD_CLOEXEC, 0)
		if err != nil {
			return nil, err
		}
		return os.NewFile(uintptr(fd), "crashfs-dirty"), nil
	})
}

func (f *cacheFile) truncate(size int64) syscall.Errno {
	if d := f.cache.dirty[f.id]; d != nil {
		if d.size == size {
			return 0
		}
	} else {
		var st unix.Stat_t
		if err := unix.Fstat(f.fd, &st); err != nil {
			return fs.ToErrno(err)
		}
		if st.Size == size {
			return 0
		}
	}
	d, err := f.edit()
	if err != nil {
		return fs.ToErrno(err)
	}
	d.truncate(size)
	return 0
}

func (f *cacheFile) Read(_ context.Context, buf []byte, off int64) (fuse.ReadResult, syscall.Errno) {
	if errno := f.diskFault.Check(DiskOpRead, f.relPath); errno != 0 {
		return nil, errno
	}
	f.slowDisk.Wait(DiskOpRead, f.relPath)
	f.cache.mu.Lock()
	defer f.cache.mu.Unlock()
	if f.cache.closed || off < 0 {
		return nil, syscall.EIO
	}
	readAt := func(buf []byte, off int64) (int, error) {
		for {
			n, err := unix.Pread(f.fd, buf, off)
			if err != syscall.EINTR {
				return n, err
			}
		}
	}
	var n int
	var err error
	if d := f.cache.dirty[f.id]; d != nil {
		n, err = d.read(buf, off, readAt)
	} else {
		n, err = readAt(buf, off)
	}
	if err != nil {
		return nil, fs.ToErrno(err)
	}
	if n > 0 && f.corruptRead != nil {
		f.corruptRead.Apply(f.relPath, off, buf[:n])
	}
	return fuse.ReadResultData(buf[:n]), 0
}

func (f *cacheFile) Write(ctx context.Context, data []byte, off int64) (uint32, syscall.Errno) {
	if errno := f.diskFault.Check(DiskOpWrite, f.relPath); errno != 0 {
		return 0, errno
	}
	f.slowDisk.Wait(DiskOpWrite, f.relPath)
	if f.flags&(syscall.O_SYNC|syscall.O_DSYNC) != 0 {
		if errno := f.diskFault.Check(DiskOpFsync, f.relPath); errno != 0 {
			return 0, errno
		}
		f.slowDisk.Wait(DiskOpFsync, f.relPath)
	}
	if f.cache.cutFence.Load() {
		f.cache.recordFenced()
		return 0, syscall.EIO
	}
	f.cache.mu.Lock()
	defer f.cache.mu.Unlock()
	if errno := f.mutateErrno(ctx); errno != 0 {
		return 0, errno
	}
	if len(data) == 0 {
		return 0, 0
	}
	if off < 0 || off > math.MaxInt64-int64(len(data)) {
		return 0, syscall.EFBIG
	}
	d, err := f.edit()
	if err != nil {
		return 0, fs.ToErrno(err)
	}
	if f.flags&syscall.O_APPEND != 0 {
		off = d.size
		if off > math.MaxInt64-int64(len(data)) {
			return 0, syscall.EFBIG
		}
	}
	d.write(off, data)
	if errno := f.syncWrite(); errno != 0 {
		return 0, errno
	}
	return uint32(len(data)), 0
}

func (f *cacheFile) mutateErrno(ctx context.Context) syscall.Errno {
	if f.cache.cutFence.Load() || f.cache.frozen {
		f.cache.recordFenced()
		return syscall.EIO
	}
	if f.cache.closed || f.generation != f.cache.generation {
		return syscall.EIO
	}
	if ctx.Err() != nil {
		return syscall.EINTR
	}
	return 0
}

func (c *pageCache) statxFD(fd int, id fileID, flags uint32, mask uint32, out *fuse.StatxOut) syscall.Errno {
	var st unix.Statx_t
	if err := unix.Statx(fd, "", int(flags)|unix.AT_EMPTY_PATH, int(mask), &st); err != nil {
		return fs.ToErrno(err)
	}
	out.FromStatx(&st)
	c.overlayStatx(id, out)
	return 0
}

func (f *cacheFile) statxLocked(flags uint32, mask uint32, out *fuse.StatxOut) syscall.Errno {
	return f.cache.statxFD(f.fd, f.id, flags, mask, out)
}

func (f *cacheFile) Statx(_ context.Context, flags uint32, mask uint32, out *fuse.StatxOut) syscall.Errno {
	f.cache.mu.Lock()
	defer f.cache.mu.Unlock()
	return f.statxLocked(flags, mask, out)
}

func (f *cacheFile) syncWrite() syscall.Errno {
	if f.flags&(syscall.O_SYNC|syscall.O_DSYNC) == 0 {
		return 0
	}
	return fs.ToErrno(f.sync())
}

func (f *cacheFile) sync() error {
	return f.cache.sync(f.id, func() error { return unix.Fsync(f.fd) })
}

func (f *cacheFile) Fsync(ctx context.Context, _ uint32) syscall.Errno {
	if errno := f.diskFault.Check(DiskOpFsync, f.relPath); errno != 0 {
		return errno
	}
	f.slowDisk.Wait(DiskOpFsync, f.relPath)
	if f.cache.cutFence.Load() {
		f.cache.recordFenced()
		return syscall.EIO
	}
	f.cache.mu.Lock()
	defer f.cache.mu.Unlock()
	if errno := f.mutateErrno(ctx); errno != 0 {
		return errno
	}
	return fs.ToErrno(f.sync())
}

// Flush runs on close(2) and leaves the simulated page cache intact.
// It must never block on cache.mu or fail with EIO while frozen so SIGKILL
// and waitpid can finish tearing down descriptors and MAP_SHARED VMAs cleanly.
func (f *cacheFile) Flush(_ context.Context) syscall.Errno {
	return 0
}
func (f *cacheFile) Allocate(context.Context, uint64, uint64, uint32) syscall.Errno {
	if f.cache.cutFence.Load() {
		f.cache.recordFenced()
		return syscall.EIO
	}
	return syscall.EOPNOTSUPP
}

func (f *cacheFile) releaseLocked(ctx context.Context) syscall.Errno {
	f.cache.dropHandle(f.id)
	errno := f.loop.Release(ctx)
	f.cache.evictIfUnlinked(f.id)
	return errno
}

func (f *cacheFile) Release(ctx context.Context) syscall.Errno {
	f.cache.mu.Lock()
	defer f.cache.mu.Unlock()
	return f.releaseLocked(ctx)
}

func (n *cacheNode) CopyFileRange(_ context.Context, _ fs.FileHandle, _ uint64, _ *fs.Inode, _ fs.FileHandle, _ uint64, _ uint64, _ uint64) (uint32, syscall.Errno) {
	if n.mount.cache.cutFence.Load() {
		n.mount.cache.recordFenced()
		return 0, syscall.EIO
	}
	return 0, syscall.EOPNOTSUPP
}

func (n *cacheNode) Setxattr(ctx context.Context, attr string, data []byte, flags uint32) syscall.Errno {
	if n.mount.cache.cutFence.Load() {
		n.mount.cache.recordFenced()
		return syscall.EIO
	}
	c := &n.mount.cache
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.cutFence.Load() || c.frozen {
		c.recordFenced()
		return syscall.EIO
	}
	if c.closed || ctx.Err() != nil {
		return syscall.EINTR
	}
	return n.LoopbackNode.Setxattr(ctx, attr, data, flags)
}

func (n *cacheNode) Removexattr(ctx context.Context, attr string) syscall.Errno {
	if n.mount.cache.cutFence.Load() {
		n.mount.cache.recordFenced()
		return syscall.EIO
	}
	c := &n.mount.cache
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.cutFence.Load() || c.frozen {
		c.recordFenced()
		return syscall.EIO
	}
	if c.closed || ctx.Err() != nil {
		return syscall.EINTR
	}
	return n.LoopbackNode.Removexattr(ctx, attr)
}

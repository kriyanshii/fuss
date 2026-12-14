//go:build linux

package crashfs

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"sync"
	"syscall"
	"testing"
	"time"

	"github.com/hanwen/go-fuse/v2/fs"
	"golang.org/x/sys/unix"
)

func TestMountedCrashFS(t *testing.T) {
	device, err := os.OpenFile("/dev/fuse", os.O_RDWR, 0)
	if err != nil {
		t.Skipf("/dev/fuse unavailable: %v", err)
	}
	device.Close()
	backingDir, mountDir := t.TempDir(), t.TempDir()
	mount, err := Mount(backingDir, mountDir+"/")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := mount.Close(); err != nil {
			t.Error(err)
		}
	})
	assertMounted(t, mountDir, true)
	path := filepath.Join(mountDir, "file")
	backing := filepath.Join(backingDir, "file")
	dropFileData := func() DropStats {
		syncDir(t, mountDir)
		return mount.DropDirty()
	}

	t.Run("close discards on power cut", func(t *testing.T) {
		f := openFile(t, path, os.O_CREATE|os.O_RDWR, 0o600)
		writeString(t, f, "unflushed")
		checkSize(t, f, 9)
		checkFile(t, path, "unflushed")
		checkFile(t, backing, "")
		closeFile(t, f)
		if got := dropFileData(); got != (DropStats{Files: 1, Bytes: 9}) {
			t.Fatalf("drop = %+v", got)
		}
		checkFile(t, path, "")
	})

	t.Run("fsync persists, truncation is volatile", func(t *testing.T) {
		f := openFile(t, path, os.O_WRONLY, 0)
		writeString(t, f, "durable")
		if err := f.Sync(); err != nil {
			t.Fatal(err)
		}
		closeFile(t, f)
		if got := dropFileData(); got != (DropStats{}) {
			t.Fatalf("drop = %+v", got)
		}
		checkFile(t, path, "durable")
		checkFile(t, backing, "durable")

		f = openFile(t, path, os.O_RDWR|os.O_TRUNC, 0)
		checkSize(t, f, 0)
		if err := f.Truncate(3); err != nil {
			t.Fatal(err)
		}
		closeFile(t, f)
		checkFile(t, path, "\x00\x00\x00")
		checkFile(t, backing, "durable")
		if got := dropFileData(); got != (DropStats{Files: 1}) {
			t.Fatalf("drop = %+v", got)
		}
		checkFile(t, path, "durable")
	})

	t.Run("rename preserves pending data and fdatasync", func(t *testing.T) {
		dir := filepath.Join(mountDir, "dir")
		if err := os.Mkdir(dir, 0o700); err != nil {
			t.Fatal(err)
		}
		f := openFile(t, path, os.O_WRONLY|os.O_APPEND, 0)
		writeString(t, f, "+")
		newPath := filepath.Join(dir, "new")
		if err := os.Rename(path, newPath); err != nil {
			t.Fatal(err)
		}
		checkFile(t, newPath, "durable+")
		checkFile(t, filepath.Join(backingDir, "dir", "new"), "durable")
		if err := unix.Fdatasync(int(f.Fd())); err != nil {
			t.Fatal(err)
		}
		closeFile(t, f)
		syncDir(t, dir)
		dropFileData()
		checkFile(t, newPath, "durable+")
		if err := os.Remove(newPath); err != nil {
			t.Fatal(err)
		}
		syncDir(t, dir)
		if _, err := os.Stat(filepath.Join(backingDir, "dir", "new")); !errors.Is(err, os.ErrNotExist) {
			t.Fatalf("backing after unlink: %v", err)
		}
	})

	t.Run("synchronous opens", func(t *testing.T) {
		for _, flag := range []int{syscall.O_SYNC, syscall.O_DSYNC} {
			f := openFile(t, path, os.O_CREATE|os.O_WRONLY|os.O_TRUNC|flag, 0o600)
			writeString(t, f, "sync")
			checkFile(t, backing, "sync")
			closeFile(t, f)
			if got := dropFileData(); got != (DropStats{}) {
				t.Fatalf("drop = %+v", got)
			}
			checkFile(t, path, "sync")
			f = openFile(t, path, os.O_RDWR|flag, 0)
			if err := f.Truncate(1); err != nil {
				t.Fatal(err)
			}
			closeFile(t, f)
			checkFile(t, path, "s")
			if got := dropFileData(); got != (DropStats{Files: 1}) {
				t.Fatalf("drop after truncate = %+v", got)
			}
			checkFile(t, path, "sync")
		}
	})

	t.Run("concurrent drop fences old writes", func(t *testing.T) {
		f := openFile(t, path, os.O_WRONLY, 0)
		defer closeFile(t, f)
		var writers sync.WaitGroup
		for i := range 12 {
			writers.Go(func() {
				if _, err := f.WriteAt([]byte{'x'}, int64(i)); err != nil && !errors.Is(err, syscall.EIO) {
					t.Errorf("write during cut: %v", err)
				}
			})
		}
		dropFileData()
		writers.Wait()
		if _, err := f.WriteAt([]byte("late"), 0); !errors.Is(err, syscall.EIO) {
			t.Fatalf("write from pre-cut handle: %v", err)
		}
		checkFile(t, path, "sync")
		checkFile(t, backing, "sync")
	})

	t.Run("statx overlays dirty size and handles open-unlinked files", func(t *testing.T) {
		p := filepath.Join(mountDir, "statx-file")
		f := openFile(t, p, os.O_CREATE|os.O_RDWR|os.O_TRUNC, 0o600)
		writeString(t, f, "unsynced-statx")

		var stx unix.Statx_t
		if err := unix.Statx(unix.AT_FDCWD, p, 0, unix.STATX_SIZE|unix.STATX_BLOCKS|unix.STATX_MTIME, &stx); err != nil {
			t.Fatalf("path statx failed: %v", err)
		}
		if stx.Size != uint64(len("unsynced-statx")) {
			t.Fatalf("path statx size = %d; want %d", stx.Size, len("unsynced-statx"))
		}
		if stx.Blocks == 0 {
			t.Fatalf("path statx blocks = 0 for dirty file")
		}

		// Unlink while open: AT_EMPTY_PATH statx must still succeed with dirty size.
		if err := os.Remove(p); err != nil {
			t.Fatal(err)
		}
		var fdStx unix.Statx_t
		if err := unix.Statx(int(f.Fd()), "", unix.AT_EMPTY_PATH, unix.STATX_SIZE|unix.STATX_BLOCKS, &fdStx); err != nil {
			t.Fatalf("open-unlinked statx failed: %v", err)
		}
		if fdStx.Size != uint64(len("unsynced-statx")) {
			t.Fatalf("open-unlinked statx size = %d; want %d", fdStx.Size, len("unsynced-statx"))
		}
		closeFile(t, f)
		// Wait briefly for async FUSE_RELEASE and verify Release evicted the
		// unlinked dirty inode without needing DropDirty.
		deadline := time.Now().Add(2 * time.Second)
		for time.Now().Before(deadline) {
			mount.cache.mu.Lock()
			n := len(mount.cache.dirty)
			mount.cache.mu.Unlock()
			if n == 0 {
				break
			}
			time.Sleep(5 * time.Millisecond)
		}
		mount.cache.mu.Lock()
		remaining := len(mount.cache.dirty)
		mount.cache.mu.Unlock()
		if remaining != 0 {
			t.Fatalf("dirty entries remaining after closing open-unlinked file = %d; want 0", remaining)
		}
		if got := dropFileData(); got != (DropStats{}) {
			t.Fatalf("drop after closing open-unlinked dirty file = %+v; want zero", got)
		}
	})

	t.Run("evict unreachable dirty files on unlink and rename overwrite", func(t *testing.T) {
		tmp := filepath.Join(mountDir, "dirty-temp")
		f := openFile(t, tmp, os.O_CREATE|os.O_RDWR|os.O_TRUNC, 0o600)
		writeString(t, f, "ephemeral")
		closeFile(t, f)
		if err := os.Remove(tmp); err != nil {
			t.Fatal(err)
		}
		if got := dropFileData(); got != (DropStats{}) {
			t.Fatalf("drop after unlink of closed dirty file = %+v; want zero", got)
		}

		// Overwriting a closed dirty file via Rename also evicts it.
		victim := filepath.Join(mountDir, "victim")
		vf := openFile(t, victim, os.O_CREATE|os.O_RDWR|os.O_TRUNC, 0o600)
		writeString(t, vf, "dirty-victim")
		closeFile(t, vf)

		repl := filepath.Join(mountDir, "replacement")
		rf := openFile(t, repl, os.O_CREATE|os.O_RDWR|os.O_TRUNC, 0o600)
		writeString(t, rf, "clean")
		if err := rf.Sync(); err != nil {
			t.Fatal(err)
		}
		closeFile(t, rf)

		if err := os.Rename(repl, victim); err != nil {
			t.Fatal(err)
		}
		if got := dropFileData(); got != (DropStats{}) {
			t.Fatalf("drop after rename overwrite of dirty file = %+v; want zero", got)
		}
		checkFile(t, victim, "clean")
		if err := os.Remove(victim); err != nil {
			t.Fatal(err)
		}
	})

	t.Run("hard link exposes dirty size and data", func(t *testing.T) {
		src := filepath.Join(mountDir, "link-src")
		dst := filepath.Join(mountDir, "link-dst")
		f := openFile(t, src, os.O_CREATE|os.O_RDWR|os.O_TRUNC, 0o600)
		writeString(t, f, "dirty-link-data")
		closeFile(t, f)

		if err := os.Link(src, dst); err != nil {
			t.Fatal(err)
		}
		st, err := os.Stat(dst)
		if err != nil {
			t.Fatal(err)
		}
		if st.Size() != int64(len("dirty-link-data")) {
			t.Fatalf("hardlink stat size = %d; want %d", st.Size(), len("dirty-link-data"))
		}
		var stx unix.Statx_t
		if err := unix.Statx(unix.AT_FDCWD, dst, 0, unix.STATX_SIZE, &stx); err != nil {
			t.Fatal(err)
		}
		if stx.Size != uint64(len("dirty-link-data")) {
			t.Fatalf("hardlink statx size = %d; want %d", stx.Size, len("dirty-link-data"))
		}
		checkFile(t, dst, "dirty-link-data")

		// Unlinking one name keeps dirty data because nlink is still 1.
		if err := os.Remove(src); err != nil {
			t.Fatal(err)
		}
		checkFile(t, dst, "dirty-link-data")
		if got := dropFileData(); got != (DropStats{Files: 1, Bytes: int64(len("dirty-link-data"))}) {
			t.Fatalf("drop with remaining hardlink = %+v", got)
		}
		checkFile(t, dst, "")
		if err := os.Remove(dst); err != nil {
			t.Fatal(err)
		}
	})

	t.Run("freeze blocks mutating handlers during power cut", func(t *testing.T) {
		fp := filepath.Join(mountDir, "frozen-file")
		f := openFile(t, fp, os.O_CREATE|os.O_RDWR|os.O_TRUNC, 0o600)
		writeString(t, f, "durable-before-freeze")
		if err := f.Sync(); err != nil {
			t.Fatal(err)
		}

		syncDir(t, mountDir)
		mount.Freeze()
		if _, err := f.WriteAt([]byte("nope"), 0); !errors.Is(err, syscall.EIO) {
			t.Fatalf("write while frozen = %v; want EIO", err)
		}
		if _, err := os.OpenFile(fp, os.O_WRONLY|os.O_TRUNC, 0); !errors.Is(err, syscall.EIO) {
			t.Fatalf("open(O_TRUNC) while frozen = %v; want EIO", err)
		}
		if err := os.Truncate(fp, 0); !errors.Is(err, syscall.EIO) {
			t.Fatalf("truncate while frozen = %v; want EIO", err)
		}
		if _, err := os.OpenFile(filepath.Join(mountDir, "new-frozen"), os.O_CREATE|os.O_WRONLY, 0o600); !errors.Is(err, syscall.EIO) {
			t.Fatalf("create while frozen = %v; want EIO", err)
		}
		if err := os.Link(fp, filepath.Join(mountDir, "link-frozen")); !errors.Is(err, syscall.EIO) {
			t.Fatalf("link while frozen = %v; want EIO", err)
		}
		if err := os.Rename(fp, filepath.Join(mountDir, "renamed-frozen")); !errors.Is(err, syscall.EIO) {
			t.Fatalf("rename while frozen = %v; want EIO", err)
		}
		if err := os.Remove(fp); !errors.Is(err, syscall.EIO) {
			t.Fatalf("unlink while frozen = %v; want EIO", err)
		}

		if got := mount.DropDirty(); got != (DropStats{FencedOps: 7}) {
			t.Fatalf("drop while frozen = %+v; want {FencedOps:7}", got)
		}
		if got := mount.FencedOpsDropped(); got != 7 {
			t.Fatalf("FencedOpsDropped = %d; want 7", got)
		}
		mount.Unfreeze()
		closeFile(t, f)

		checkFile(t, fp, "durable-before-freeze")
		checkFile(t, filepath.Join(backingDir, "frozen-file"), "durable-before-freeze")
		if err := os.Remove(fp); err != nil {
			t.Fatal(err)
		}
	})

	if err := mount.Close(); err != nil {
		t.Fatal(err)
	}
	assertMounted(t, mountDir, false)
	entries, err := os.ReadDir(mountDir)
	if err != nil || len(entries) != 0 {
		t.Fatalf("underlying mount dir: %v, %v", entries, err)
	}
	if _, err := Mount(backingDir, backingDir+"/"); err == nil {
		t.Fatal("accepted same backing and mount dir")
	}
	assertMounted(t, backingDir, false)
}

func TestPreCancelledFileWriteLeavesCacheClean(t *testing.T) {
	c := pageCache{}
	f := cacheFile{cache: &c}
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if n, errno := f.Write(ctx, []byte("cancelled"), 0); n != 0 || errno != syscall.EINTR {
		t.Fatalf("cancelled write = %d, %v; want 0, EINTR", n, errno)
	}
	if n, errno := f.Write(context.Background(), nil, 0); n != 0 || errno != fs.OK {
		t.Fatalf("empty write = %d, %v", n, errno)
	}
	if got := c.discard(); got != (DropStats{}) {
		t.Fatalf("drop = %+v", got)
	}
}

func TestCancelledContextReturnsEINTRUnfrozenAndEIOFrozen(t *testing.T) {
	backingFile := openFile(t, filepath.Join(t.TempDir(), "data"), os.O_CREATE|os.O_RDWR, 0o600)
	var st syscall.Stat_t
	if err := syscall.Fstat(int(backingFile.Fd()), &st); err != nil {
		t.Fatal(err)
	}
	id := fileID{uint64(st.Dev), st.Ino}

	m := &FS{}
	node := &cacheNode{mount: m, id: fileID{dev: 1, ino: 2}}
	m.journal.ops = []dirOp{{to: entry{parent: node.id, name: "pending"}}}
	dir := &cacheDir{node: node}
	file := &cacheFile{cache: &m.cache, fd: int(backingFile.Fd()), id: id}

	ctx, cancel := context.WithCancel(context.Background())
	cancel()

	// Unfrozen mount: pre-cancelled ctx must return EINTR without mutating
	// pageCache or committing journal ops.
	if errno := dir.Fsyncdir(ctx, 0); errno != syscall.EINTR {
		t.Fatalf("unfrozen Fsyncdir(cancelled) = %v; want EINTR", errno)
	}
	if len(m.journal.ops) != 1 {
		t.Fatalf("unfrozen Fsyncdir(cancelled) mutated journal: ops=%d", len(m.journal.ops))
	}
	if n, errno := file.Write(ctx, []byte("interrupted"), 0); n != 0 || errno != syscall.EINTR {
		t.Fatalf("unfrozen Write(cancelled) = %d, %v; want 0, EINTR", n, errno)
	}
	if len(m.cache.dirty) != 0 {
		t.Fatalf("unfrozen Write(cancelled) dirtied cache: %d files", len(m.cache.dirty))
	}
	// Stage a dirty write using an active ctx, then interrupt Fsync.
	if n, errno := file.Write(context.Background(), []byte("dirty"), 0); n != 5 || errno != 0 {
		t.Fatalf("Write(active) = %d, %v", n, errno)
	}
	if errno := file.Fsync(ctx, 0); errno != syscall.EINTR {
		t.Fatalf("unfrozen Fsync(cancelled) = %v; want EINTR", errno)
	}
	if len(m.cache.dirty) != 1 {
		t.Fatalf("unfrozen Fsync(cancelled) flushed dirty cache: %d files", len(m.cache.dirty))
	}
	if errno := file.Flush(ctx); errno != 0 {
		t.Fatalf("unfrozen Flush(cancelled) = %v; want 0", errno)
	}
	if got := m.FencedOpsDropped(); got != 0 {
		t.Fatalf("unfrozen FencedOpsDropped = %d; want 0", got)
	}

	// Frozen via Freeze() (cutFence + frozen): EIO must outrank ctx.Err() for
	// mutating ops, while Flush still returns 0 so teardown never hangs.
	m.Freeze()
	if errno := dir.Fsyncdir(ctx, 0); errno != syscall.EIO {
		t.Fatalf("frozen Fsyncdir(cancelled) = %v; want EIO", errno)
	}
	if n, errno := file.Write(ctx, []byte("frozen"), 0); n != 0 || errno != syscall.EIO {
		t.Fatalf("frozen Write(cancelled) = %d, %v; want 0, EIO", n, errno)
	}
	if errno := file.Fsync(ctx, 0); errno != syscall.EIO {
		t.Fatalf("frozen Fsync(cancelled) = %v; want EIO", errno)
	}
	if errno := file.Flush(ctx); errno != 0 {
		t.Fatalf("frozen Flush(cancelled) = %v; want 0", errno)
	}
	if got := m.FencedOpsDropped(); got != 3 {
		t.Fatalf("frozen FencedOpsDropped = %d; want 3", got)
	}

	// Also verify the under-mutex frozen flag outranks ctx.Err() even if
	// cutFence was not observed on the fast path.
	m.cache.cutFence.Store(false)
	m.cache.freeze()
	if errno := dir.Fsyncdir(ctx, 0); errno != syscall.EIO {
		t.Fatalf("mu-frozen Fsyncdir(cancelled) = %v; want EIO", errno)
	}
	if n, errno := file.Write(ctx, []byte("frozen"), 0); n != 0 || errno != syscall.EIO {
		t.Fatalf("mu-frozen Write(cancelled) = %d, %v; want 0, EIO", n, errno)
	}
	if errno := file.Fsync(ctx, 0); errno != syscall.EIO {
		t.Fatalf("mu-frozen Fsync(cancelled) = %v; want EIO", errno)
	}
	if errno := node.Setxattr(ctx, "user.x", []byte("v"), 0); errno != syscall.EIO {
		t.Fatalf("mu-frozen Setxattr(cancelled) = %v; want EIO", errno)
	}
	if errno := node.Removexattr(ctx, "user.x"); errno != syscall.EIO {
		t.Fatalf("mu-frozen Removexattr(cancelled) = %v; want EIO", errno)
	}
	if got := m.FencedOpsDropped(); got != 8 {
		t.Fatalf("mu-frozen FencedOpsDropped = %d; want 8", got)
	}
	// Closed mount: Setxattr/Removexattr must return EINTR without mutating backing state.
	m.cache.unfreeze()
	m.cache.closed = true
	if errno := node.Setxattr(context.Background(), "user.x", []byte("v"), 0); errno != syscall.EINTR {
		t.Fatalf("closed Setxattr = %v; want EINTR", errno)
	}
	if errno := node.Removexattr(context.Background(), "user.x"); errno != syscall.EINTR {
		t.Fatalf("closed Removexattr = %v; want EINTR", errno)
	}

	// Clean up dirty handle before TempDir removal.
	_ = m.cache.discard()
}

func assertMounted(t *testing.T, path string, want bool) {
	t.Helper()
	mounted, err := isMounted(path)
	if err != nil || mounted != want {
		t.Fatalf("mounted at %s = %t, %v; want %t", path, mounted, err, want)
	}
}

func checkFile(t *testing.T, path, want string) {
	t.Helper()
	b, err := os.ReadFile(path)
	if err != nil || string(b) != want {
		t.Fatalf("read %s = %q, %v; want %q", path, b, err, want)
	}
}

func openFile(t *testing.T, path string, flags int, mode os.FileMode) *os.File {
	t.Helper()
	f, err := os.OpenFile(path, flags, mode)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = f.Close() })
	return f
}

func writeString(t *testing.T, f *os.File, s string) {
	t.Helper()
	if n, err := f.WriteString(s); err != nil || n != len(s) {
		t.Fatalf("write %q = %d, %v", s, n, err)
	}
}

func closeFile(t *testing.T, f *os.File) {
	t.Helper()
	if err := f.Close(); err != nil {
		t.Fatal(err)
	}
}

func checkSize(t *testing.T, f *os.File, want int64) {
	t.Helper()
	st, err := f.Stat()
	if err != nil || st.Size() != want {
		t.Fatalf("stat = %v, %v; want size %d", st, err, want)
	}
}

func TestMountedCrashFSCloseBusyMount(t *testing.T) {
	device, err := os.OpenFile("/dev/fuse", os.O_RDWR, 0)
	if err != nil {
		t.Skipf("/dev/fuse unavailable: %v", err)
	}
	device.Close()
	backing, dir := t.TempDir(), t.TempDir()
	mount, err := Mount(backing, dir)
	if err != nil {
		t.Fatal(err)
	}
	defer mount.Close()
	f := openFile(t, dir, os.O_RDONLY, 0)
	if err := mount.Close(); err != nil {
		t.Fatal(err)
	}
	assertMounted(t, dir, false)
	closeFile(t, f)
}

func TestMountedCrashFSIOModeMatrix(t *testing.T) {
	device, err := os.OpenFile("/dev/fuse", os.O_RDWR, 0)
	if err != nil {
		t.Skipf("/dev/fuse unavailable: %v", err)
	}
	device.Close()

	for _, mode := range []IOMode{IOModeWriteThrough, IOModeDirect} {
		t.Run(string(mode), func(t *testing.T) {
			backingDir, mountDir := t.TempDir(), t.TempDir()
			mount, err := MountWithOptions(backingDir, mountDir, MountOptions{IOMode: mode})
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(func() {
				if err := mount.Close(); err != nil {
					t.Error(err)
				}
			})
			if mount.IOMode() != mode {
				t.Fatalf("IOMode = %q; want %q", mount.IOMode(), mode)
			}
			wantDirect := mode == IOModeDirect
			if gotDirect := mount.openFlags() != 0; gotDirect != wantDirect {
				t.Fatalf("openFlags = %#x; want direct=%t", mount.openFlags(), wantDirect)
			}

			path := filepath.Join(mountDir, "data")
			backing := filepath.Join(backingDir, "data")

			// 1. Durable write persists across cut; sub-page overwrite & truncate roll back.
			f := openFile(t, path, os.O_CREATE|os.O_RDWR, 0o600)
			writeString(t, f, "0123456789abcdef")
			if err := f.Sync(); err != nil {
				t.Fatal(err)
			}
			syncDir(t, mountDir)
			// Sub-page partial write at non-aligned offset.
			if _, err := f.WriteAt([]byte("XYZ"), 5); err != nil {
				t.Fatal(err)
			}
			checkFile(t, path, "01234XYZ89abcdef")
			checkFile(t, backing, "0123456789abcdef")
			// Volatile shrink + grow via Truncate.
			if err := f.Truncate(4); err != nil {
				t.Fatal(err)
			}
			checkFile(t, path, "0123")
			closeFile(t, f)

			// 2. Unsynced create rolls back via dir journal.
			volatile := filepath.Join(mountDir, "volatile")
			vf := openFile(t, volatile, os.O_CREATE|os.O_RDWR, 0o600)
			writeString(t, vf, "ephemeral")
			closeFile(t, vf)

			st := mount.PowerCut(CutOptions{})
			if st.Err != nil || st.Files < 1 || st.DirOps != 1 {
				t.Fatalf("cut stats = %+v", st)
			}
			checkFile(t, path, "0123456789abcdef")
			if _, err := os.Stat(volatile); !os.IsNotExist(err) {
				t.Fatalf("unsynced file survived cut: %v", err)
			}

			// 3. Torn writes persist a sector prefix and drop the tail.
			tf := openFile(t, path, os.O_WRONLY|os.O_TRUNC, 0)
			payload := make([]byte, 3*4096)
			for i := range payload {
				payload[i] = byte('A' + (i/4096)%3)
			}
			if _, err := tf.Write(payload); err != nil {
				t.Fatal(err)
			}
			closeFile(t, tf)
			torn := mount.PowerCut(CutOptions{TornWrites: true, SectorSize: 4096, Seed: 11})
			if torn.Err != nil || torn.TornFiles != 1 || torn.TornBytes <= 0 || torn.Bytes <= 0 {
				t.Fatalf("torn cut = %+v", torn)
			}
		})
	}
}

package crashfs

import (
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"sync"
	"sync/atomic"
	"syscall"
	"testing"

	"golang.org/x/sys/unix"
)

func syncDir(t *testing.T, path string) {
	t.Helper()
	file, err := os.Open(path)
	if err != nil {
		t.Fatal(err)
	}
	defer closeFile(t, file)
	if err := file.Sync(); err != nil {
		t.Fatal(err)
	}
}

func TestCrashFSDirectoryRollback(t *testing.T) {
	if _, err := os.Stat("/dev/fuse"); os.IsNotExist(err) {
		t.Skip("no FUSE device")
	}
	root := t.TempDir()
	backing, mounted := filepath.Join(root, "backing"), filepath.Join(root, "mounted")
	must := func(err error) {
		t.Helper()
		if err != nil {
			t.Fatal(err)
		}
	}
	must(os.Mkdir(backing, 0700))
	must(os.Mkdir(mounted, 0700))
	mount, err := Mount(backing, mounted)
	must(err)
	t.Cleanup(func() {
		if err := mount.Close(); err != nil {
			t.Error(err)
		}
	})
	write := func(path, value string) {
		file := openFile(t, path, os.O_CREATE|os.O_TRUNC|os.O_WRONLY, 0600)
		writeString(t, file, value)
		must(file.Sync())
		closeFile(t, file)
	}
	cut := func(want int) {
		t.Helper()
		if stats := mount.DropDirty(); stats != (DropStats{DirOps: want}) {
			t.Fatalf("drop = %+v, want %d metadata operations", stats, want)
		}
		mount.cache.mu.Lock()
		hiddenCount := len(mount.cache.hidden)
		pinCount := len(mount.journal.pins)
		mount.cache.mu.Unlock()
		if hiddenCount != 0 || pinCount != 0 {
			t.Fatalf("leaked journal state after cut: hidden=%d pins=%d", hiddenCount, pinCount)
		}
		if names, _ := filepath.Glob(filepath.Join(root, ".crashfs-undo-*")); len(names) != 0 {
			t.Fatalf("remaining backups: %v", names)
		}
	}
	absent := func(path string) {
		t.Helper()
		if _, err := os.Lstat(path); !errors.Is(err, os.ErrNotExist) {
			t.Fatalf("%s: expected absent, got %v", path, err)
		}
	}
	target, tmp := filepath.Join(mounted, "target"), filepath.Join(mounted, "tmp")
	write(target, "old")
	cut(1)
	absent(target)
	write(target, "old")
	syncDir(t, mounted)
	cut(0)
	checkFile(t, target, "old")
	write(tmp, "new")
	must(os.Rename(tmp, target))
	cut(2)
	checkFile(t, target, "old")
	absent(tmp)
	write(tmp, "new")
	must(os.Rename(tmp, target))
	syncDir(t, mounted)
	cut(0)
	checkFile(t, target, "new")
	must(os.Remove(target))
	cut(1)
	checkFile(t, target, "new")
	must(os.Remove(target))
	syncDir(t, mounted)
	cut(0)
	absent(target)
	dir := filepath.Join(mounted, "sub")
	must(os.Mkdir(dir, 0700))
	nested := filepath.Join(dir, "entry")
	write(nested, "linked")
	must(os.Link(nested, tmp))
	must(os.Rename(tmp, target))
	must(os.Remove(target))
	must(os.Remove(nested))
	must(os.Remove(dir))
	cut(7)
	absent(dir)
	absent(target)
	absent(tmp)
	must(os.Symlink("missing", target))
	syncDir(t, mounted)
	must(os.Remove(target))
	cut(1)
	link, err := os.Readlink(target)
	must(err)
	if link != "missing" {
		t.Fatalf("restored symlink target %q", link)
	}
	must(os.Mkdir(dir, 0700))
	syncDir(t, mounted)
	write(nested, "source")
	syncDir(t, dir)
	must(os.Rename(nested, tmp))
	syncDir(t, mounted)
	cut(1)
	checkFile(t, nested, "source")
	checkFile(t, tmp, "source")
	original, err := os.Stat(nested)
	must(err)
	alias, err := os.Stat(tmp)
	must(err)
	if !os.SameFile(original, alias) {
		t.Fatal("restored source lost inode identity")
	}
	must(os.Remove(tmp))
	syncDir(t, mounted)
	must(os.Rename(nested, tmp))
	syncDir(t, dir)
	cut(1)
	absent(nested)
	absent(tmp)
	write(nested, "discarded subtree")
	syncDir(t, dir)
	must(os.Remove(nested))
	must(os.Remove(dir))
	syncDir(t, mounted)
	mount.cache.mu.Lock()
	leakedPins := len(mount.journal.pins)
	mount.cache.mu.Unlock()
	if leakedPins != 0 {
		t.Fatalf("leaked pins after committing removed subtree: %d", leakedPins)
	}
	if names, _ := filepath.Glob(filepath.Join(root, ".crashfs-undo-*")); len(names) != 0 {
		t.Fatalf("remaining backups after committing removed subtree: %v", names)
	}
	cut(0)
	absent(dir)
	old, err := os.Open(mounted)
	must(err)
	cut(0)
	write(tmp, "after cut")
	if old.Sync() == nil {
		t.Fatal("pre-cut directory descriptor committed a new name")
	}
	closeFile(t, old)
	cut(1)
	absent(tmp)
}

func mountTestDirSync(t *testing.T) (*FS, string, string) {
	t.Helper()
	if _, err := os.Stat("/dev/fuse"); os.IsNotExist(err) {
		t.Skip("no FUSE device")
	}
	root := t.TempDir()
	backing, mounted := filepath.Join(root, "backing"), filepath.Join(root, "mounted")
	if err := os.Mkdir(backing, 0o700); err != nil {
		t.Fatal(err)
	}
	if err := os.Mkdir(mounted, 0o700); err != nil {
		t.Fatal(err)
	}
	mount, err := Mount(backing, mounted)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := mount.Close(); err != nil {
			t.Error(err)
		}
	})
	return mount, root, mounted
}

func writeSyncedFile(t *testing.T, path, value string) {
	t.Helper()
	file := openFile(t, path, os.O_CREATE|os.O_TRUNC|os.O_WRONLY, 0o600)
	writeString(t, file, value)
	if err := file.Sync(); err != nil {
		t.Fatal(err)
	}
	closeFile(t, file)
}

func TestCrashFSOrphanedDirfdCannotAliasRoot(t *testing.T) {
	mount, _, mounted := mountTestDirSync(t)

	sub := filepath.Join(mounted, "sub")
	other := filepath.Join(mounted, "other")
	keep := filepath.Join(mounted, "keep")
	if err := os.Mkdir(sub, 0o700); err != nil {
		t.Fatal(err)
	}
	if err := os.Mkdir(other, 0o700); err != nil {
		t.Fatal(err)
	}
	writeSyncedFile(t, keep, "root-keep")
	syncDir(t, mounted)

	subfd, err := unix.Open(sub, unix.O_DIRECTORY|unix.O_RDONLY|unix.O_CLOEXEC, 0)
	if err != nil {
		t.Fatal(err)
	}
	defer unix.Close(subfd)
	rootfd, err := unix.Open(mounted, unix.O_DIRECTORY|unix.O_RDONLY|unix.O_CLOEXEC, 0)
	if err != nil {
		t.Fatal(err)
	}
	defer unix.Close(rootfd)

	if err := os.Remove(sub); err != nil {
		t.Fatal(err)
	}
	syncDir(t, mounted)

	err = unix.Unlinkat(subfd, "other", unix.AT_REMOVEDIR)
	if !errors.Is(err, syscall.ENOENT) && !errors.Is(err, syscall.ESTALE) {
		t.Fatalf("unlinkat on removed dirfd = %v; want ENOENT or ESTALE", err)
	}
	if _, err := os.Stat(other); err != nil {
		t.Fatalf("root directory other was disturbed: %v", err)
	}

	err = unix.Renameat(subfd, "keep", rootfd, "keep")
	if !errors.Is(err, syscall.ENOENT) && !errors.Is(err, syscall.ESTALE) {
		t.Fatalf("renameat from removed dirfd = %v; want ENOENT or ESTALE", err)
	}
	checkFile(t, keep, "root-keep")

	if stats := mount.DropDirty(); stats != (DropStats{}) {
		t.Fatalf("drop after failed orphan ops = %+v; want zero", stats)
	}
}

func TestCrashFSCrossDirDirectoryRenameRequiresBothParents(t *testing.T) {
	mount, root, mounted := mountTestDirSync(t)

	d1 := filepath.Join(mounted, "d1")
	d1Sub := filepath.Join(d1, "sub")
	d1Precious := filepath.Join(d1Sub, "precious")
	if err := os.Mkdir(d1, 0o700); err != nil {
		t.Fatal(err)
	}
	syncDir(t, mounted)
	if err := os.Mkdir(d1Sub, 0o700); err != nil {
		t.Fatal(err)
	}
	syncDir(t, d1)
	writeSyncedFile(t, d1Precious, "precious")
	syncDir(t, d1Sub)

	// Unsynced d2 + cross-dir directory move + Fsyncdir(d1) only must roll back
	// atomically without destroying durable d1/sub/precious.
	d2 := filepath.Join(mounted, "d2")
	d2Sub := filepath.Join(d2, "sub")
	if err := os.Mkdir(d2, 0o700); err != nil {
		t.Fatal(err)
	}
	if err := os.Rename(d1Sub, d2Sub); err != nil {
		t.Fatal(err)
	}
	syncDir(t, d1)

	stats := mount.DropDirty()
	if stats.Err != nil || stats.DirOps != 2 {
		t.Fatalf("drop = %+v; want DirOps=2, Err=nil", stats)
	}
	checkFile(t, d1Precious, "precious")
	if _, err := os.Lstat(d2); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("d2 after cut = %v; want ENOENT", err)
	}

	// Syncing both parents commits the cross-directory directory move.
	if err := os.Mkdir(d2, 0o700); err != nil {
		t.Fatal(err)
	}
	syncDir(t, mounted)
	if err := os.Rename(d1Sub, d2Sub); err != nil {
		t.Fatal(err)
	}
	syncDir(t, d2)
	if stats := mount.DropDirty(); stats.Err != nil || stats.DirOps != 1 {
		t.Fatalf("drop with only dstDir synced = %+v; want DirOps=1", stats)
	}
	checkFile(t, d1Precious, "precious")

	if err := os.Rename(d1Sub, d2Sub); err != nil {
		t.Fatal(err)
	}
	syncDir(t, d1)
	syncDir(t, d2)
	if stats := mount.DropDirty(); stats != (DropStats{}) {
		t.Fatalf("drop after syncing both parents = %+v; want zero", stats)
	}
	checkFile(t, filepath.Join(d2Sub, "precious"), "precious")
	if _, err := os.Lstat(d1Sub); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("d1/sub after committed move = %v; want ENOENT", err)
	}

	// Cross-directory RENAME_EXCHANGE also requires both parents synced.
	f1 := filepath.Join(d1, "a")
	f2 := filepath.Join(d2, "b")
	writeSyncedFile(t, f1, "alpha")
	syncDir(t, d1)
	writeSyncedFile(t, f2, "beta")
	syncDir(t, d2)
	if err := unix.Renameat2(unix.AT_FDCWD, f1, unix.AT_FDCWD, f2, unix.RENAME_EXCHANGE); err != nil {
		t.Fatal(err)
	}
	syncDir(t, d1)
	if stats := mount.DropDirty(); stats.Err != nil || stats.DirOps != 1 {
		t.Fatalf("drop after single-parent exchange sync = %+v; want DirOps=1", stats)
	}
	checkFile(t, f1, "alpha")
	checkFile(t, f2, "beta")

	if names, _ := filepath.Glob(filepath.Join(root, ".crashfs-undo-*")); len(names) != 0 {
		t.Fatalf("remaining backups: %v", names)
	}
}

func TestCrashFSUnlinkCreateSameNameRollback(t *testing.T) {
	mount, root, mounted := mountTestDirSync(t)

	target := filepath.Join(mounted, "target")
	writeSyncedFile(t, target, "original")
	syncDir(t, mounted)

	if err := os.Remove(target); err != nil {
		t.Fatal(err)
	}
	writeSyncedFile(t, target, "replacement")

	if stats := mount.DropDirty(); stats != (DropStats{DirOps: 2}) {
		t.Fatalf("drop = %+v; want DirOps=2", stats)
	}
	checkFile(t, target, "original")
	if names, _ := filepath.Glob(filepath.Join(root, ".crashfs-undo-*")); len(names) != 0 {
		t.Fatalf("remaining backups: %v", names)
	}
}

func TestCrashFSFsyncdirIsolation(t *testing.T) {
	mount, _, mounted := mountTestDirSync(t)

	dirA := filepath.Join(mounted, "dirA")
	dirB := filepath.Join(mounted, "dirB")
	if err := os.Mkdir(dirA, 0o700); err != nil {
		t.Fatal(err)
	}
	if err := os.Mkdir(dirB, 0o700); err != nil {
		t.Fatal(err)
	}
	syncDir(t, mounted)

	// Sibling isolation: syncing dirA must not commit dirB.
	fileA := filepath.Join(dirA, "a")
	fileB := filepath.Join(dirB, "b")
	writeSyncedFile(t, fileA, "in-a")
	writeSyncedFile(t, fileB, "in-b")
	syncDir(t, dirA)
	if stats := mount.DropDirty(); stats != (DropStats{DirOps: 1}) {
		t.Fatalf("sibling drop = %+v; want DirOps=1", stats)
	}
	checkFile(t, fileA, "in-a")
	if _, err := os.Lstat(fileB); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("dirB/b survived without Fsyncdir(dirB): %v", err)
	}

	// Child-to-parent isolation: syncing dirA must not commit root.
	rootFile := filepath.Join(mounted, "root-file")
	writeSyncedFile(t, rootFile, "in-root")
	writeSyncedFile(t, fileA, "in-a-2")
	syncDir(t, dirA)
	if stats := mount.DropDirty(); stats != (DropStats{DirOps: 1}) {
		t.Fatalf("child->parent drop = %+v; want DirOps=1", stats)
	}
	if _, err := os.Lstat(rootFile); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("root-file survived from Fsyncdir(dirA): %v", err)
	}

	// Parent-to-child isolation: syncing root must not commit dirA.
	childFile := filepath.Join(dirA, "child-unsynced")
	writeSyncedFile(t, rootFile, "in-root-durable")
	writeSyncedFile(t, childFile, "in-child")
	syncDir(t, mounted)
	if stats := mount.DropDirty(); stats != (DropStats{DirOps: 1}) {
		t.Fatalf("parent->child drop = %+v; want DirOps=1", stats)
	}
	checkFile(t, rootFile, "in-root-durable")
	if _, err := os.Lstat(childFile); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("child-unsynced survived from Fsyncdir(root): %v", err)
	}
}

func TestCrashFSBestEffortRollbackOnReadOnlyDir(t *testing.T) {
	mount, _, mounted := mountTestDirSync(t)

	a := filepath.Join(mounted, "a")
	ro := filepath.Join(mounted, "ro")
	b := filepath.Join(ro, "b")

	writeSyncedFile(t, a, "unsynced-a")
	if err := os.Mkdir(ro, 0o700); err != nil {
		t.Fatal(err)
	}
	writeSyncedFile(t, b, "unsynced-b")
	if err := os.Chmod(ro, 0o500); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		_ = os.Chmod(ro, 0o700)
	})

	stats := mount.DropDirty()
	if os.Geteuid() != 0 {
		if !errors.Is(stats.Err, syscall.EACCES) {
			t.Fatalf("drop err = %v; want EACCES", stats.Err)
		}
		if stats.DirOps != 1 {
			t.Fatalf("drop DirOps = %d; want 1 (root/a rolled back)", stats.DirOps)
		}
	}
	if _, err := os.Lstat(a); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("root/a was not rolled back despite independent EACCES in ro: %v", err)
	}
}

func TestCrashFSDirSyncConcurrent(t *testing.T) {
	mount, root, mounted := mountTestDirSync(t)

	var stop atomic.Bool
	var wg sync.WaitGroup
	for worker := range 4 {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			dir := filepath.Join(mounted, fmt.Sprintf("w%d", id))
			for step := 0; !stop.Load() && step < 40; step++ {
				_ = os.Mkdir(dir, 0o700)
				p1 := filepath.Join(dir, fmt.Sprintf("f%d", step))
				p2 := filepath.Join(dir, fmt.Sprintf("r%d", step))
				if f, err := os.OpenFile(p1, os.O_CREATE|os.O_TRUNC|os.O_WRONLY, 0o600); err == nil {
					_, _ = f.WriteString("payload")
					_ = f.Sync()
					_ = f.Close()
				}
				_ = os.Rename(p1, p2)
				if step%3 == 0 {
					if d, err := os.Open(dir); err == nil {
						_ = d.Sync()
						_ = d.Close()
					}
				}
				_ = os.Remove(p2)
				if step%5 == 0 {
					_ = os.Remove(dir)
				}
			}
		}(worker)
	}

	for range 8 {
		mount.Freeze()
		_ = mount.DropDirty()
		mount.Unfreeze()
		if d, err := os.Open(mounted); err == nil {
			_ = d.Sync()
			_ = d.Close()
		}
	}
	stop.Store(true)
	wg.Wait()

	if stats := mount.DropDirty(); stats.Err != nil {
		t.Fatalf("final drop failed: %+v", stats)
	}
	mount.cache.mu.Lock()
	remainingPins := len(mount.journal.pins)
	remainingOps := len(mount.journal.ops)
	mount.cache.mu.Unlock()
	if remainingPins != 0 || remainingOps != 0 {
		t.Fatalf("journal not clean after final drop: pins=%d ops=%d", remainingPins, remainingOps)
	}
	if names, _ := filepath.Glob(filepath.Join(root, ".crashfs-undo-*")); len(names) != 0 {
		t.Fatalf("remaining backups: %v", names)
	}
}

func TestDirectoryJournalEmpty(t *testing.T) {
	var journal dirJournal
	var cache pageCache
	if err := journal.commit(&cache, fileID{}); err != nil {
		t.Fatal(err)
	}
	if count, err := journal.rollback(&cache); err != nil || count != 0 {
		t.Fatalf("empty rollback = %d, %v", count, err)
	}
	if err := journal.clear(&cache); err != nil {
		t.Fatal(err)
	}
}

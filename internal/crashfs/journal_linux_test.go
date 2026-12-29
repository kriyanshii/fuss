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
	cut := func(dirOps, removed int) {
		t.Helper()
		stats := mount.DropDirty()
		if stats.Err != nil || stats.DirOps != dirOps || stats.RemovedInodes != removed ||
			stats.Files != 0 || stats.Bytes != 0 || stats.TornFiles != 0 || stats.TornBytes != 0 {
			t.Fatalf("drop = %+v, want DirOps=%d RemovedInodes=%d", stats, dirOps, removed)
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
	cut(1, 0)
	absent(target)
	write(target, "old")
	syncDir(t, mounted)
	cut(0, 0)
	checkFile(t, target, "old")
	write(tmp, "new")
	must(os.Rename(tmp, target))
	cut(2, 1)
	checkFile(t, target, "old")
	absent(tmp)
	write(tmp, "new")
	must(os.Rename(tmp, target))
	syncDir(t, mounted)
	cut(0, 0)
	checkFile(t, target, "new")
	must(os.Remove(target))
	cut(1, 1)
	checkFile(t, target, "new")
	must(os.Remove(target))
	syncDir(t, mounted)
	cut(0, 0)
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
	cut(7, 2)
	absent(dir)
	absent(target)
	absent(tmp)
	must(os.Symlink("missing", target))
	syncDir(t, mounted)
	must(os.Remove(target))
	cut(1, 1)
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
	cut(1, 0)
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
	cut(1, 0)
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
	cut(0, 0)
	absent(dir)
	old, err := os.Open(mounted)
	must(err)
	cut(0, 0)
	write(tmp, "after cut")
	if old.Sync() == nil {
		t.Fatal("pre-cut directory descriptor committed a new name")
	}
	closeFile(t, old)
	cut(1, 0)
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

	if stats := mount.DropDirty(); stats != (DropStats{DirOps: 2, RemovedInodes: 1}) {
		t.Fatalf("drop = %+v; want DirOps=2 RemovedInodes=1", stats)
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
	if got := journal.removedInodes(&cache); len(got) != 0 {
		t.Fatalf("empty journal removedInodes = %d", len(got))
	}
}

func testFileID(t *testing.T, path string) fileID {
	t.Helper()
	var st unix.Stat_t
	if err := unix.Lstat(path, &st); err != nil {
		t.Fatal(err)
	}
	return fileID{uint64(st.Dev), st.Ino}
}

func TestRemovedInodesJournalStateMachine(t *testing.T) {
	dir := t.TempDir()
	parent := fileID{9, 9}
	other := fileID{9, 10}
	filePath := filepath.Join(dir, "f")
	backup := filepath.Join(dir, "backup")
	extra := filepath.Join(dir, "extra")
	if err := os.WriteFile(filePath, []byte("durable"), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.Link(filePath, backup); err != nil {
		t.Fatal(err)
	}
	if err := os.Remove(filePath); err != nil {
		t.Fatal(err)
	}
	id := testFileID(t, backup)
	cache := &pageCache{hidden: map[fileID]uint64{id: 1}}
	journal := dirJournal{ops: []dirOp{{
		from:   entry{parent: parent, name: "f"},
		backup: backup,
		hidden: id,
	}}}

	got := journal.removedInodes(cache)
	if _, ok := got[id]; len(got) != 1 || !ok {
		t.Fatalf("unsynced unlink removedInodes = %v; want %v", got, id)
	}

	// A second name still visible: the inode is not removed.
	if err := os.Link(backup, extra); err != nil {
		t.Fatal(err)
	}
	if n := len(journal.removedInodes(cache)); n != 0 {
		t.Fatalf("hard link still visible: removedInodes = %d; want 0", n)
	}
	if err := os.Remove(extra); err != nil {
		t.Fatal(err)
	}
	if n := len(journal.removedInodes(cache)); n != 1 {
		t.Fatalf("last link removed: removedInodes = %d; want 1", n)
	}

	// Two journal ops for one inode count once.
	journal.ops = append(journal.ops, dirOp{
		from:   entry{parent: parent, name: "alias"},
		backup: backup,
		hidden: id,
	})
	if n := len(journal.removedInodes(cache)); n != 1 {
		t.Fatalf("duplicate unlink ops removedInodes = %d; want 1", n)
	}

	// Parent fsync commits the removals and clears them.
	if err := journal.commit(cache, parent); err != nil {
		t.Fatal(err)
	}
	if n := len(journal.removedInodes(cache)); n != 0 {
		t.Fatalf("after parent fsync removedInodes = %d; want 0", n)
	}
	if _, err := os.Lstat(backup); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("backup after commit = %v; want ENOENT", err)
	}

	// rmdir and an overwriting rename are tracked, then a cut clears them.
	dirPath := filepath.Join(dir, "empty")
	dirBackup := filepath.Join(dir, "dir-backup")
	if err := os.Mkdir(dirPath, 0o700); err != nil {
		t.Fatal(err)
	}
	dirID := testFileID(t, dirPath)
	if err := os.Rename(dirPath, dirBackup); err != nil {
		t.Fatal(err)
	}
	replaced := filepath.Join(dir, "replaced")
	replacedBackup := filepath.Join(dir, "replaced-backup")
	if err := os.WriteFile(replaced, []byte("old"), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.Link(replaced, replacedBackup); err != nil {
		t.Fatal(err)
	}
	if err := os.Remove(replaced); err != nil {
		t.Fatal(err)
	}
	replacedID := testFileID(t, replacedBackup)
	cache.hidden[replacedID] = 1
	fresh := fileID{3, 3}
	journal.ops = []dirOp{
		{from: entry{parent: parent, name: "empty"}, backup: dirBackup, savedDir: dirID},
		{from: entry{parent: parent, name: "new"}, to: entry{parent: parent, name: "replaced"}, backup: replacedBackup, hidden: replacedID},
		{to: entry{parent: parent, name: "fresh"}, created: fresh},
	}
	got = journal.removedInodes(cache)
	if len(got) != 2 {
		t.Fatalf("rmdir+overwrite removedInodes = %v; want dir %v and file %v", got, dirID, replacedID)
	}
	if _, ok := got[dirID]; !ok {
		t.Fatalf("rmdir inode %v missing from %v", dirID, got)
	}
	if _, ok := got[replacedID]; !ok {
		t.Fatalf("overwrite inode %v missing from %v", replacedID, got)
	}
	if _, ok := got[fresh]; ok {
		t.Fatalf("unsynced create %v leaked into removedInodes", fresh)
	}

	// Power-cut reset drops the operations. A second cut reports 0.
	journal.ops = nil
	if n := len(journal.removedInodes(cache)); n != 0 {
		t.Fatalf("after power_cut reset removedInodes = %d; want 0", n)
	}
	if n := len(journal.removedInodes(cache)); n != 0 {
		t.Fatalf("second power_cut removedInodes = %d; want 0", n)
	}

	// A removal in another parent survives fsync of this parent.
	keepBackup := filepath.Join(dir, "keep-backup")
	if err := os.WriteFile(filepath.Join(dir, "keep"), []byte("k"), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.Link(filepath.Join(dir, "keep"), keepBackup); err != nil {
		t.Fatal(err)
	}
	if err := os.Remove(filepath.Join(dir, "keep")); err != nil {
		t.Fatal(err)
	}
	keepID := testFileID(t, keepBackup)
	cache.hidden[keepID] = 1
	journal.ops = []dirOp{{
		from:   entry{parent: other, name: "keep"},
		backup: keepBackup,
		hidden: keepID,
	}}
	if err := journal.commit(cache, parent); err != nil {
		t.Fatal(err)
	}
	if n := len(journal.removedInodes(cache)); n != 1 {
		t.Fatalf("other parent after unrelated fsync removedInodes = %d; want 1", n)
	}
}

func TestRemovedInodesConcurrentMutations(t *testing.T) {
	dir := t.TempDir()
	backup := filepath.Join(dir, "backup")
	if err := os.WriteFile(backup, []byte("x"), 0o600); err != nil {
		t.Fatal(err)
	}
	id := testFileID(t, backup)
	var mu sync.Mutex
	cache := &pageCache{hidden: map[fileID]uint64{id: 1}}
	journal := dirJournal{}
	op := dirOp{from: entry{parent: fileID{1, 1}, name: "f"}, backup: backup, hidden: id}

	var wg sync.WaitGroup
	for range 8 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for range 50 {
				mu.Lock()
				journal.ops = append(journal.ops, op)
				_ = journal.removedInodes(cache)
				journal.ops = nil
				if n := len(journal.removedInodes(cache)); n != 0 {
					mu.Unlock()
					t.Errorf("power_cut reset left removedInodes=%d", n)
					return
				}
				mu.Unlock()
			}
		}()
	}
	wg.Wait()
}

func TestRemovedInodesFUSEPowerCut(t *testing.T) {
	mount, _, mounted := mountTestDirSync(t)
	logCut := func(label string, stats DropStats) {
		t.Helper()
		t.Logf("PowerCut telemetry %s: removedInodes=%d dropped_files=%d dropped_bytes=%d dropped_dir_ops=%d err=%v",
			label, stats.RemovedInodes, stats.Files, stats.Bytes, stats.DirOps, stats.Err)
	}

	t.Run("unsynced unlink", func(t *testing.T) {
		path := filepath.Join(mounted, "durable")
		writeSyncedFile(t, path, "kept")
		syncDir(t, mounted)
		if err := os.Remove(path); err != nil {
			t.Fatal(err)
		}
		stats := mount.PowerCut(CutOptions{})
		logCut("unsynced-unlink", stats)
		if stats.Err != nil || stats.RemovedInodes != 1 {
			t.Fatalf("unsynced unlink cut = %+v; want removedInodes=1", stats)
		}
		checkFile(t, path, "kept")
		again := mount.PowerCut(CutOptions{})
		logCut("unsynced-unlink-second", again)
		if again.Err != nil || again.RemovedInodes != 0 {
			t.Fatalf("second cut = %+v; want removedInodes=0", again)
		}
		checkFile(t, path, "kept")
	})

	t.Run("synced unlink", func(t *testing.T) {
		path := filepath.Join(mounted, "durable")
		if err := os.Remove(path); err != nil {
			t.Fatal(err)
		}
		syncDir(t, mounted)
		stats := mount.PowerCut(CutOptions{})
		logCut("synced-unlink", stats)
		if stats.Err != nil || stats.RemovedInodes != 0 {
			t.Fatalf("synced unlink cut = %+v; want removedInodes=0", stats)
		}
		if _, err := os.Lstat(path); !errors.Is(err, os.ErrNotExist) {
			t.Fatalf("synced unlink survived cut: %v", err)
		}
		again := mount.PowerCut(CutOptions{})
		logCut("synced-unlink-second", again)
		if again.Err != nil || again.RemovedInodes != 0 {
			t.Fatalf("second cut = %+v; want removedInodes=0", again)
		}
	})

	t.Run("unsynced rmdir and overwrite", func(t *testing.T) {
		dir := filepath.Join(mounted, "empty")
		if err := os.Mkdir(dir, 0o700); err != nil {
			t.Fatal(err)
		}
		syncDir(t, mounted)
		oldPath := filepath.Join(mounted, "old")
		newPath := filepath.Join(mounted, "new")
		writeSyncedFile(t, oldPath, "old")
		writeSyncedFile(t, newPath, "new")
		syncDir(t, mounted)
		if err := os.Remove(dir); err != nil {
			t.Fatal(err)
		}
		if err := os.Rename(newPath, oldPath); err != nil {
			t.Fatal(err)
		}
		stats := mount.PowerCut(CutOptions{})
		logCut("rmdir-overwrite", stats)
		if stats.Err != nil || stats.RemovedInodes != 2 {
			t.Fatalf("rmdir+overwrite cut = %+v; want removedInodes=2", stats)
		}
		if _, err := os.Lstat(dir); err != nil {
			t.Fatalf("rmdir was not restored: %v", err)
		}
		checkFile(t, oldPath, "old")
		checkFile(t, newPath, "new")
		again := mount.PowerCut(CutOptions{})
		if again.RemovedInodes != 0 {
			t.Fatalf("second cut = %+v; want removedInodes=0", again)
		}
	})

	t.Run("recreate then sync", func(t *testing.T) {
		path := filepath.Join(mounted, "recreated")
		writeSyncedFile(t, path, "original")
		syncDir(t, mounted)
		if err := os.Remove(path); err != nil {
			t.Fatal(err)
		}
		writeSyncedFile(t, path, "replacement")
		stats := mount.PowerCut(CutOptions{})
		logCut("recreate-unsynced", stats)
		if stats.Err != nil || stats.RemovedInodes != 1 {
			t.Fatalf("unlink+recreate cut = %+v; want removedInodes=1", stats)
		}
		checkFile(t, path, "original")

		if err := os.Remove(path); err != nil {
			t.Fatal(err)
		}
		writeSyncedFile(t, path, "replacement")
		syncDir(t, mounted)
		stats = mount.PowerCut(CutOptions{})
		logCut("recreate-synced", stats)
		if stats.Err != nil || stats.RemovedInodes != 0 {
			t.Fatalf("synced recreate cut = %+v; want removedInodes=0", stats)
		}
		checkFile(t, path, "replacement")
	})
}

func TestCrashFSBlockedRenameKeepsParentRmdir(t *testing.T) {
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

	sys := filepath.Join(mounted, ".rustfs.sys")
	scanner := filepath.Join(sys, "scanner")
	dir := filepath.Join(scanner, "durable-dirty-producer-replay")
	obj := filepath.Join(dir, "owner.json")
	trash := filepath.Join(mounted, ".trash")
	moved := filepath.Join(trash, "moved")
	for _, path := range []string{sys, scanner, dir, obj, trash} {
		if err := os.Mkdir(path, 0o700); err != nil {
			t.Fatal(err)
		}
	}
	writeSyncedFile(t, filepath.Join(obj, "xl.meta"), "meta")
	if err := os.Rename(obj, moved); err != nil {
		t.Fatal(err)
	}
	if err := os.Remove(dir); err != nil {
		t.Fatal(err)
	}
	if err := os.Remove(scanner); err != nil {
		t.Fatal(err)
	}
	if err := os.Mkdir(scanner, 0o700); err != nil {
		t.Fatal(err)
	}
	syncDir(t, sys)

	if err := mount.Unmount(); err != nil {
		t.Fatal(err)
	}
	stats := mount.Rollback(CutOptions{})
	if stats.Err != nil {
		t.Fatalf("rollback after parent fsync with blocked child rename: %v", stats.Err)
	}
	if names, _ := filepath.Glob(filepath.Join(root, ".crashfs-undo-*")); len(names) != 0 {
		t.Fatalf("remaining backups: %v", names)
	}
}

func TestRemovedInodesConcurrentPowerCut(t *testing.T) {
	mount, _, mounted := mountTestDirSync(t)
	var stop atomic.Bool
	var wg sync.WaitGroup
	for id := range 4 {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			dir := filepath.Join(mounted, fmt.Sprintf("c%d", id))
			for step := 0; !stop.Load() && step < 20; step++ {
				_ = os.Mkdir(dir, 0o700)
				path := filepath.Join(dir, "f")
				if f, err := os.OpenFile(path, os.O_CREATE|os.O_TRUNC|os.O_WRONLY, 0o600); err == nil {
					_, _ = f.WriteString("payload")
					_ = f.Sync()
					_ = f.Close()
				}
				repl := filepath.Join(dir, "g")
				_ = os.Rename(path, repl)
				_ = os.Remove(repl)
				if step%4 == 0 {
					_ = os.Remove(dir)
				}
				if step%2 == 0 {
					if d, err := os.Open(dir); err == nil {
						_ = d.Sync()
						_ = d.Close()
					}
				}
			}
		}(id)
	}
	for range 6 {
		_ = mount.PowerCut(CutOptions{})
	}
	stop.Store(true)
	wg.Wait()
	first := mount.PowerCut(CutOptions{})
	if first.Err != nil {
		t.Fatalf("cut after workers = %+v", first)
	}
	second := mount.PowerCut(CutOptions{})
	if second.Err != nil || second.RemovedInodes != 0 {
		t.Fatalf("second cut = %+v; want removedInodes=0", second)
	}
}

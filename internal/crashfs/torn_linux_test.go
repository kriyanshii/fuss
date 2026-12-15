//go:build linux

package crashfs

import (
	"bytes"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func mountTornTest(t *testing.T) (root, backing, mounted string, mount *FS) {
	t.Helper()
	if _, err := os.Stat("/dev/fuse"); os.IsNotExist(err) {
		t.Skip("no FUSE device")
	}
	root = t.TempDir()
	backing = filepath.Join(root, "backing")
	mounted = filepath.Join(root, "mounted")
	if err := os.Mkdir(backing, 0o700); err != nil {
		t.Fatal(err)
	}
	if err := os.Mkdir(mounted, 0o700); err != nil {
		t.Fatal(err)
	}
	var err error
	mount, err = Mount(backing, mounted)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := mount.Close(); err != nil {
			t.Error(err)
		}
		assertNoCrashFSMounts(t, root)
	})
	return root, backing, mounted, mount
}

func assertJournalClean(t *testing.T, root string, mount *FS) {
	t.Helper()
	mount.cache.mu.Lock()
	pins := len(mount.journal.pins)
	ops := len(mount.journal.ops)
	hidden := len(mount.cache.hidden)
	dirty := len(mount.cache.dirty)
	mount.cache.mu.Unlock()
	if pins != 0 || ops != 0 || hidden != 0 || dirty != 0 {
		t.Fatalf("journal left pins=%d ops=%d hidden=%d dirty=%d", pins, ops, hidden, dirty)
	}
	if names, _ := filepath.Glob(filepath.Join(root, ".crashfs-undo-*")); len(names) != 0 {
		t.Fatalf("undo dirs left: %v", names)
	}
	if leaked := crashfsFDLeaks(); len(leaked) != 0 {
		t.Fatalf("leaked descriptors: %v", leaked)
	}
}

func assertNoCrashFSMounts(t *testing.T, root string) {
	t.Helper()
	info, err := os.ReadFile("/proc/self/mountinfo")
	if err != nil {
		t.Fatalf("read mountinfo: %v", err)
	}
	prefix := strings.TrimSuffix(root, "/") + "/"
	for line := range strings.SplitSeq(string(info), "\n") {
		fields := strings.Fields(line)
		if len(fields) > 4 && strings.HasPrefix(fields[4], prefix) && strings.Contains(line, "fuse.crashfs") {
			t.Fatalf("leftover fuse.crashfs mount after Close: %s", line)
		}
	}
}

func TestTornWriteDirsyncRollbackStaysClean(t *testing.T) {
	root, backing, mounted, mount := mountTornTest(t)

	durable := filepath.Join(mounted, "durable")
	payload := threeSectors()
	file := openFile(t, durable, os.O_CREATE|os.O_RDWR, 0o600)
	if err := file.Sync(); err != nil {
		t.Fatal(err)
	}
	syncDir(t, mounted)
	if _, err := file.Write(payload); err != nil {
		t.Fatal(err)
	}
	closeFile(t, file)

	fresh := filepath.Join(mounted, "fresh")
	created := openFile(t, fresh, os.O_CREATE|os.O_RDWR, 0o600)
	if _, err := created.Write(payload); err != nil {
		t.Fatal(err)
	}
	closeFile(t, created)

	stats := mount.PowerCut(CutOptions{TornWrites: true, SectorSize: 4096, Seed: 42})
	if stats.Err != nil {
		t.Fatal(stats.Err)
	}
	if stats.TornFiles != 1 || stats.TornBytes <= 0 || stats.DirOps < 1 {
		t.Fatalf("cut = %+v", stats)
	}
	if _, err := os.Lstat(fresh); !os.IsNotExist(err) {
		t.Fatalf("unsynced create survived: %v", err)
	}
	got, err := os.ReadFile(durable)
	if err != nil {
		t.Fatal(err)
	}
	if int64(len(got)) != stats.TornBytes || !bytes.Equal(got, payload[:len(got)]) || len(got) == 0 || len(got) >= len(payload) {
		t.Fatalf("durable backing len %d torn_bytes %d", len(got), stats.TornBytes)
	}
	again := mount.PowerCut(CutOptions{TornWrites: true, SectorSize: 4096, Seed: 42})
	if again != (DropStats{}) {
		t.Fatalf("second cut = %+v", again)
	}
	assertJournalClean(t, root, mount)
	entries, err := os.ReadDir(backing)
	if err != nil {
		t.Fatal(err)
	}
	if len(entries) != 1 || entries[0].Name() != "durable" {
		t.Fatalf("backing entries = %v", entries)
	}
	if err := mount.Close(); err != nil {
		t.Fatal(err)
	}
	assertNoCrashFSMounts(t, root)
}

func TestTornWriteFsyncPreservation(t *testing.T) {
	root, backing, mounted, mount := mountTornTest(t)

	payload := threeSectors()
	synced := filepath.Join(mounted, "synced")
	f := openFile(t, synced, os.O_CREATE|os.O_RDWR, 0o600)
	if _, err := f.Write(payload); err != nil {
		t.Fatal(err)
	}
	if err := f.Sync(); err != nil {
		t.Fatal(err)
	}
	syncDir(t, mounted)
	closeFile(t, f)

	// A power cut after fsync must preserve the synced file intact and report no tear.
	stats := mount.PowerCut(CutOptions{TornWrites: true, SectorSize: 4096, Seed: 42})
	if stats != (DropStats{}) {
		t.Fatalf("cut after fsync = %+v; want zero", stats)
	}
	got, err := os.ReadFile(synced)
	if err != nil || !bytes.Equal(got, payload) {
		t.Fatalf("synced file altered after cut: err=%v len=%d", err, len(got))
	}

	// An unsynced overwrite tears only the dirty prefix and preserves the fsynced tail.
	dirty := bytes.Repeat([]byte{'N'}, len(payload))
	f = openFile(t, synced, os.O_RDWR, 0)
	if _, err := f.WriteAt(dirty, 0); err != nil {
		t.Fatal(err)
	}
	closeFile(t, f)

	stats = mount.PowerCut(CutOptions{TornWrites: true, SectorSize: 4096, Seed: 42})
	if stats.Err != nil {
		t.Fatal(stats.Err)
	}
	if stats.TornFiles != 1 || stats.TornBytes <= 0 || stats.TornBytes >= int64(len(payload)) ||
		stats.Files != 1 || stats.Bytes != int64(len(payload))-stats.TornBytes {
		t.Fatalf("overwrite cut = %+v", stats)
	}
	for _, p := range []string{synced, filepath.Join(backing, "synced")} {
		got, err = os.ReadFile(p)
		if err != nil {
			t.Fatal(err)
		}
		n := int(stats.TornBytes)
		if len(got) != len(payload) || !bytes.Equal(got[:n], dirty[:n]) || !bytes.Equal(got[n:], payload[n:]) {
			t.Fatalf("%s did not preserve fsynced tail after tear at %d (len %d)", p, n, len(got))
		}
	}
	assertJournalClean(t, root, mount)
	if err := mount.Close(); err != nil {
		t.Fatal(err)
	}
	assertNoCrashFSMounts(t, root)
}

func TestTornWriteUnsyncedMkdirRollback(t *testing.T) {
	t.Run("synced child in unsynced mkdir is not torn-flushed", func(t *testing.T) {
		root, backing, mounted, mount := mountTornTest(t)

		sub := filepath.Join(mounted, "sub")
		if err := os.Mkdir(sub, 0o700); err != nil {
			t.Fatal(err)
		}
		// Sync the child file and sub directory, but NOT the parent mounted dir.
		payload := threeSectors()
		child := filepath.Join(sub, "child")
		f := openFile(t, child, os.O_CREATE|os.O_RDWR, 0o600)
		if err := f.Sync(); err != nil {
			t.Fatal(err)
		}
		syncDir(t, sub)
		if _, err := f.Write(payload); err != nil {
			t.Fatal(err)
		}
		closeFile(t, f)

		// Also create a deeper nested file inside sub to exercise recursive WalkDir.
		deep := filepath.Join(sub, "deep")
		if err := os.Mkdir(deep, 0o700); err != nil {
			t.Fatal(err)
		}
		syncDir(t, sub)
		leaf := filepath.Join(deep, "leaf")
		lf := openFile(t, leaf, os.O_CREATE|os.O_RDWR, 0o600)
		if err := lf.Sync(); err != nil {
			t.Fatal(err)
		}
		syncDir(t, deep)
		if _, err := lf.Write(payload); err != nil {
			t.Fatal(err)
		}
		closeFile(t, lf)

		stats := mount.PowerCut(CutOptions{TornWrites: true, SectorSize: 4096, Seed: 42})
		if stats.Err != nil {
			t.Fatal(stats.Err)
		}
		if stats.TornFiles != 0 || stats.TornBytes != 0 || stats.DirOps != 1 {
			t.Fatalf("unsynced mkdir rollback cut = %+v; want TornFiles=0 TornBytes=0 DirOps=1", stats)
		}
		if _, err := os.Lstat(sub); !os.IsNotExist(err) {
			t.Fatalf("unsynced mkdir survived rollback: %v", err)
		}
		entries, err := os.ReadDir(backing)
		if err != nil {
			t.Fatal(err)
		}
		if len(entries) != 0 {
			t.Fatalf("backing entries after rollback = %v; want empty", entries)
		}
		assertJournalClean(t, root, mount)
		if err := mount.Close(); err != nil {
			t.Fatal(err)
		}
		assertNoCrashFSMounts(t, root)
	})

	t.Run("hard link surviving outside unsynced mkdir still tears", func(t *testing.T) {
		root, _, mounted, mount := mountTornTest(t)

		keep := filepath.Join(mounted, "keep")
		f := openFile(t, keep, os.O_CREATE|os.O_RDWR, 0o600)
		if err := f.Sync(); err != nil {
			t.Fatal(err)
		}
		syncDir(t, mounted)

		sub := filepath.Join(mounted, "sub")
		if err := os.Mkdir(sub, 0o700); err != nil {
			t.Fatal(err)
		}
		if err := os.Link(keep, filepath.Join(sub, "alias")); err != nil {
			t.Fatal(err)
		}
		syncDir(t, sub)

		payload := threeSectors()
		if _, err := f.Write(payload); err != nil {
			t.Fatal(err)
		}
		closeFile(t, f)

		stats := mount.PowerCut(CutOptions{TornWrites: true, SectorSize: 4096, Seed: 42})
		if stats.Err != nil {
			t.Fatal(stats.Err)
		}
		if stats.TornFiles != 1 || stats.TornBytes <= 0 || stats.DirOps != 1 {
			t.Fatalf("surviving hardlink cut = %+v; want TornFiles=1 TornBytes>0 DirOps=1", stats)
		}
		if _, err := os.Lstat(sub); !os.IsNotExist(err) {
			t.Fatalf("unsynced mkdir survived rollback: %v", err)
		}
		got, err := os.ReadFile(keep)
		if err != nil || int64(len(got)) != stats.TornBytes || !bytes.Equal(got, payload[:len(got)]) {
			t.Fatalf("keep backing = len %d err %v; want torn prefix %d", len(got), err, stats.TornBytes)
		}
		assertJournalClean(t, root, mount)
		if err := mount.Close(); err != nil {
			t.Fatal(err)
		}
		assertNoCrashFSMounts(t, root)
	})
}

func TestTornWriteCrossDirRenameSyncedSourceRollback(t *testing.T) {
	root, _, mounted, mount := mountTornTest(t)

	srcDir := filepath.Join(mounted, "src")
	dstDir := filepath.Join(mounted, "dst")
	if err := os.Mkdir(srcDir, 0o700); err != nil {
		t.Fatal(err)
	}
	if err := os.Mkdir(dstDir, 0o700); err != nil {
		t.Fatal(err)
	}
	syncDir(t, mounted)

	srcFile := filepath.Join(srcDir, "file")
	dstFile := filepath.Join(dstDir, "file")
	f := openFile(t, srcFile, os.O_CREATE|os.O_RDWR, 0o600)
	if err := f.Sync(); err != nil {
		t.Fatal(err)
	}
	syncDir(t, srcDir)
	closeFile(t, f)

	if err := os.Rename(srcFile, dstFile); err != nil {
		t.Fatal(err)
	}
	// Sync only the source directory so rollback deletes dstFile without restoring srcFile.
	syncDir(t, srcDir)

	payload := threeSectors()
	f = openFile(t, dstFile, os.O_RDWR, 0)
	if _, err := f.Write(payload); err != nil {
		t.Fatal(err)
	}
	closeFile(t, f)

	stats := mount.PowerCut(CutOptions{TornWrites: true, SectorSize: 4096, Seed: 42})
	if stats.Err != nil {
		t.Fatal(stats.Err)
	}
	if stats.TornFiles != 0 || stats.TornBytes != 0 || stats.DirOps != 1 {
		t.Fatalf("cross-dir rename rollback cut = %+v; want TornFiles=0 TornBytes=0 DirOps=1", stats)
	}
	if _, err := os.Lstat(dstFile); !os.IsNotExist(err) {
		t.Fatalf("dstFile survived rollback: %v", err)
	}
	if _, err := os.Lstat(srcFile); !os.IsNotExist(err) {
		t.Fatalf("srcFile unexpectedly restored after source dir sync: %v", err)
	}
	assertJournalClean(t, root, mount)
	if err := mount.Close(); err != nil {
		t.Fatal(err)
	}
	assertNoCrashFSMounts(t, root)
}

func TestTornWriteUnsyncedDirRenameFromUnsyncedParent(t *testing.T) {
	root, _, mounted, mount := mountTornTest(t)

	other := filepath.Join(mounted, "other")
	if err := os.Mkdir(other, 0o700); err != nil {
		t.Fatal(err)
	}
	syncDir(t, mounted)

	// 1. Mkdir("outer") (unsynced in mounted)
	outer := filepath.Join(mounted, "outer")
	if err := os.Mkdir(outer, 0o700); err != nil {
		t.Fatal(err)
	}
	// 2. Mkdir("outer/sub") + syncDir("outer")
	sub := filepath.Join(outer, "sub")
	if err := os.Mkdir(sub, 0o700); err != nil {
		t.Fatal(err)
	}
	syncDir(t, outer)

	// 3. Create, sync, then dirty outer/sub/f
	payload := threeSectors()
	fPath := filepath.Join(sub, "f")
	f := openFile(t, fPath, os.O_CREATE|os.O_RDWR, 0o600)
	if err := f.Sync(); err != nil {
		t.Fatal(err)
	}
	syncDir(t, sub)
	if _, err := f.Write(payload); err != nil {
		t.Fatal(err)
	}
	closeFile(t, f)

	// 4. Rename("outer/sub", "other/sub") (unsynced)
	movedSub := filepath.Join(other, "sub")
	if err := os.Rename(sub, movedSub); err != nil {
		t.Fatal(err)
	}

	// 5. PowerCut with TornWrites: rollback reverses the rename and removes
	// outer (and outer/sub/f), so TornFiles and TornBytes must be 0.
	stats := mount.PowerCut(CutOptions{TornWrites: true, SectorSize: 4096, Seed: 42})
	if stats.Err != nil {
		t.Fatal(stats.Err)
	}
	if stats.TornFiles != 0 || stats.TornBytes != 0 {
		t.Fatalf("unsynced dir rename cut = %+v; want TornFiles=0 TornBytes=0", stats)
	}
	if _, err := os.Lstat(outer); !os.IsNotExist(err) {
		t.Fatalf("outer survived rollback: %v", err)
	}
	if _, err := os.Lstat(movedSub); !os.IsNotExist(err) {
		t.Fatalf("other/sub survived rollback: %v", err)
	}
	assertJournalClean(t, root, mount)
	if err := mount.Close(); err != nil {
		t.Fatal(err)
	}
	assertNoCrashFSMounts(t, root)
}

func crashfsFDLeaks() []string {
	entries, err := os.ReadDir("/proc/self/fd")
	if err != nil {
		return []string{err.Error()}
	}
	var hits []string
	for _, entry := range entries {
		target, err := os.Readlink(filepath.Join("/proc/self/fd", entry.Name()))
		if err != nil {
			continue
		}
		if strings.Contains(target, "crashfs-dirty") || strings.Contains(target, "crashfs-parent") || strings.Contains(target, ".crashfs-undo-") {
			hits = append(hits, target)
		}
	}
	return hits
}

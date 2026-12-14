package crashfs

import (
	"bytes"
	"errors"
	"os"
	"path/filepath"
	"testing"
)

func TestPageCache(t *testing.T) {
	path := filepath.Join(t.TempDir(), "file")
	if err := os.WriteFile(path, []byte("abcdef"), 0o600); err != nil {
		t.Fatal(err)
	}
	f, err := os.Open(path)
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()
	var c pageCache
	id := fileID{ino: 1}
	edit := func() *dirtyFile {
		t.Helper()
		st, err := f.Stat()
		if err != nil {
			t.Fatal(err)
		}
		d, err := c.edit(id, st.Size(), func() (*os.File, error) { return os.OpenFile(path, os.O_WRONLY, 0) })
		if err != nil {
			t.Fatal(err)
		}
		return d
	}
	requireRead := func(d *dirtyFile, off int64, want string) {
		t.Helper()
		buf := bytes.Repeat([]byte{'?'}, 16)
		n, err := d.read(buf, off, f.ReadAt)
		if err != nil || string(buf[:n]) != want {
			t.Fatalf("read at %d = %q, %v; want %q", off, buf[:n], err, want)
		}
	}
	requireBacking := func(want string) {
		t.Helper()
		data, err := os.ReadFile(path)
		if err != nil || string(data) != want {
			t.Fatalf("backing = %q, %v; want %q", data, err, want)
		}
	}
	defer c.discard()
	d := edit()
	d.write(1, []byte("XYZ"))
	d.write(2, []byte("p"))
	d.write(8, []byte("!"))
	d.write(30, nil)
	requireRead(d, 0, "aXpZef\x00\x00!")
	requireRead(d, 2, "pZef\x00\x00!")
	requireRead(d, 9, "")
	requireBacking("abcdef")
	if stats := c.discard(); stats != (DropStats{Files: 1, Bytes: 4}) {
		t.Fatalf("drop stats = %+v", stats)
	}
	if stats := c.discard(); stats != (DropStats{}) || len(c.dirty) != 0 {
		t.Fatalf("empty drop = %+v", stats)
	}
	requireBacking("abcdef")

	d = edit()
	d.write(5, []byte("discard this suffix"))
	d.truncate(2)
	d.truncate(5)
	d.write(4, []byte("Q"))
	requireRead(d, 0, "ab\x00\x00Q")
	requireBacking("abcdef")
	if err := c.sync(id, f.Sync); err != nil {
		t.Fatal(err)
	}
	if stats := c.discard(); stats != (DropStats{}) {
		t.Fatalf("drop after sync = %+v", stats)
	}
	requireBacking("ab\x00\x00Q")

	d = edit()
	d.truncate(0)
	requireRead(d, 0, "")
	if stats := c.discard(); stats != (DropStats{Files: 1}) {
		t.Fatalf("size-only drop = %+v", stats)
	}
	requireBacking("ab\x00\x00Q")
}

func TestPageCacheEvictUnlinkedAndFreeze(t *testing.T) {
	path := filepath.Join(t.TempDir(), "temp")
	if err := os.WriteFile(path, nil, 0o600); err != nil {
		t.Fatal(err)
	}
	var c pageCache
	id := fileID{ino: 42}
	c.addHandle(id)
	d, err := c.edit(id, 0, func() (*os.File, error) { return os.OpenFile(path, os.O_WRONLY, 0) })
	if err != nil {
		t.Fatal(err)
	}
	d.write(0, []byte("scratch"))
	if d.mtime.IsZero() {
		t.Fatal("write did not update mtime")
	}

	// Open handle prevents eviction even when nlink == 0.
	if c.maybeEvict(id, func(*os.File) (uint64, error) { return 0, nil }) {
		t.Fatal("evicted dirty inode while handle was open")
	}
	if c.dirty[id] == nil {
		t.Fatal("dirty entry disappeared while handle was open")
	}

	// Closing the handle while nlink > 0 keeps the dirty entry.
	c.dropHandle(id)
	if c.maybeEvict(id, func(*os.File) (uint64, error) { return 1, nil }) {
		t.Fatal("evicted linked dirty inode")
	}
	if c.dirty[id] == nil {
		t.Fatal("dirty entry disappeared while linked")
	}

	// Once nlink == 0 and openCount == 0, eviction removes the entry and closes its backing FD.
	if !c.maybeEvict(id, func(*os.File) (uint64, error) { return 0, nil }) {
		t.Fatal("expected unreachable dirty inode to be evicted")
	}
	if stats := c.discard(); stats != (DropStats{}) {
		t.Fatalf("evicted inode still counted by discard: %+v", stats)
	}

	// discardWith ignores unreachable inodes (nlink == 0) even if async Release has not run.
	d, err = c.edit(id, 0, func() (*os.File, error) { return os.OpenFile(path, os.O_WRONLY, 0) })
	if err != nil {
		t.Fatal(err)
	}
	d.write(0, []byte("unlinked"))
	if stats := c.discardWith(func(*os.File) (uint64, error) { return 0, nil }); stats != (DropStats{}) {
		t.Fatalf("discardWith counted unlinked inode: %+v", stats)
	}

	c.freeze()
	if !c.frozen {
		t.Fatal("freeze did not set frozen")
	}
	c.unfreeze()
	if c.frozen {
		t.Fatal("unfreeze did not clear frozen")
	}
}

func threeSectors() []byte {
	buf := make([]byte, 4096*3)
	for i := range buf {
		buf[i] = byte('A' + i/4096)
	}
	return buf
}

func TestPowerCutDefaultDropsUnsyncedWrites(t *testing.T) {
	path := filepath.Join(t.TempDir(), "file")
	if err := os.WriteFile(path, nil, 0o600); err != nil {
		t.Fatal(err)
	}
	payload := threeSectors()
	var c pageCache
	d, err := c.edit(fileID{ino: 1}, 0, func() (*os.File, error) {
		return os.OpenFile(path, os.O_RDWR, 0)
	})
	if err != nil {
		t.Fatal(err)
	}
	d.write(0, payload)
	stats := c.powerCut(nil, CutOptions{}, nil)
	if stats.Files != 1 || stats.Bytes != int64(len(payload)) || stats.TornFiles != 0 || stats.TornBytes != 0 || stats.Err != nil {
		t.Fatalf("default cut = %+v", stats)
	}
	got, err := os.ReadFile(path)
	if err != nil || len(got) != 0 {
		t.Fatalf("backing = %q, %v; want empty", got, err)
	}
}

func TestTornWritePrefixIsDeterministic(t *testing.T) {
	payload := threeSectors()
	cut := func(seed int64) (DropStats, []byte) {
		t.Helper()
		path := filepath.Join(t.TempDir(), "file")
		if err := os.WriteFile(path, nil, 0o600); err != nil {
			t.Fatal(err)
		}
		var c pageCache
		d, err := c.edit(fileID{ino: 1}, 0, func() (*os.File, error) {
			return os.OpenFile(path, os.O_RDWR, 0)
		})
		if err != nil {
			t.Fatal(err)
		}
		d.write(0, payload)
		stats := c.powerCut(nil, CutOptions{TornWrites: true, SectorSize: 4096, Seed: seed}, nil)
		got, err := os.ReadFile(path)
		if err != nil {
			t.Fatal(err)
		}
		return stats, got
	}
	first, firstBytes := cut(42)
	second, secondBytes := cut(42)
	if first != second || !bytes.Equal(firstBytes, secondBytes) {
		t.Fatalf("seed 42 diverged: %+v/%d vs %+v/%d", first, len(firstBytes), second, len(secondBytes))
	}
	if first.TornFiles != 1 || first.TornBytes <= 0 || int(first.TornBytes) != len(firstBytes) {
		t.Fatalf("torn stats = %+v, backing %d", first, len(firstBytes))
	}
	if len(firstBytes) == 0 || len(firstBytes) >= len(payload) || !bytes.Equal(firstBytes, payload[:len(firstBytes)]) {
		t.Fatalf("backing is not a proper prefix (%d bytes)", len(firstBytes))
	}
	if first.Bytes != int64(len(payload)-len(firstBytes)) {
		t.Fatalf("dropped remainder = %d, want %d", first.Bytes, len(payload)-len(firstBytes))
	}
	other, _ := cut(99)
	if other.TornBytes == 0 {
		t.Fatal("second seed did not tear")
	}

	path := filepath.Join(t.TempDir(), "synced")
	if err := os.WriteFile(path, payload, 0o600); err != nil {
		t.Fatal(err)
	}
	var c pageCache
	id := fileID{ino: 4}
	d, err := c.edit(id, int64(len(payload)), func() (*os.File, error) {
		return os.OpenFile(path, os.O_RDWR, 0)
	})
	if err != nil {
		t.Fatal(err)
	}
	if err := c.sync(id, func() error { return nil }); err != nil {
		t.Fatal(err)
	}
	if stats := c.powerCut(nil, CutOptions{TornWrites: true, SectorSize: 4096, Seed: 42}, nil); stats != (DropStats{}) {
		t.Fatalf("cut after fsync = %+v", stats)
	}
	if got, err := os.ReadFile(path); err != nil || !bytes.Equal(got, payload) {
		t.Fatalf("fsynced bytes changed: %v len %d", err, len(got))
	}
	d, err = c.edit(id, int64(len(payload)), func() (*os.File, error) {
		return os.OpenFile(path, os.O_RDWR, 0)
	})
	if err != nil {
		t.Fatal(err)
	}
	dirty := bytes.Repeat([]byte{'N'}, len(payload))
	d.write(0, dirty)
	stats := c.powerCut(nil, CutOptions{TornWrites: true, SectorSize: 4096, Seed: 42}, nil)
	got, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	if stats.TornFiles != 1 || len(got) != len(payload) {
		t.Fatalf("overwrite cut = %+v, len %d", stats, len(got))
	}
	n := int(stats.TornBytes)
	if !bytes.Equal(got[:n], dirty[:n]) || !bytes.Equal(got[n:], payload[n:]) {
		t.Fatal("fsynced tail was not preserved")
	}

	// A create that dirsync will roll back is fully dropped, not flushed.
	skipped := filepath.Join(t.TempDir(), "fresh")
	if err := os.WriteFile(skipped, nil, 0o600); err != nil {
		t.Fatal(err)
	}
	var fresh pageCache
	fid := fileID{ino: 9}
	d, err = fresh.edit(fid, 0, func() (*os.File, error) {
		return os.OpenFile(skipped, os.O_RDWR, 0)
	})
	if err != nil {
		t.Fatal(err)
	}
	d.write(0, payload)
	stats = fresh.powerCut(nil, CutOptions{TornWrites: true, SectorSize: 4096, Seed: 42}, map[fileID]bool{fid: true})
	if stats.TornFiles != 0 || stats.TornBytes != 0 || stats.Files != 1 || stats.Bytes != int64(len(payload)) {
		t.Fatalf("skipped create = %+v", stats)
	}
	if got, err := os.ReadFile(skipped); err != nil || len(got) != 0 {
		t.Fatalf("skipped create was flushed: %q %v", got, err)
	}
}

func TestTornWriteMultiFileOrderIndependentOfInode(t *testing.T) {
	payload := make([]byte, 4096*4)
	for i := range payload {
		payload[i] = byte('A' + i/4096)
	}
	runPair := func(idA, idB fileID, seed int64) (DropStats, []byte, []byte) {
		t.Helper()
		dir := t.TempDir()
		pathA := filepath.Join(dir, "a")
		pathB := filepath.Join(dir, "b")
		if err := os.WriteFile(pathA, nil, 0o600); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(pathB, nil, 0o600); err != nil {
			t.Fatal(err)
		}
		var c pageCache
		da, err := c.edit(idA, 0, func() (*os.File, error) { return os.OpenFile(pathA, os.O_RDWR, 0) })
		if err != nil {
			t.Fatal(err)
		}
		da.write(0, payload)
		db, err := c.edit(idB, 0, func() (*os.File, error) { return os.OpenFile(pathB, os.O_RDWR, 0) })
		if err != nil {
			t.Fatal(err)
		}
		db.write(0, payload)
		stats := c.powerCut(nil, CutOptions{TornWrites: true, SectorSize: 4096, Seed: seed}, nil)
		gotA, err := os.ReadFile(pathA)
		if err != nil {
			t.Fatal(err)
		}
		gotB, err := os.ReadFile(pathB)
		if err != nil {
			t.Fatal(err)
		}
		return stats, gotA, gotB
	}

	sawDistinct := false
	for seed := int64(1); seed <= 20; seed++ {
		stats1, a1, b1 := runPair(fileID{dev: 1, ino: 100}, fileID{dev: 1, ino: 200}, seed)
		stats2, a2, b2 := runPair(fileID{dev: 9, ino: 999}, fileID{dev: 1, ino: 2}, seed)
		if stats1 != stats2 || !bytes.Equal(a1, a2) || !bytes.Equal(b1, b2) {
			t.Fatalf("seed %d depended on inode order: stats %+v vs %+v, lens (%d,%d) vs (%d,%d)",
				seed, stats1, stats2, len(a1), len(b1), len(a2), len(b2))
		}
		if len(a1) != len(b1) {
			sawDistinct = true
		}
	}
	if !sawDistinct {
		t.Fatal("expected at least one seed to tear the two files to different lengths")
	}
}

func TestTornWritePartialWriteAtErrorAccounting(t *testing.T) {
	payload := make([]byte, 4096*4)
	for i := range payload {
		payload[i] = byte('A' + i/4096)
	}
	total := int64(len(payload))
	injectErr := errors.New("simulated ENOSPC")

	// Find a seed where flushPrefix keeps at least 2 sectors (so the 2nd WriteAt fails).
	var multiSectorSeed int64
	for seed := int64(1); seed <= 100; seed++ {
		path := filepath.Join(t.TempDir(), "probe")
		if err := os.WriteFile(path, nil, 0o600); err != nil {
			t.Fatal(err)
		}
		var probe pageCache
		d, err := probe.edit(fileID{ino: 1}, 0, func() (*os.File, error) { return os.OpenFile(path, os.O_RDWR, 0) })
		if err != nil {
			t.Fatal(err)
		}
		d.write(0, payload)
		st := probe.powerCut(nil, CutOptions{TornWrites: true, SectorSize: 4096, Seed: seed}, nil)
		if st.TornBytes >= 8192 {
			multiSectorSeed = seed
			break
		}
	}
	if multiSectorSeed == 0 {
		t.Fatal("failed to find seed keeping >= 2 sectors")
	}

	t.Run("error after first sector avoids double counting", func(t *testing.T) {
		path := filepath.Join(t.TempDir(), "partial")
		if err := os.WriteFile(path, nil, 0o600); err != nil {
			t.Fatal(err)
		}
		var backing *os.File
		var c pageCache
		d, err := c.edit(fileID{ino: 1}, 0, func() (*os.File, error) {
			f, err := os.OpenFile(path, os.O_RDWR, 0)
			backing = f
			return f, err
		})
		if err != nil {
			t.Fatal(err)
		}
		d.write(0, payload)
		calls := 0
		d.writeAt = func(p []byte, off int64) (int, error) {
			calls++
			if calls == 1 {
				return backing.WriteAt(p, off)
			}
			return 0, injectErr
		}
		stats := c.powerCut(nil, CutOptions{TornWrites: true, SectorSize: 4096, Seed: multiSectorSeed}, nil)
		if !errors.Is(stats.Err, injectErr) {
			t.Fatalf("stats.Err = %v; want %v", stats.Err, injectErr)
		}
		if stats.TornFiles != 1 || stats.TornBytes != 4096 || stats.Files != 1 || stats.Bytes != total-4096 {
			t.Fatalf("stats = %+v; want TornFiles=1 TornBytes=4096 Files=1 Bytes=%d", stats, total-4096)
		}
		if _, err := backing.Stat(); !errors.Is(err, os.ErrClosed) {
			t.Fatalf("backing file not closed after partial WriteAt error: %v", err)
		}
		got, err := os.ReadFile(path)
		if err != nil || !bytes.Equal(got, payload[:4096]) {
			t.Fatalf("backing len %d err %v; want 4096-byte prefix", len(got), err)
		}
	})

	t.Run("short write with error accounts for persisted bytes", func(t *testing.T) {
		path := filepath.Join(t.TempDir(), "short")
		if err := os.WriteFile(path, nil, 0o600); err != nil {
			t.Fatal(err)
		}
		var backing *os.File
		var c pageCache
		d, err := c.edit(fileID{ino: 2}, 0, func() (*os.File, error) {
			f, err := os.OpenFile(path, os.O_RDWR, 0)
			backing = f
			return f, err
		})
		if err != nil {
			t.Fatal(err)
		}
		d.write(0, payload)
		d.writeAt = func(p []byte, off int64) (int, error) {
			n, _ := backing.WriteAt(p[:512], off)
			return n, injectErr
		}
		stats := c.powerCut(nil, CutOptions{TornWrites: true, SectorSize: 4096, Seed: multiSectorSeed}, nil)
		if !errors.Is(stats.Err, injectErr) {
			t.Fatalf("stats.Err = %v; want %v", stats.Err, injectErr)
		}
		if stats.TornFiles != 1 || stats.TornBytes != 512 || stats.Files != 1 || stats.Bytes != total-512 {
			t.Fatalf("stats = %+v; want TornFiles=1 TornBytes=512 Files=1 Bytes=%d", stats, total-512)
		}
	})

	t.Run("zero-byte WriteAt error counts full file as dropped", func(t *testing.T) {
		path := filepath.Join(t.TempDir(), "zero")
		if err := os.WriteFile(path, nil, 0o600); err != nil {
			t.Fatal(err)
		}
		var c pageCache
		d, err := c.edit(fileID{ino: 3}, 0, func() (*os.File, error) { return os.OpenFile(path, os.O_RDWR, 0) })
		if err != nil {
			t.Fatal(err)
		}
		d.write(0, payload)
		d.writeAt = func([]byte, int64) (int, error) { return 0, injectErr }
		stats := c.powerCut(nil, CutOptions{TornWrites: true, SectorSize: 4096, Seed: multiSectorSeed}, nil)
		if !errors.Is(stats.Err, injectErr) {
			t.Fatalf("stats.Err = %v; want %v", stats.Err, injectErr)
		}
		if stats.TornFiles != 0 || stats.TornBytes != 0 || stats.Files != 1 || stats.Bytes != total {
			t.Fatalf("stats = %+v; want TornFiles=0 TornBytes=0 Files=1 Bytes=%d", stats, total)
		}
	})
}

func TestParseIOMode(t *testing.T) {
	for _, tc := range []struct {
		raw  string
		want IOMode
	}{
		{"", IOModeWriteThrough},
		{"   ", IOModeWriteThrough},
		{"write_through", IOModeWriteThrough},
		{" write_through ", IOModeWriteThrough},
		{"direct", IOModeDirect},
		{" direct ", IOModeDirect},
	} {
		got, err := ParseIOMode(tc.raw)
		if err != nil || got != tc.want {
			t.Fatalf("ParseIOMode(%q) = %q, %v; want %q, nil", tc.raw, got, err, tc.want)
		}
	}
	for _, bad := range []string{"writeback", "cached", "DIRECT", "WriteThrough", "none"} {
		if got, err := ParseIOMode(bad); err == nil {
			t.Fatalf("ParseIOMode(%q) = %q, nil; want error", bad, got)
		}
		if _, err := MountWithOptions(t.TempDir(), t.TempDir(), MountOptions{IOMode: IOMode(bad)}); err == nil {
			t.Fatalf("MountWithOptions(%q) succeeded; want error", bad)
		}
		if _, err := MountFrozenWithOptions(t.TempDir(), t.TempDir(), MountOptions{IOMode: IOMode(bad)}); err == nil {
			t.Fatalf("MountFrozenWithOptions(%q) succeeded; want error", bad)
		}
	}
}

func TestFencedOpsCounterResetsPerCut(t *testing.T) {
	var c pageCache
	c.recordFenced()
	c.recordFenced()
	if got := c.fencedTotal.Load(); got != 2 {
		t.Fatalf("fencedTotal = %d; want 2", got)
	}
	st1 := c.powerCut(nil, CutOptions{}, nil)
	if st1.FencedOps != 2 {
		t.Fatalf("first cut FencedOps = %d; want 2", st1.FencedOps)
	}
	st2 := c.powerCut(nil, CutOptions{}, nil)
	if st2 != (DropStats{}) {
		t.Fatalf("second cut = %+v; want zero DropStats", st2)
	}
	if got := c.fencedTotal.Load(); got != 2 {
		t.Fatalf("fencedTotal after cuts = %d; want 2", got)
	}
}

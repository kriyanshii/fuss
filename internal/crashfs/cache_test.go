package crashfs

import (
	"bytes"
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

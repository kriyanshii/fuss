//go:build linux

package crashfs

import (
	"bufio"
	"bytes"
	"context"
	"fmt"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	"github.com/hanwen/go-fuse/v2/fuse"
	bolt "go.etcd.io/bbolt"
)

// The second transaction has written both data and metadata. Stop just before
// the explicit durability barrier, with the database and its mapping open.
func TestBoltWriterHelper(t *testing.T) {
	path := os.Getenv("FUSS_TEST_BOLT_WRITER")
	if path == "" {
		return
	}
	db, err := bolt.Open(path, 0600, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	put := func(key string) {
		err := db.Update(func(tx *bolt.Tx) error {
			b, err := tx.CreateBucketIfNotExists([]byte("kv"))
			if err != nil {
				return err
			}
			return b.Put([]byte(key), []byte("value"))
		})
		if err != nil {
			t.Fatal(err)
		}
	}
	put("synced")
	db.NoSync = true
	put("pending")
	fmt.Println("READY")
	_, _ = io.Copy(io.Discard, os.Stdin)
	if err := db.Sync(); err != nil {
		t.Fatal(err)
	}
}

func TestBoltReaderHelper(t *testing.T) {
	path := os.Getenv("FUSS_TEST_BOLT_READER")
	if path == "" {
		return
	}
	db, err := bolt.Open(path, 0600, &bolt.Options{Timeout: 2 * time.Second})
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	wantKey := os.Getenv("FUSS_TEST_BOLT_WANT_KEY")
	wantVal := os.Getenv("FUSS_TEST_BOLT_WANT_VAL")
	wantPresentKey := os.Getenv("FUSS_TEST_BOLT_PRESENT_KEY")
	absentKey := os.Getenv("FUSS_TEST_BOLT_ABSENT_KEY")
	if err := db.View(func(tx *bolt.Tx) error {
		for err := range tx.Check() {
			return fmt.Errorf("bbolt check: %w", err)
		}
		b := tx.Bucket([]byte("kv"))
		if b == nil {
			return fmt.Errorf("missing kv bucket")
		}
		if wantKey != "" {
			if got := string(b.Get([]byte(wantKey))); got != wantVal {
				return fmt.Errorf("%s = %q; want %q", wantKey, got, wantVal)
			}
		}
		if wantPresentKey != "" {
			if got := b.Get([]byte(wantPresentKey)); len(got) == 0 {
				return fmt.Errorf("acknowledged key %s missing after recovery", wantPresentKey)
			}
		}
		if absentKey != "" {
			if got := b.Get([]byte(absentKey)); got != nil {
				return fmt.Errorf("%s unexpectedly present: %q", absentKey, got)
			}
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
}

func verifyBoltInSubprocess(t *testing.T, ctx context.Context, file, wantKey, wantVal, wantPresentKey, absentKey string) {
	t.Helper()
	cmd := exec.CommandContext(ctx, os.Args[0], "-test.run=^TestBoltReaderHelper$")
	cmd.Env = append(os.Environ(),
		"FUSS_TEST_BOLT_READER="+file,
		"FUSS_TEST_BOLT_WANT_KEY="+wantKey,
		"FUSS_TEST_BOLT_WANT_VAL="+wantVal,
		"FUSS_TEST_BOLT_PRESENT_KEY="+wantPresentKey,
		"FUSS_TEST_BOLT_ABSENT_KEY="+absentKey,
	)
	if out, err := cmd.CombinedOutput(); err != nil {
		t.Fatalf("bbolt reader subprocess failed: %v\n%s", err, out)
	}
}

func TestBoltTornWriterHelper(t *testing.T) {
	path := os.Getenv("FUSS_TEST_BOLT_TORN_WRITER")
	if path == "" {
		return
	}
	db, err := bolt.Open(path, 0600, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	if err := db.Update(func(tx *bolt.Tx) error {
		b, err := tx.CreateBucketIfNotExists([]byte("kv"))
		if err != nil {
			return err
		}
		return b.Put([]byte("committed"), []byte("v1"))
	}); err != nil {
		t.Fatal(err)
	}
	fmt.Println("READY")
	// Continuously write durable (NoSync: false) multi-sector transactions so the
	// parent can freeze strictly mid-tx.write() (before bbolt's data fdatasync)
	// and apply torn_writes without violating bbolt's own sync barrier.
	// Each completed txn prints "ACK <seq>" before starting seq+1 so the parent
	// knows the exact last durable seq and the exact in-flight torn seq+1.
	blob := bytes.Repeat([]byte("z"), 4096)
	for seq := 1; ; seq++ {
		err := db.Update(func(tx *bolt.Tx) error {
			b := tx.Bucket([]byte("kv"))
			for i := 0; i < 8; i++ {
				if err := b.Put([]byte(fmt.Sprintf("tx-%04d-%02d", seq, i)), blob); err != nil {
					return err
				}
			}
			return nil
		})
		if err != nil {
			// Freeze returned EIO; wait until parent sends SIGKILL.
			_, _ = io.Copy(io.Discard, os.Stdin)
			return
		}
		fmt.Printf("ACK %d\n", seq)
	}
}

func mountedWriter(t *testing.T, cmd *exec.Cmd, mount *FS, path string, opts CutOptions) DropStats {
	t.Helper()
	cmd.Stderr = os.Stderr
	in, err := cmd.StdinPipe()
	if err != nil {
		t.Fatal(err)
	}
	defer in.Close()
	out, err := cmd.StdoutPipe()
	if err != nil {
		t.Fatal(err)
	}
	if err := cmd.Start(); err != nil {
		t.Fatal(err)
	}
	defer func() {
		if cmd.ProcessState == nil {
			_ = cmd.Process.Kill()
			_ = cmd.Wait()
		}
	}()
	line, err := bufio.NewReader(out).ReadString('\n')
	if line != "READY\n" || err != nil {
		t.Fatalf("writer readiness %q: %v", line, err)
	}
	syncDir(t, path)
	start := time.Now()
	mount.Freeze()
	if err := cmd.Process.Kill(); err != nil {
		t.Fatal(err)
	}
	if err := cmd.Wait(); err == nil {
		t.Fatal("writer exited without SIGKILL")
	}
	if err := mount.Unmount(); err != nil {
		t.Fatal(err)
	}
	if d := time.Since(start); d > 2*time.Second {
		t.Fatalf("kill and unmount took %s", d)
	}
	assertMounted(t, path, false)
	stats := mount.Rollback(opts)
	if stats.Err != nil {
		t.Fatal(stats.Err)
	}
	return stats
}

func mmapFixture(t *testing.T) (string, string, *FS) {
	t.Helper()
	if _, err := os.Stat("/dev/fuse"); os.IsNotExist(err) {
		t.Skip("no /dev/fuse")
	}
	back, path := t.TempDir(), t.TempDir()
	m, err := Mount(back, path)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := m.Close(); err != nil {
			t.Error(err)
		}
	})
	return back, path, m
}

func reopenAfterCut(t *testing.T, back, path string) {
	t.Helper()
	m, err := Mount(back, path)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := m.Close(); err != nil {
			t.Error(err)
		}
	})
}

func TestBboltSharedMetaAfterCut(t *testing.T) {
	back, path, m := mmapFixture(t)
	file := filepath.Join(path, "raft.db")
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	cmd := exec.CommandContext(ctx, os.Args[0], "-test.run=^TestBoltWriterHelper$")
	cmd.Env = append(os.Environ(), "FUSS_TEST_BOLT_WRITER="+file)
	stats := mountedWriter(t, cmd, m, path, CutOptions{})
	if stats.Bytes == 0 {
		t.Fatal("pending transaction did not reach FUSE")
	}
	reopenAfterCut(t, back, path)
	verifyBoltInSubprocess(t, ctx, file, "synced", "value", "", "pending")
}

// TestCrashFS_WriteThrough_BBoltTornWrite verifies that bbolt recovers cleanly
// when a durable (NoSync: false) transaction is torn mid-tx.write() across
// copy-on-write data/freelist sectors: the last acknowledged transaction
// survives, the torn in-flight transaction is absent, and tx.Check() passes.
func TestCrashFS_WriteThrough_BBoltTornWrite(t *testing.T) {
	for _, sector := range []int{4096, 512} {
		t.Run(fmt.Sprintf("sector=%d", sector), func(t *testing.T) {
			back, path, m := mmapFixture(t)
			file := filepath.Join(path, "raft.db")
			ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
			defer cancel()
			cmd := exec.CommandContext(ctx, os.Args[0], "-test.run=^TestBoltTornWriterHelper$")
			cmd.Env = append(os.Environ(), "FUSS_TEST_BOLT_TORN_WRITER="+file)
			cmd.Stderr = os.Stderr
			in, err := cmd.StdinPipe()
			if err != nil {
				t.Fatal(err)
			}
			defer in.Close()
			out, err := cmd.StdoutPipe()
			if err != nil {
				t.Fatal(err)
			}
			if err := cmd.Start(); err != nil {
				t.Fatal(err)
			}
			defer func() {
				if cmd.ProcessState == nil {
					_ = cmd.Process.Kill()
					_ = cmd.Wait()
				}
			}()
			scanner := bufio.NewScanner(out)
			if !scanner.Scan() || scanner.Text() != "READY" {
				t.Fatalf("writer readiness %q: %v", scanner.Text(), scanner.Err())
			}
			syncDir(t, path)

			var lastAck atomic.Int64
			ackDone := make(chan struct{})
			go func() {
				defer close(ackDone)
				for scanner.Scan() {
					if rest, ok := strings.CutPrefix(scanner.Text(), "ACK "); ok {
						if n, err := strconv.ParseInt(rest, 10, 64); err == nil {
							lastAck.Store(n)
						}
					}
				}
			}()

			// Wait until bbolt has dirtied at least two 4 KiB pages in-flight
			// during tx.write() (never a single-page meta write), then freeze
			// atomically while holding cache.mu so Fsync cannot clear them first.
			deadline := time.Now().Add(5 * time.Second)
			froze := false
			for time.Now().Before(deadline) {
				m.cache.mu.Lock()
				for _, d := range m.cache.dirty {
					if len(occupiedSectors(d, 4096)) >= 2 {
						m.Freeze()
						froze = true
						break
					}
				}
				m.cache.mu.Unlock()
				if froze {
					break
				}
				time.Sleep(500 * time.Microsecond)
			}
			if !froze {
				t.Fatal("bbolt writer never dirtied >=2 pages before deadline")
			}

			start := time.Now()
			if err := cmd.Process.Kill(); err != nil {
				t.Fatal(err)
			}
			if err := cmd.Wait(); err == nil {
				t.Fatal("writer exited without SIGKILL")
			}
			<-ackDone
			if err := m.Unmount(); err != nil {
				t.Fatal(err)
			}
			if d := time.Since(start); d > 2*time.Second {
				t.Fatalf("kill and unmount took %s", d)
			}
			assertMounted(t, path, false)
			stats := m.Rollback(CutOptions{TornWrites: true, SectorSize: sector, Seed: 7})
			if stats.Err != nil {
				t.Fatal(stats.Err)
			}
			if stats.TornFiles == 0 || stats.TornBytes == 0 || stats.Bytes == 0 {
				t.Fatalf("expected non-vacuous torn write on bbolt file, got %+v", stats)
			}
			acked := lastAck.Load()
			presentKey := ""
			if acked > 0 {
				presentKey = fmt.Sprintf("tx-%04d-00", acked)
			}
			absentKey := fmt.Sprintf("tx-%04d-00", acked+1)
			reopenAfterCut(t, back, path)
			verifyBoltInSubprocess(t, ctx, file, "committed", "v1", presentKey, absentKey)
		})
	}
}

func TestSQLiteWALAfterCut(t *testing.T) {
	for _, torn := range []bool{false, true} {
		t.Run(fmt.Sprintf("torn=%t", torn), func(t *testing.T) {
			back, path, m := mmapFixture(t)
			file := filepath.Join(path, "db")
			ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
			defer cancel()
			cmd := exec.CommandContext(ctx, "python3", "-c", `
import sqlite3, sys
db=sqlite3.connect(sys.argv[1])
assert db.execute("pragma journal_mode=wal").fetchone()==("wal",)
db.execute("pragma synchronous=full")
db.execute("create table kv(k integer primary key,v blob)")
db.execute("insert into kv values(1, 'checkpoint')")
db.commit()
assert db.execute("pragma wal_checkpoint(truncate)").fetchone()==(0,0,0)
db.execute("insert into kv values(2,'wal')")
db.commit()
db.execute("pragma cache_size=8")
db.executemany("insert into kv(v) values(zeroblob(8192))",[()] * 64)
print("READY",flush=True)
sys.stdin.read()
`, file)
			st := mountedWriter(t, cmd, m, path, CutOptions{TornWrites: torn, SectorSize: 4096, Seed: 42})
			if st.Bytes == 0 || (torn && st.TornBytes == 0) {
				t.Fatalf("no pending WAL spill: %+v", st)
			}
			reopenAfterCut(t, back, path)
			result, err := exec.CommandContext(ctx, "python3", "-c", `
import sqlite3, sys
db=sqlite3.connect(sys.argv[1])
assert db.execute("pragma integrity_check").fetchall()==[("ok",)]
assert db.execute("select k,v from kv order by k").fetchall()==[(1,"checkpoint"),(2,"wal")]
`, file).CombinedOutput()
			if err != nil {
				t.Fatalf("SQLite recovery: %v %s", err, result)
			}
		})
	}
}

func TestDirtySharedMappingExitAndUnmount(t *testing.T) {
	back, path, m := mmapFixture(t)
	file := filepath.Join(path, "mapped")
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	cmd := exec.CommandContext(ctx, "python3", "-c", `
import mmap, os, sys
f=open(sys.argv[1],"w+b")
f.truncate(16<<20)
os.fsync(f.fileno())
mem=mmap.mmap(f.fileno(),0,flags=mmap.MAP_SHARED,prot=mmap.PROT_READ|mmap.PROT_WRITE)
mem[:]=b'x'*len(mem)
print("READY",flush=True)
sys.stdin.read()
`, file)
	mountedWriter(t, cmd, m, path, CutOptions{})
	reopenAfterCut(t, back, path)
	got, err := os.ReadFile(file)
	if err != nil || len(got) != 16<<20 || len(bytes.Trim(got, "\x00")) != 0 {
		t.Fatalf("mapped bytes survived: length %d, err %v", len(got), err)
	}
}

func TestCrashFS_WriteThrough_SQLiteWALActiveKillFencesOps(t *testing.T) {
	back, path, m := mmapFixture(t)
	file := filepath.Join(path, "active.db")
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	cmd := exec.CommandContext(ctx, "python3", "-c", `
import sqlite3, sys
db = sqlite3.connect(sys.argv[1])
assert db.execute("pragma journal_mode=wal").fetchone() == ("wal",)
db.execute("pragma synchronous=full")
db.execute("create table kv(k integer primary key, v text)")
for i in range(1, 21):
    db.execute("insert into kv values(?, ?)", (i, f"durable-{i}"))
    db.commit()
# Switch to synchronous=off and commit row 21 BEFORE signalling READY so
# un-fsynced WAL bytes are guaranteed present in crashfs before Freeze().
db.execute("pragma synchronous=off")
db.execute("insert into kv values(?, ?)", (21, "x" * 1024))
db.commit()
print("READY", flush=True)
i = 22
while True:
    try:
        db.execute("insert into kv values(?, ?)", (i, "x" * 1024))
        db.commit()
    except sqlite3.Error:
        pass
    i += 1
`, file)
	cmd.Stderr = os.Stderr
	out, err := cmd.StdoutPipe()
	if err != nil {
		t.Fatal(err)
	}
	if err := cmd.Start(); err != nil {
		t.Fatal(err)
	}
	defer func() {
		if cmd.ProcessState == nil {
			_ = cmd.Process.Kill()
			_ = cmd.Wait()
		}
	}()
	line, err := bufio.NewReader(out).ReadString('\n')
	if line != "READY\n" || err != nil {
		t.Fatalf("writer readiness %q: %v", line, err)
	}
	syncDir(t, path)

	m.Freeze()
	// Give the active writer loop up to 2s to hit the freeze fence.
	deadline := time.Now().Add(2 * time.Second)
	for m.FencedOpsDropped() == 0 && time.Now().Before(deadline) {
		time.Sleep(5 * time.Millisecond)
	}
	start := time.Now()
	if err := cmd.Process.Kill(); err != nil {
		t.Fatal(err)
	}
	if err := cmd.Wait(); err == nil {
		t.Fatal("writer exited without SIGKILL")
	}
	if err := m.Unmount(); err != nil {
		t.Fatal(err)
	}
	if d := time.Since(start); d > 2*time.Second {
		t.Fatalf("kill and unmount took %s", d)
	}
	assertMounted(t, path, false)
	stats := m.Rollback(CutOptions{})
	if stats.Err != nil {
		t.Fatal(stats.Err)
	}
	if stats.Bytes == 0 {
		t.Fatalf("expected non-vacuous un-fsynced WAL rollback bytes, got %+v", stats)
	}
	if m.FencedOpsDropped() == 0 || stats.FencedOps != m.FencedOpsDropped() {
		t.Fatalf("expected fenced ops during active SQLite WAL kill: total=%d stats=%+v", m.FencedOpsDropped(), stats)
	}

	reopenAfterCut(t, back, path)
	result, err := exec.CommandContext(ctx, "python3", "-c", `
import sqlite3, sys
db = sqlite3.connect(sys.argv[1])
assert db.execute("pragma integrity_check").fetchall() == [("ok",)]
rows = db.execute("select k, v from kv order by k").fetchall()
want = [(i, f"durable-{i}") for i in range(1, 21)]
assert rows == want, f"got {len(rows)} rows: {rows[:5]}..{rows[-5:]}"
`, file).CombinedOutput()
	if err != nil {
		t.Fatalf("SQLite active-kill recovery: %v %s", err, result)
	}
}

func TestCrashFS_DirectMode_DirectIOFlagBehavior(t *testing.T) {
	if _, err := os.Stat("/dev/fuse"); os.IsNotExist(err) {
		t.Skip("no /dev/fuse")
	}
	// Verify FOPEN_DIRECT_IO bypasses the kernel page cache on an open handle
	// even when backing file size and mtime remain identical, whereas
	// write_through continues serving the cached page until reopen/remount.
	checkOpenReadAfterBackingOverwrite := func(t *testing.T, mode IOMode, wantAfter string) {
		t.Helper()
		bdir, mdir := t.TempDir(), t.TempDir()
		mnt, err := MountWithOptions(bdir, mdir, MountOptions{IOMode: mode})
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() {
			if err := mnt.Close(); err != nil {
				t.Error(err)
			}
		})
		wantFlag := uint32(0)
		if mode == IOModeDirect {
			wantFlag = fuse.FOPEN_DIRECT_IO
		}
		if mnt.IOMode() != mode || mnt.openFlags() != wantFlag {
			t.Fatalf("mode = %q openFlags = %#x; want %q %#x", mnt.IOMode(), mnt.openFlags(), mode, wantFlag)
		}
		file := filepath.Join(mdir, "direct.txt")
		backingFile := filepath.Join(bdir, "direct.txt")
		f := openFile(t, file, os.O_CREATE|os.O_RDWR, 0o600)
		writeString(t, f, "aaaa")
		if err := f.Sync(); err != nil {
			t.Fatal(err)
		}
		syncDir(t, mdir)
		buf := make([]byte, 4)
		if _, err := f.ReadAt(buf, 0); err != nil || string(buf) != "aaaa" {
			t.Fatalf("%s initial read = %q, %v", mode, buf, err)
		}
		st, err := os.Stat(backingFile)
		if err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(backingFile, []byte("bbbb"), 0o600); err != nil {
			t.Fatal(err)
		}
		// Restore identical atime/mtime so kernel FUSE attribute checks see no
		// size or timestamp change; only FOPEN_DIRECT_IO bypasses page cache.
		if err := os.Chtimes(backingFile, st.ModTime(), st.ModTime()); err != nil {
			t.Fatal(err)
		}
		if _, err := f.ReadAt(buf, 0); err != nil || string(buf) != wantAfter {
			t.Fatalf("%s read after same-mtime backing update = %q, %v; want %q", mode, buf, err, wantAfter)
		}
		closeFile(t, f)
	}

	checkOpenReadAfterBackingOverwrite(t, IOModeDirect, "bbbb")
	checkOpenReadAfterBackingOverwrite(t, IOModeWriteThrough, "aaaa")

	// Confirm clean invalid-mode error wording.
	if _, err := MountWithOptions(t.TempDir(), t.TempDir(), MountOptions{IOMode: "bogus"}); err == nil || !strings.Contains(err.Error(), "invalid crashfs io_mode") {
		t.Fatalf("MountWithOptions(bogus) = %v", err)
	}
}

// The extent and namespace tests also exercise logical rollback with open
// handles. Production cuts require an unmounted filesystem through Rollback.
func (m *FS) PowerCut(opts CutOptions) DropStats { return m.rollback(opts) }
func (m *FS) DropDirty() DropStats               { return m.rollback(CutOptions{}) }

// A dirty writer can arrive during process exit, while an earlier request is
// still in backing I/O under mu. Admission must not wait behind that request.
func TestFrozenRequestsBypassCacheLock(t *testing.T) {
	m := &FS{}
	n := &cacheNode{mount: m}
	f := &cacheFile{cache: &m.cache}
	dir := &cacheDir{node: n}
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	m.cache.mu.Lock()
	done := make(chan error, 1)
	go func() {
		m.Freeze()
		_, write := f.Write(ctx, []byte("x"), 0)
		_, _, _, create := n.Create(ctx, "x", 0, 0, nil)
		_, mkdir := n.Mkdir(ctx, "d", 0700, nil)
		_, copyRange := n.CopyFileRange(ctx, nil, 0, nil, nil, 0, 4096, 0)
		if flush := f.Flush(ctx); flush != 0 {
			done <- fmt.Errorf("frozen Flush returned %v; want 0", flush)
			return
		}
		mutating := []syscall.Errno{write, create, mkdir, copyRange, f.Fsync(ctx, 0), dir.Fsyncdir(ctx, 0),
			n.Unlink(ctx, "x"), n.Rmdir(ctx, "d"), n.Rename(ctx, "x", n, "y", 0), n.Setattr(ctx, nil, nil, nil),
			f.Allocate(ctx, 0, 4096, 0), n.Removexattr(ctx, "user.x"), n.Setxattr(ctx, "user.x", nil, 0)}
		for _, errno := range mutating {
			if errno != syscall.EIO {
				done <- fmt.Errorf("frozen mutation returned %v", errno)
				return
			}
		}
		if got := m.FencedOpsDropped(); got != int64(len(mutating)) {
			done <- fmt.Errorf("FencedOpsDropped = %d; want %d", got, len(mutating))
			return
		}
		done <- nil
	}()
	select {
	case err := <-done:
		m.cache.mu.Unlock()
		if err != nil {
			t.Fatal(err)
		}
	case <-time.After(time.Second):
		m.cache.mu.Unlock()
		t.Fatal("frozen request blocked on cache mutex")
	}
}

func TestUnmountBusyRetainsJournal(t *testing.T) {
	back, path, m := mmapFixture(t)
	f := openFile(t, filepath.Join(path, "volatile"), os.O_CREATE|os.O_RDWR, 0600)
	defer f.Close()
	writeString(t, f, "pending")
	m.Freeze()
	if err := m.Unmount(); err == nil {
		t.Fatal("unmounted with external descriptor open")
	}
	if st := m.Rollback(CutOptions{}); st.Err == nil {
		t.Fatal("rolled back a mounted filesystem")
	}
	if _, err := os.Stat(filepath.Join(back, "volatile")); err != nil {
		t.Fatalf("journal changed while busy: %v", err)
	}
	// Flush may report EIO, but Linux still closes the descriptor.
	_ = f.Close()
	if err := m.Unmount(); err != nil {
		t.Fatal(err)
	}
	if st := m.Rollback(CutOptions{}); st.Err != nil || st.DirOps != 1 {
		t.Fatalf("rollback after drain: %+v", st)
	}
	assertMounted(t, path, false)
}

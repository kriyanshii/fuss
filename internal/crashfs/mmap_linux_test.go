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
	"syscall"
	"testing"
	"time"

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
	db, err := bolt.Open(file, 0600, &bolt.Options{Timeout: 2 * time.Second})
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	if err := db.View(func(tx *bolt.Tx) error {
		b := tx.Bucket([]byte("kv"))
		if b == nil || string(b.Get([]byte("synced"))) != "value" || b.Get([]byte("pending")) != nil {
			return fmt.Errorf("recovered wrong transactions")
		}
		return nil
	}); err != nil {
		t.Fatal(err)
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
assert db.execute("pragma quick_check").fetchall()==[("ok",)]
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
		for _, errno := range []syscall.Errno{write, create, mkdir, copyRange, f.Fsync(ctx, 0), dir.Fsyncdir(ctx, 0), f.Flush(ctx),
			n.Unlink(ctx, "x"), n.Rmdir(ctx, "d"), n.Rename(ctx, "x", n, "y", 0), n.Setattr(ctx, nil, nil, nil),
			f.Allocate(ctx, 0, 4096, 0), n.Removexattr(ctx, "user.x"), n.Setxattr(ctx, "user.x", nil, 0)} {
			if errno != syscall.EIO {
				done <- fmt.Errorf("frozen mutation returned %v", errno)
				return
			}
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

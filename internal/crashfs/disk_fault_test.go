package crashfs

import (
	"sync"
	"syscall"
	"testing"
)

func TestDiskFaultControllerWriteAndFsync(t *testing.T) {
	var c DiskFaultController
	c.Activate(DiskFaultRule{Code: DiskErrENOSPC, OnWrite: true, OnFsync: true})
	if got := c.Check(DiskOpWrite, "a.wal"); got != syscall.ENOSPC {
		t.Fatalf("write ENOSPC = %v", got)
	}
	if got := c.Check(DiskOpFsync, "a.wal"); got != syscall.ENOSPC {
		t.Fatalf("fsync ENOSPC = %v", got)
	}
	if got := c.Check(DiskOp("read"), "a.wal"); got != 0 {
		t.Fatalf("read was blocked: %v", got)
	}

	c.Activate(DiskFaultRule{Code: DiskErrEIO, OnWrite: true})
	if got := c.Check(DiskOpWrite, "a.wal"); got != syscall.EIO {
		t.Fatalf("write EIO = %v", got)
	}
	if got := c.Check(DiskOpFsync, "a.wal"); got != 0 {
		t.Fatalf("write-only rule blocked fsync: %v", got)
	}

	c.Activate(DiskFaultRule{Code: DiskErrEIO, OnFsync: true})
	if got := c.Check(DiskOpWrite, "a.wal"); got != 0 {
		t.Fatalf("fsync-only rule blocked write: %v", got)
	}
	if got := c.Check(DiskOpFsync, "a.wal"); got != syscall.EIO {
		t.Fatalf("fsync EIO = %v", got)
	}
}

func TestDiskFaultControllerGlobMatching(t *testing.T) {
	var c DiskFaultController
	c.Activate(DiskFaultRule{Code: DiskErrENOSPC, OnWrite: true})
	if got := c.Check(DiskOpWrite, "any/file"); got != syscall.ENOSPC {
		t.Fatalf("empty glob = %v", got)
	}

	c.Activate(DiskFaultRule{Code: DiskErrEIO, OnWrite: true, Glob: "*.wal"})
	if got := c.Check(DiskOpWrite, "sub/0001.wal"); got != syscall.EIO {
		t.Fatalf("basename glob nested = %v", got)
	}
	if got := c.Check(DiskOpWrite, "sub/0001.blk"); got != 0 {
		t.Fatalf("basename glob matched non-wal: %v", got)
	}

	c.Activate(DiskFaultRule{Code: DiskErrENOSPC, OnWrite: true, Glob: "wal/*.blk"})
	if got := c.Check(DiskOpWrite, "wal/0001.blk"); got != syscall.ENOSPC {
		t.Fatalf("relative glob = %v", got)
	}
	if got := c.Check(DiskOpWrite, "other/0001.blk"); got != 0 {
		t.Fatalf("relative glob matched other dir: %v", got)
	}
}

func TestDiskFaultControllerClearResetsAndReturnsHits(t *testing.T) {
	var c DiskFaultController
	c.Activate(DiskFaultRule{Code: DiskErrENOSPC, OnWrite: true, OnFsync: true})
	_ = c.Check(DiskOpWrite, "a")
	_ = c.Check(DiskOpFsync, "a")
	if hits := c.Clear(); hits != 2 {
		t.Fatalf("hits = %d, want 2", hits)
	}
	if got := c.Check(DiskOpWrite, "a"); got != 0 {
		t.Fatalf("write after clear = %v", got)
	}
	if got := c.Check(DiskOpFsync, "a"); got != 0 {
		t.Fatalf("fsync after clear = %v", got)
	}
	if hits := c.Clear(); hits != 0 {
		t.Fatalf("second clear hits = %d", hits)
	}
}

func TestDiskFaultControllerClearGenIgnoresStaleGeneration(t *testing.T) {
	var c DiskFaultController
	gen1 := c.Activate(DiskFaultRule{Code: DiskErrENOSPC, OnWrite: true})
	if gen1 == 0 {
		t.Fatal("first Activate returned gen 0")
	}
	gen2 := c.Activate(DiskFaultRule{Code: DiskErrEIO, OnWrite: true})
	if gen2 <= gen1 {
		t.Fatalf("second gen = %d, want > %d", gen2, gen1)
	}
	if hits, ok := c.ClearGen(gen1); ok || hits != 0 {
		t.Fatalf("stale ClearGen(%d) = (%d, %v), want (0, false)", gen1, hits, ok)
	}
	if got := c.Check(DiskOpWrite, "a.wal"); got != syscall.EIO {
		t.Fatalf("newer rule lost after stale ClearGen: %v", got)
	}
	if hits, ok := c.ClearGen(gen2); !ok {
		t.Fatalf("ClearGen(%d) = (%d, %v), want success", gen2, hits, ok)
	}
	if got := c.Check(DiskOpWrite, "a.wal"); got != 0 {
		t.Fatalf("write after ClearGen = %v", got)
	}
}

func TestDiskFaultControllerConcurrentRace(t *testing.T) {
	var c DiskFaultController
	var wg sync.WaitGroup
	for i := 0; i < 8; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for j := 0; j < 200; j++ {
				_ = c.Check(DiskOpWrite, "a.wal")
				_ = c.Check(DiskOpFsync, "a.wal")
			}
		}()
	}
	wg.Add(1)
	go func() {
		defer wg.Done()
		for j := 0; j < 100; j++ {
			c.Activate(DiskFaultRule{Code: DiskErrEIO, OnWrite: true, OnFsync: true, Glob: "*.wal"})
			_ = c.Clear()
		}
	}()
	wg.Wait()
}

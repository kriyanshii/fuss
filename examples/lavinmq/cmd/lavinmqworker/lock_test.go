package main

import (
	"path/filepath"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

func TestAcquireVerifyLockSerializesConcurrentHolders(t *testing.T) {
	path := filepath.Join(t.TempDir(), ".verify.lock")
	var current atomic.Int32
	var max atomic.Int32
	var wg sync.WaitGroup
	for i := 0; i < 8; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			unlock, err := acquireVerifyLock(path, 5*time.Second)
			if err != nil {
				t.Errorf("acquire: %v", err)
				return
			}
			n := current.Add(1)
			for {
				prev := max.Load()
				if n <= prev || max.CompareAndSwap(prev, n) {
					break
				}
			}
			time.Sleep(20 * time.Millisecond)
			current.Add(-1)
			unlock()
		}()
	}
	wg.Wait()
	if got := max.Load(); got != 1 {
		t.Fatalf("max concurrent holders = %d, want 1", got)
	}
}

func TestAcquireVerifyLockTimesOut(t *testing.T) {
	path := filepath.Join(t.TempDir(), ".verify.lock")
	unlock, err := acquireVerifyLock(path, time.Second)
	if err != nil {
		t.Fatal(err)
	}
	defer unlock()
	start := time.Now()
	_, err = acquireVerifyLock(path, 80*time.Millisecond)
	if err == nil {
		t.Fatal("expected timeout while lock is held")
	}
	if time.Since(start) < 80*time.Millisecond {
		t.Fatalf("timeout returned too quickly: %v", err)
	}
}

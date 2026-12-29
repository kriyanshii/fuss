package crashfs

import (
	"math/rand"
	"sync"
	"testing"
	"time"
)

func TestSlowDiskControllerCancelAndSeed(t *testing.T) {
	var c SlowDiskController
	c.SetRand(rand.New(rand.NewSource(7)))
	c.Activate(SlowDiskRule{OnRead: true, Latency: 200 * time.Millisecond})

	done := make(chan time.Duration, 1)
	go func() {
		start := time.Now()
		c.Wait(DiskOpRead, "a.wal")
		done <- time.Since(start)
	}()
	time.Sleep(20 * time.Millisecond)
	c.Clear()
	select {
	case elapsed := <-done:
		if elapsed >= 150*time.Millisecond {
			t.Fatalf("Clear did not cancel sleep: %s", elapsed)
		}
	case <-time.After(time.Second):
		t.Fatal("Wait did not return after Clear")
	}

	c.SetRand(rand.New(rand.NewSource(7)))
	c.Activate(SlowDiskRule{OnWrite: true, Latency: 5 * time.Millisecond, Jitter: 5 * time.Millisecond})
	start := time.Now()
	c.Wait(DiskOpWrite, "a.wal")
	if time.Since(start) < 5*time.Millisecond {
		t.Fatal("latency was not applied")
	}
	hits, delay := c.Clear()
	if hits != 1 || delay <= 0 {
		t.Fatalf("hits=%d delay=%d", hits, delay)
	}
}

func TestSlowDiskWakeWaitersKeepsRule(t *testing.T) {
	var c SlowDiskController
	c.Activate(SlowDiskRule{OnWrite: true, Latency: 250 * time.Millisecond})
	done := make(chan struct{})
	go func() {
		c.Wait(DiskOpWrite, "a.wal")
		close(done)
	}()
	time.Sleep(20 * time.Millisecond)
	c.WakeWaiters()
	select {
	case <-done:
	case <-time.After(time.Second):
		t.Fatal("Wait did not return after WakeWaiters")
	}
	if !c.Active() {
		t.Fatal("WakeWaiters cleared the active rule")
	}
	start := time.Now()
	c.Wait(DiskOpWrite, "a.wal")
	if time.Since(start) < 200*time.Millisecond {
		t.Fatal("rule stopped delaying after WakeWaiters")
	}
	hits, delay := c.Clear()
	if hits != 2 || delay <= 0 {
		t.Fatalf("hits=%d delay=%d", hits, delay)
	}
}

func TestSlowDiskCancelledWaitersDoNotLeakDelay(t *testing.T) {
	var c SlowDiskController
	c.Activate(SlowDiskRule{OnWrite: true, Latency: 300 * time.Millisecond})

	var wg sync.WaitGroup
	for i := 0; i < 8; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			c.Wait(DiskOpWrite, "a.wal")
		}()
	}
	time.Sleep(20 * time.Millisecond)
	c.Clear()
	wg.Wait()

	c.Activate(SlowDiskRule{OnWrite: true, Latency: 8 * time.Millisecond})
	c.Wait(DiskOpWrite, "a.wal")
	hits, delay := c.Clear()
	if hits != 1 {
		t.Fatalf("hits=%d, want 1", hits)
	}
	if delay > int64(80*time.Millisecond) {
		t.Fatalf("delay=%d leaked from the cancelled window", delay)
	}
}

package engine

import (
	"context"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

func TestKeyLimiterBoundsConcurrencyPerKey(t *testing.T) {
	const limit = 2
	lim := newKeyLimiter(limit)

	var inFlight atomic.Int32
	var maxSeen atomic.Int32
	var wg sync.WaitGroup

	for i := 0; i < 16; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			rel, ok := lim.Acquire(context.Background(), "k0")
			if !ok {
				t.Errorf("Acquire failed unexpectedly")
				return
			}
			defer rel()

			cur := inFlight.Add(1)
			for {
				prev := maxSeen.Load()
				if cur <= prev || maxSeen.CompareAndSwap(prev, cur) {
					break
				}
			}
			time.Sleep(5 * time.Millisecond)
			inFlight.Add(-1)
		}()
	}
	wg.Wait()

	if got := maxSeen.Load(); got > limit {
		t.Fatalf("max concurrent ops on k0 = %d, want <= %d", got, limit)
	}
}

func TestKeyLimiterDistinctKeysDoNotBlockEachOther(t *testing.T) {
	lim := newKeyLimiter(1)

	rel0, ok := lim.TryAcquire("k0")
	if !ok {
		t.Fatal("expected TryAcquire(k0) to succeed")
	}
	defer rel0()

	if _, ok := lim.TryAcquire("k0"); ok {
		t.Fatal("expected second TryAcquire(k0) to fail at limit=1")
	}

	rel1, ok := lim.TryAcquire("k1")
	if !ok {
		t.Fatal("expected TryAcquire(k1) to succeed while k0 is saturated")
	}
	defer rel1()
}

func TestKeyLimiterAcquireHonorsContextCancel(t *testing.T) {
	lim := newKeyLimiter(1)
	rel, ok := lim.TryAcquire("k0")
	if !ok {
		t.Fatal("expected initial Acquire to succeed")
	}
	defer rel()

	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Millisecond)
	defer cancel()

	if _, ok := lim.Acquire(ctx, "k0"); ok {
		t.Fatal("expected Acquire on saturated key to fail when ctx expires")
	}
}

func TestMaxInFlightPerKeyValidation(t *testing.T) {
	head := `
name: inflight-load
topology:
  nodes: 1
nemesis:
  duration: 1s
  interval: 1s
  actions:
    - type: heal_all
workload:
  driver: exec_op
  exec:
    command: ["/bin/true"]
`
	if _, err := LoadYAMLTarget(writeYAML(t, head+"  max_in_flight_per_key: -1\n")); err == nil || !strings.Contains(err.Error(), "max_in_flight_per_key") {
		t.Fatalf("negative cap: %v", err)
	}
	a, err := LoadYAMLTarget(writeYAML(t, head+"  max_in_flight_per_key: 0\n"))
	if err != nil {
		t.Fatal(err)
	}
	if a.cfg.Workload.MaxInFlightPerKey != 0 {
		t.Fatalf("default/zero cap %d", a.cfg.Workload.MaxInFlightPerKey)
	}
}

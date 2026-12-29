package crashfs

import (
	"math/rand"
	"sync"
	"sync/atomic"
	"time"
)

// SlowDiskRule delays matching crashfs operations. Latency must be > 0.
// Jitter is an extra seeded delay in [0, Jitter].
type SlowDiskRule struct {
	OnRead  bool
	OnWrite bool
	OnFsync bool
	Latency time.Duration
	Jitter  time.Duration
	Glob    string
}

// slowDiskWindow holds one activation's rule, cancel channel, and counters.
type slowDiskWindow struct {
	gen        uint64
	cfg        SlowDiskRule
	clearCh    chan struct{}
	hits       atomic.Int64
	delayNanos atomic.Int64
	wg         sync.WaitGroup
}

// SlowDiskController is safe for concurrent FUSE workers and the nemesis scheduler.
// Sleeps never hold mu.
type SlowDiskController struct {
	mu     sync.Mutex
	active *slowDiskWindow
	gen    uint64
	rng    *rand.Rand
}

func (c *SlowDiskController) ensureRandLocked() {
	if c.rng == nil {
		c.rng = rand.New(rand.NewSource(1))
	}
}

// SetRand installs the seeded generator used for jitter draws.
func (c *SlowDiskController) SetRand(r *rand.Rand) {
	if c == nil {
		return
	}
	c.mu.Lock()
	c.rng = r
	c.mu.Unlock()
}

// Activate installs rule and returns the monotonic generation.
func (c *SlowDiskController) Activate(rule SlowDiskRule) uint64 {
	if c == nil {
		return 0
	}
	c.mu.Lock()
	c.ensureRandLocked()
	if c.active != nil {
		close(c.active.clearCh)
		c.active = nil
	}
	c.gen++
	c.active = &slowDiskWindow{
		gen:     c.gen,
		cfg:     rule,
		clearCh: make(chan struct{}),
	}
	gen := c.gen
	c.mu.Unlock()
	return gen
}

func (c *SlowDiskController) detachLocked() *slowDiskWindow {
	w := c.active
	if w == nil {
		return nil
	}
	close(w.clearCh)
	c.active = nil
	return w
}

func finishWindow(w *slowDiskWindow) (int64, int64) {
	if w == nil {
		return 0, 0
	}
	w.wg.Wait()
	return w.hits.Load(), w.delayNanos.Load()
}

// Clear deactivates the rule, wakes in-flight sleeps, waits for them, and
// returns exact hits and delay for that activation.
func (c *SlowDiskController) Clear() (int64, int64) {
	if c == nil {
		return 0, 0
	}
	c.mu.Lock()
	w := c.detachLocked()
	c.mu.Unlock()
	return finishWindow(w)
}

// WakeWaiters cancels in-flight sleeps without deactivating the rule or
// resetting counters. Used by unmount so fusermount cannot hang on EBUSY.
func (c *SlowDiskController) WakeWaiters() {
	if c == nil {
		return
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.active == nil {
		return
	}
	close(c.active.clearCh)
	c.active.clearCh = make(chan struct{})
}

// Gen returns the current activation generation.
func (c *SlowDiskController) Gen() uint64 {
	if c == nil {
		return 0
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.gen
}

// Active reports whether a slow_disk window is currently installed.
func (c *SlowDiskController) Active() bool {
	if c == nil {
		return false
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.active != nil
}

// ClearGen deactivates the fault only for the matching generation.
func (c *SlowDiskController) ClearGen(gen uint64) (int64, int64, bool) {
	if c == nil {
		return 0, 0, false
	}
	c.mu.Lock()
	if c.active == nil || c.active.gen != gen {
		c.mu.Unlock()
		return 0, 0, false
	}
	w := c.detachLocked()
	c.mu.Unlock()
	hits, delay := finishWindow(w)
	return hits, delay, true
}

// Wait sleeps for a seeded delay when op matches the active rule.
// The sleep holds no controller or cache lock and returns early when the
// window's clearCh is closed.
func (c *SlowDiskController) Wait(op DiskOp, relPath string) {
	if c == nil {
		return
	}
	c.mu.Lock()
	c.ensureRandLocked()
	w := c.active
	if w == nil || !slowDiskMatch(&w.cfg, op, relPath) {
		c.mu.Unlock()
		return
	}
	delay := w.cfg.Latency
	if w.cfg.Jitter > 0 {
		delay += time.Duration(c.rng.Int63n(int64(w.cfg.Jitter) + 1))
	}
	clearCh := w.clearCh
	w.hits.Add(1)
	w.wg.Add(1)
	c.mu.Unlock()
	defer w.wg.Done()

	start := time.Now()
	timer := time.NewTimer(delay)
	select {
	case <-timer.C:
	case <-clearCh:
		if !timer.Stop() {
			select {
			case <-timer.C:
			default:
			}
		}
	}
	w.delayNanos.Add(time.Since(start).Nanoseconds())
}

func slowDiskMatch(rule *SlowDiskRule, op DiskOp, relPath string) bool {
	if rule == nil {
		return false
	}
	switch op {
	case DiskOpRead:
		if !rule.OnRead {
			return false
		}
	case DiskOpWrite:
		if !rule.OnWrite {
			return false
		}
	case DiskOpFsync:
		if !rule.OnFsync {
			return false
		}
	default:
		return false
	}
	return matchRelGlob(rule.Glob, relPath)
}

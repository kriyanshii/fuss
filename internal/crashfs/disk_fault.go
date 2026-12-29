package crashfs

import (
	"path"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
)

type DiskOp string

const (
	DiskOpRead  DiskOp = "read"
	DiskOpWrite DiskOp = "write"
	DiskOpFsync DiskOp = "fsync"
)

type DiskErrorCode string

const (
	DiskErrENOSPC DiskErrorCode = "enospc"
	DiskErrEIO    DiskErrorCode = "eio"
)

type DiskFaultRule struct {
	Code    DiskErrorCode
	OnRead  bool
	OnWrite bool
	OnFsync bool
	Glob    string // empty matches all files; basename glob if no "/", else slash-normalized relative path
}

// DiskFaultController is safe for concurrent use by FUSE worker goroutines
// and the nemesis scheduler.
type DiskFaultController struct {
	mu     sync.RWMutex
	active *DiskFaultRule
	gen    uint64
	hits   atomic.Int64
}

// Activate installs rule and returns the monotonic generation for this activation.
func (c *DiskFaultController) Activate(rule DiskFaultRule) uint64 {
	if c == nil {
		return 0
	}
	c.mu.Lock()
	c.gen++
	r := rule
	c.active = &r
	c.hits.Store(0)
	gen := c.gen
	c.mu.Unlock()
	return gen
}

// Clear deactivates any active fault and returns the number of intercepted ops.
func (c *DiskFaultController) Clear() int64 {
	if c == nil {
		return 0
	}
	c.mu.Lock()
	c.active = nil
	hits := c.hits.Swap(0)
	c.mu.Unlock()
	return hits
}

// Gen returns the current activation generation.
func (c *DiskFaultController) Gen() uint64 {
	if c == nil {
		return 0
	}
	c.mu.RLock()
	defer c.mu.RUnlock()
	return c.gen
}

// ClearGen deactivates the fault only when it is still the activation identified by gen.
func (c *DiskFaultController) ClearGen(gen uint64) (int64, bool) {
	if c == nil {
		return 0, false
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.active == nil || c.gen != gen {
		return 0, false
	}
	c.active = nil
	hits := c.hits.Swap(0)
	return hits, true
}

// Check returns syscall.ENOSPC, syscall.EIO, or 0 if the operation should proceed.
func (c *DiskFaultController) Check(op DiskOp, relPath string) syscall.Errno {
	if c == nil {
		return 0
	}
	c.mu.RLock()
	rule := c.active
	c.mu.RUnlock()
	if rule == nil {
		return 0
	}
	switch op {
	case DiskOpRead:
		if !rule.OnRead {
			return 0
		}
	case DiskOpWrite:
		if !rule.OnWrite {
			return 0
		}
	case DiskOpFsync:
		if !rule.OnFsync {
			return 0
		}
	default:
		return 0
	}
	if !matchRelGlob(rule.Glob, relPath) {
		return 0
	}
	c.hits.Add(1)
	if rule.Code == DiskErrENOSPC {
		return syscall.ENOSPC
	}
	return syscall.EIO
}

func matchRelGlob(glob, relPath string) bool {
	if glob == "" {
		return true
	}
	slashGlob := filepath.ToSlash(glob)
	slashRel := strings.TrimPrefix(filepath.ToSlash(filepath.Clean(relPath)), "./")
	target := slashRel
	if !strings.Contains(slashGlob, "/") {
		target = path.Base(slashRel)
	}
	matched, err := path.Match(slashGlob, target)
	return err == nil && matched
}

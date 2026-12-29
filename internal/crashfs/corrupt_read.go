package crashfs

import (
	"encoding/binary"
	"hash/fnv"
	"path"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
)

const (
	corruptReadModeFlip = "flip"
	corruptReadModeZero = "zero"
)

// CorruptReadConfig mutates FUSE Read buffers without writing backing files.
// Empty Glob matches every relative path. Bits defaults to 1 (valid 1..64).
// Probability defaults to 1.0 (valid (0, 1]). Mode is "flip" or "zero".
type CorruptReadConfig struct {
	Glob        string
	Bits        int
	Probability float64
	Mode        string
}

// corruptReadWindow holds one activation's config, seed, and counters.
type corruptReadWindow struct {
	gen          uint64
	cfg          CorruptReadConfig
	seed         int64
	hits         atomic.Int64
	bytesFlipped atomic.Int64
	wg           sync.WaitGroup
}

// CorruptReadController is safe for concurrent FUSE Read workers and the
// nemesis scheduler. Apply never shares a mutable RNG across goroutines.
type CorruptReadController struct {
	mu     sync.Mutex
	active *corruptReadWindow
	gen    uint64
}

func normalizeCorruptReadConfig(cfg CorruptReadConfig) CorruptReadConfig {
	cfg.Glob = strings.TrimSpace(cfg.Glob)
	if cfg.Bits == 0 {
		cfg.Bits = 1
	}
	if cfg.Probability == 0 {
		cfg.Probability = 1
	}
	if strings.TrimSpace(cfg.Mode) == "" {
		cfg.Mode = corruptReadModeFlip
	} else {
		cfg.Mode = strings.TrimSpace(cfg.Mode)
	}
	return cfg
}

// Activate installs cfg for gen using seed and replaces any prior window.
func (c *CorruptReadController) Activate(gen uint64, seed int64, cfg CorruptReadConfig) {
	if c == nil {
		return
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	if gen == 0 {
		c.gen++
		gen = c.gen
	} else {
		c.gen = gen
	}
	c.active = &corruptReadWindow{
		gen:  gen,
		cfg:  normalizeCorruptReadConfig(cfg),
		seed: seed,
	}
}

func (c *CorruptReadController) detachLocked() *corruptReadWindow {
	w := c.active
	c.active = nil
	return w
}

func finishCorruptReadWindow(w *corruptReadWindow) (int64, int64) {
	if w == nil {
		return 0, 0
	}
	w.wg.Wait()
	return w.hits.Load(), w.bytesFlipped.Load()
}

// Clear deactivates the window and returns hits and mutated-byte counts.
func (c *CorruptReadController) Clear() (int64, int64) {
	if c == nil {
		return 0, 0
	}
	c.mu.Lock()
	w := c.detachLocked()
	c.mu.Unlock()
	return finishCorruptReadWindow(w)
}

// Gen returns the current activation generation.
func (c *CorruptReadController) Gen() uint64 {
	if c == nil {
		return 0
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.gen
}

// Active reports whether a corrupt_read window is currently installed.
func (c *CorruptReadController) Active() bool {
	if c == nil {
		return false
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.active != nil
}

// ClearGen deactivates the fault only for the matching generation.
func (c *CorruptReadController) ClearGen(gen uint64) (int64, int64, bool) {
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
	hits, flipped := finishCorruptReadWindow(w)
	return hits, flipped, true
}

// Apply mutates buf in place for a matching active window. It never writes
// backing storage. Concurrent FUSE Read goroutines derive independent state
// from (seed, relPath, off, len(buf)).
func (c *CorruptReadController) Apply(relPath string, off int64, buf []byte) bool {
	if c == nil || len(buf) == 0 {
		return false
	}
	c.mu.Lock()
	w := c.active
	if w == nil || !matchCorruptReadGlob(w.cfg.Glob, relPath) {
		c.mu.Unlock()
		return false
	}
	cfg := w.cfg
	seed := w.seed
	w.wg.Add(1)
	c.mu.Unlock()
	defer w.wg.Done()

	state := corruptReadState(seed, relPath, off, uint64(len(buf)))
	p := float64(splitmix64(&state)>>11) / float64(uint64(1)<<53)
	if p >= cfg.Probability {
		return false
	}

	mutated := 0
	switch cfg.Mode {
	case corruptReadModeZero:
		mutated = corruptReadZero(buf, cfg.Bits, &state)
	default:
		mutated = corruptReadFlip(buf, cfg.Bits, &state)
	}
	if mutated == 0 {
		return false
	}
	w.hits.Add(1)
	w.bytesFlipped.Add(int64(mutated))
	return true
}

func splitmix64(state *uint64) uint64 {
	*state += 0x9e3779b97f4a7c15
	z := *state
	z = (z ^ (z >> 30)) * 0xbf58476d1ce4e5b9
	z = (z ^ (z >> 27)) * 0x94d049bb133111eb
	return z ^ (z >> 31)
}

func corruptReadState(seed int64, relPath string, off int64, n uint64) uint64 {
	h := fnv.New64a()
	var buf [8]byte
	binary.LittleEndian.PutUint64(buf[:], uint64(seed))
	_, _ = h.Write(buf[:])
	binary.LittleEndian.PutUint64(buf[:], uint64(len(relPath)))
	_, _ = h.Write(buf[:])
	_, _ = h.Write([]byte(relPath))
	binary.LittleEndian.PutUint64(buf[:], uint64(off))
	_, _ = h.Write(buf[:])
	binary.LittleEndian.PutUint64(buf[:], n)
	_, _ = h.Write(buf[:])
	return h.Sum64()
}

func corruptReadFlip(buf []byte, bits int, state *uint64) int {
	nbits := len(buf) * 8
	k := bits
	if k > nbits {
		k = nbits
	}
	if k <= 0 {
		return 0
	}
	var seen [64]int
	nseen := 0
	var pos [64]int
	sparsePartialFY(state, nbits, k, &pos)
	for i := 0; i < k; i++ {
		byteIdx := pos[i] / 8
		bitIdx := pos[i] % 8
		buf[byteIdx] ^= 1 << bitIdx
		found := false
		for s := 0; s < nseen; s++ {
			if seen[s] == byteIdx {
				found = true
				break
			}
		}
		if !found {
			seen[nseen] = byteIdx
			nseen++
		}
	}
	return nseen
}

func corruptReadZero(buf []byte, bits int, state *uint64) int {
	k := bits
	if k > len(buf) {
		k = len(buf)
	}
	if k <= 0 {
		return 0
	}
	var idx [64]int
	sparsePartialFY(state, len(buf), k, &idx)
	for i := 0; i < k; i++ {
		if buf[idx[i]] == 0 {
			buf[idx[i]] = 0xFF
		} else {
			buf[idx[i]] = 0
		}
	}
	return k
}

// sparsePartialFY fills out[0:k] with distinct indices from [0, n) using a
// stack swap table of at most 64 entries. bits is capped at 64, so the table
// never grows with n.
func sparsePartialFY(state *uint64, n, k int, out *[64]int) {
	var keys [128]int
	var vals [128]int
	used := 0
	get := func(idx int) int {
		for s := 0; s < used; s++ {
			if keys[s] == idx {
				return vals[s]
			}
		}
		return idx
	}
	set := func(idx, v int) {
		for s := 0; s < used; s++ {
			if keys[s] == idx {
				vals[s] = v
				return
			}
		}
		keys[used] = idx
		vals[used] = v
		used++
	}
	for i := 0; i < k; i++ {
		j := i + int(splitmix64(state)%uint64(n-i))
		vi, vj := get(i), get(j)
		set(i, vj)
		set(j, vi)
		out[i] = vj
	}
}

func matchCorruptReadGlob(glob, relPath string) bool {
	if glob == "" {
		return true
	}
	slashGlob := filepath.ToSlash(glob)
	if !strings.Contains(slashGlob, "**") {
		return matchRelGlob(glob, relPath)
	}
	slashRel := strings.TrimPrefix(filepath.ToSlash(filepath.Clean(relPath)), "./")
	return matchDoublestar(slashGlob, slashRel)
}

func matchDoublestar(pattern, name string) bool {
	return matchDoublestarParts(strings.Split(pattern, "/"), strings.Split(name, "/"))
}

func matchDoublestarParts(pat, name []string) bool {
	for len(pat) > 0 {
		if pat[0] == "**" {
			if len(pat) == 1 {
				return true
			}
			for i := 0; i <= len(name); i++ {
				if matchDoublestarParts(pat[1:], name[i:]) {
					return true
				}
			}
			return false
		}
		if len(name) == 0 {
			return false
		}
		ok, err := path.Match(pat[0], name[0])
		if err != nil || !ok {
			return false
		}
		pat = pat[1:]
		name = name[1:]
	}
	return len(name) == 0
}

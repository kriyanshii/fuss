// Package crashfs simulates the loss of unsynced file data on power failure.
package crashfs

import (
	"errors"
	"fmt"
	"io"
	"math/rand"
	"os"
	"slices"
	"sort"
	"sync"
	"sync/atomic"
	"time"
)

// IOMode selects how crashfs configures kernel caching on open files.
type IOMode string

const (
	// IOModeWriteThrough is the default cached write-through mode. Shared
	// mappings use the Linux page cache while regular writes still reach
	// crashfs synchronously (FUSE writeback cache stays disabled).
	IOModeWriteThrough IOMode = "write_through"
	// IOModeDirect opts into FOPEN_DIRECT_IO to preserve v1.0.0 uncached I/O
	// semantics (incompatible with MAP_SHARED on kernels that disallow it).
	IOModeDirect IOMode = "direct"
)

// ParseIOMode validates a crashfs io_mode value.
// Empty input defaults to IOModeWriteThrough; whitespace-padded values are rejected.
func ParseIOMode(raw string) (IOMode, error) {
	switch raw {
	case "", string(IOModeWriteThrough):
		return IOModeWriteThrough, nil
	case string(IOModeDirect):
		return IOModeDirect, nil
	default:
		return "", fmt.Errorf("invalid crashfs io_mode %q (want %q or %q)", raw, IOModeWriteThrough, IOModeDirect)
	}
}

// MountOptions configures a crashfs mount.
type MountOptions struct {
	IOMode       IOMode
	DiskFaults   *DiskFaultController   // nil allocates a fresh controller
	SlowDisks    *SlowDiskController    // nil allocates a fresh controller
	CorruptReads *CorruptReadController // nil allocates a fresh controller
}

// ErrPowerCutUnsupported identifies hosts without the prerequisites for crashfs.
var ErrPowerCutUnsupported = errors.New("crashfs power cuts unsupported")

// DropStats counts the files with pending mutations and the distinct bytes
// buffered in their dirty ranges. Size-only changes count as files.
// TornFiles and TornBytes count unsynced files whose dirty sector prefix was
// persisted. Files and Bytes still count the discarded remainder.
// RemovedInodes counts distinct inodes whose unsynced unlink, rmdir, or
// overwriting rename this cut rolled back.
type DropStats struct {
	Files         int
	Bytes         int64
	DirOps        int
	TornFiles     int
	TornBytes     int64
	RemovedInodes int
	FencedOps     int64
	Err           error
}

// CutOptions selects power-cut behavior. The zero value drops every unsynced
// mutation. TornWrites persists a deterministic prefix of dirty sectors.
type CutOptions struct {
	TornWrites bool
	SectorSize int
	Seed       int64
}

// File identity keeps dirty data with its inode across renames and hard links.
type fileID struct {
	dev uint64
	ino uint64
}

type dirtyRange struct {
	off  int64
	data []byte
}

func (r dirtyRange) end() int64 { return r.off + int64(len(r.data)) }

type dirtyFile struct {
	order   uint64
	size    int64
	baseEnd int64 // durable bytes beyond this offset were truncated in memory
	mtime   time.Time
	ranges  []dirtyRange
	backing *os.File // an owned writable descriptor pins the inode while dirty
	writeAt func([]byte, int64) (int, error)
}

// Hold mu for each operation, including backing I/O. Drop advances the
// generation so queued mutations from pre-cut handles cannot resurrect data.
type pageCache struct {
	mu             sync.Mutex
	generation     uint64
	nextOrder      uint64
	dirty          map[fileID]*dirtyFile
	openCount      map[fileID]int
	hidden         map[fileID]uint64
	cutFence       atomic.Bool  // rejects new FUSE requests without waiting on backing I/O
	fencedTotal    atomic.Int64 // cumulative mutating FUSE ops rejected while frozen
	fencedSinceCut atomic.Int64 // mutating FUSE ops rejected since the previous cut
	frozen         bool
	closed         bool
}

func (c *pageCache) recordFenced() {
	c.fencedTotal.Add(1)
	c.fencedSinceCut.Add(1)
}

func (c *pageCache) addHandle(id fileID) {
	if c.openCount == nil {
		c.openCount = make(map[fileID]int)
	}
	c.openCount[id]++
}

func (c *pageCache) dropHandle(id fileID) {
	if n := c.openCount[id]; n > 1 {
		c.openCount[id] = n - 1
	} else {
		delete(c.openCount, id)
	}
}

// maybeEvict removes an unreachable dirty inode once no handles reference it.
// Caller must hold c.mu.
func (c *pageCache) maybeEvict(id fileID, nlink func(*os.File) (uint64, error)) bool {
	if c.openCount[id] > 0 {
		return false
	}
	d := c.dirty[id]
	if d == nil {
		return false
	}
	n, err := nlink(d.backing)
	if err != nil || n != 0 {
		return false
	}
	delete(c.dirty, id)
	_ = d.backing.Close()
	return true
}

func (c *pageCache) freeze()   { c.frozen = true }
func (c *pageCache) unfreeze() { c.frozen = false }

func (c *pageCache) edit(id fileID, size int64, pin func() (*os.File, error)) (*dirtyFile, error) {
	if d := c.dirty[id]; d != nil {
		return d, nil
	}
	f, err := pin()
	if err != nil {
		return nil, err
	}
	c.nextOrder++
	d := &dirtyFile{order: c.nextOrder, size: size, baseEnd: size, backing: f}
	if c.dirty == nil {
		c.dirty = make(map[fileID]*dirtyFile)
	}
	c.dirty[id] = d
	return d, nil
}

func (d *dirtyFile) write(off int64, data []byte) {
	if len(data) == 0 {
		return
	}
	r := dirtyRange{off, slices.Clone(data)}
	start := sort.Search(len(d.ranges), func(i int) bool { return d.ranges[i].end() > off })
	end := sort.Search(len(d.ranges), func(i int) bool { return d.ranges[i].off >= r.end() })
	replacement := make([]dirtyRange, 0, 3)
	if start < end && d.ranges[start].off < off {
		old := d.ranges[start]
		replacement = append(replacement, dirtyRange{old.off, old.data[:off-old.off]})
	}
	replacement = append(replacement, r)
	if start < end && d.ranges[end-1].end() > r.end() {
		old := d.ranges[end-1]
		replacement = append(replacement, dirtyRange{r.end(), old.data[r.end()-old.off:]})
	}
	d.ranges = slices.Replace(d.ranges, start, end, replacement...)
	d.size = max(d.size, r.end())
	d.mtime = time.Now()
}

func (d *dirtyFile) truncate(size int64) {
	d.size = size
	d.baseEnd = min(d.baseEnd, size)
	d.mtime = time.Now()
	end := sort.Search(len(d.ranges), func(i int) bool { return d.ranges[i].off >= size })
	if end > 0 && d.ranges[end-1].end() > size {
		r := &d.ranges[end-1]
		r.data = r.data[:size-r.off]
	}
	clear(d.ranges[end:])
	d.ranges = d.ranges[:end]
}

func (d *dirtyFile) read(buf []byte, off int64, readAt func([]byte, int64) (int, error)) (int, error) {
	if off >= d.size {
		return 0, nil
	}
	buf = buf[:min(int64(len(buf)), d.size-off)]
	clear(buf)
	if off < d.baseEnd {
		if _, err := readAt(buf[:min(int64(len(buf)), d.baseEnd-off)], off); err != nil && err != io.EOF {
			return 0, err
		}
	}
	end := off + int64(len(buf))
	start := sort.Search(len(d.ranges), func(i int) bool { return d.ranges[i].end() > off })
	for _, r := range d.ranges[start:] {
		if r.off >= end {
			break
		}
		lo, hi := max(off, r.off), min(end, r.end())
		copy(buf[lo-off:hi-off], r.data[lo-r.off:hi-r.off])
	}
	return len(buf), nil
}

func (c *pageCache) sync(id fileID, cleanSync func() error) error {
	d := c.dirty[id]
	if d == nil {
		return cleanSync()
	}
	// Remove the old suffix first so a shrink followed by a grow creates holes.
	if err := d.backing.Truncate(d.baseEnd); err != nil {
		return err
	}
	for _, r := range d.ranges {
		if _, err := d.backing.WriteAt(r.data, r.off); err != nil {
			return err
		}
	}
	if err := d.backing.Truncate(d.size); err != nil {
		return err
	}
	if err := d.backing.Sync(); err != nil {
		return err
	}
	delete(c.dirty, id)
	_ = d.backing.Close()
	return nil
}

// discard is called with mu held.
func (c *pageCache) discard() DropStats {
	return c.powerCut(nil, CutOptions{}, nil)
}

// discardWith discards every dirty entry and closes its backing descriptor.
// When nlink is non-nil, unreachable inodes (nlink == 0) are dropped without
// inflating DropStats (for example when async FUSE_RELEASE has not run yet).
// Caller must hold c.mu.
func (c *pageCache) discardWith(nlink func(*os.File) (uint64, error)) DropStats {
	return c.powerCut(nlink, CutOptions{}, nil)
}

// powerCut drops unsynced mutations. When opts.TornWrites is set, each
// reachable dirty file that is not in skip and that spans at least two
// sectors keeps a proper prefix of those sectors. skip is the set of inodes
// whose remaining visible links will be removed by directory rollback.
// Caller must hold c.mu.
func (c *pageCache) powerCut(nlink func(*os.File) (uint64, error), opts CutOptions, skip map[fileID]bool) DropStats {
	var stats DropStats
	sector := opts.SectorSize
	if sector <= 0 {
		sector = 4096
	}
	var rng *rand.Rand
	if opts.TornWrites {
		seed := opts.Seed
		if seed == 0 {
			seed = 1
		}
		rng = rand.New(rand.NewSource(seed))
	}
	ids := make([]fileID, 0, len(c.dirty))
	for id := range c.dirty {
		ids = append(ids, id)
	}
	sort.Slice(ids, func(i, j int) bool {
		return c.dirty[ids[i]].order < c.dirty[ids[j]].order
	})
	for _, id := range ids {
		d := c.dirty[id]
		reachable := true
		if nlink != nil {
			if n, err := nlink(d.backing); err == nil && n == 0 {
				reachable = false
			}
		}
		if reachable && opts.TornWrites && !skip[id] {
			kept, dropped, err := d.flushPrefix(sector, rng)
			if err != nil {
				stats.Err = errors.Join(stats.Err, err)
				if kept > 0 {
					var total int64
					for _, r := range d.ranges {
						total += int64(len(r.data))
					}
					stats.TornFiles++
					stats.TornBytes += kept
					stats.Files++
					stats.Bytes += total - kept
					_ = d.backing.Close()
					continue
				}
			} else if kept > 0 && dropped > 0 {
				stats.TornFiles++
				stats.TornBytes += kept
				stats.Files++
				stats.Bytes += dropped
				_ = d.backing.Close()
				continue
			}
		}
		if reachable {
			stats.Files++
			for _, r := range d.ranges {
				stats.Bytes += int64(len(r.data))
			}
		}
		_ = d.backing.Close()
	}
	c.dirty = nil
	c.generation++
	stats.FencedOps = c.fencedSinceCut.Swap(0)
	return stats
}

// flushPrefix writes the dirty bytes in a proper prefix of occupied sectors.
// A file that occupies fewer than two sectors is left untouched (kept == 0)
// and does not draw from rng.
func (d *dirtyFile) flushPrefix(sector int, rng *rand.Rand) (kept, dropped int64, err error) {
	sectors := occupiedSectors(d, sector)
	if len(sectors) < 2 || rng == nil {
		return 0, 0, nil
	}
	k := 1 + rng.Intn(len(sectors)-1)
	limit := sectors[k-1]
	step := int64(sector)
	writeAt := d.writeAt
	if writeAt == nil {
		writeAt = d.backing.WriteAt
	}
	for _, r := range d.ranges {
		for off := r.off; off < r.end(); {
			seg := off / step
			next := (seg + 1) * step
			if next > r.end() {
				next = r.end()
			}
			chunk := r.data[off-r.off : next-r.off]
			if seg <= limit {
				n, err := writeAt(chunk, off)
				if n > 0 {
					kept += int64(n)
				}
				if err != nil {
					return kept, dropped, err
				}
			} else {
				dropped += int64(len(chunk))
			}
			off = next
		}
	}
	return kept, dropped, nil
}

func occupiedSectors(d *dirtyFile, sector int) []int64 {
	if sector <= 0 {
		return nil
	}
	step := int64(sector)
	seen := make(map[int64]struct{})
	var ids []int64
	for _, r := range d.ranges {
		if len(r.data) == 0 {
			continue
		}
		first := r.off / step
		last := (r.end() - 1) / step
		for s := first; s <= last; s++ {
			if _, ok := seen[s]; ok {
				continue
			}
			seen[s] = struct{}{}
			ids = append(ids, s)
		}
	}
	slices.Sort(ids)
	return ids
}

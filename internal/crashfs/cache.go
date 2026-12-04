// Package crashfs simulates the loss of unsynced file data on power failure.
package crashfs

import (
	"errors"
	"io"
	"os"
	"slices"
	"sort"
	"sync"
	"time"
)

// ErrPowerCutUnsupported identifies hosts without the prerequisites for crashfs.
var ErrPowerCutUnsupported = errors.New("crashfs power cuts unsupported")

// DropStats counts the files with pending mutations and the distinct bytes
// buffered in their dirty ranges. Size-only changes count as files.
type DropStats struct {
	Files  int
	Bytes  int64
	DirOps int
	Err    error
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
	size    int64
	baseEnd int64 // durable bytes beyond this offset were truncated in memory
	mtime   time.Time
	ranges  []dirtyRange
	backing *os.File // an owned writable descriptor pins the inode while dirty
}

// Hold mu for each operation, including backing I/O. Drop advances the
// generation so queued mutations from pre-cut handles cannot resurrect data.
type pageCache struct {
	mu         sync.Mutex
	generation uint64
	dirty      map[fileID]*dirtyFile
	openCount  map[fileID]int
	hidden     map[fileID]uint64
	frozen     bool
	closed     bool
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
	d := &dirtyFile{size: size, baseEnd: size, backing: f}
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
	return c.discardWith(nil)
}

// discardWith discards every dirty entry and closes its backing descriptor.
// When nlink is non-nil, unreachable inodes (nlink == 0) are dropped without
// inflating DropStats (for example when async FUSE_RELEASE has not run yet).
// Caller must hold c.mu.
func (c *pageCache) discardWith(nlink func(*os.File) (uint64, error)) DropStats {
	var stats DropStats
	for _, d := range c.dirty {
		reachable := true
		if nlink != nil {
			if n, err := nlink(d.backing); err == nil && n == 0 {
				reachable = false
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
	return stats
}

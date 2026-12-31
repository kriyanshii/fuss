package s3worker

import (
	"bufio"
	"math/rand"
	"os"
	"strings"
	"sync"
	"time"
)

// EndpointRotator picks a live endpoint from a static list or a node file.
type EndpointRotator struct {
	mu           sync.RWMutex
	fallback     []string
	active       []string
	nodeFile     string
	lastModTime  time.Time
	lastSize     int64
	lastStatTime time.Time
	statInterval time.Duration
}

// NewEndpointRotator builds a rotator. nodeFile may be empty.
func NewEndpointRotator(staticEndpoints []string, nodeFile string) *EndpointRotator {
	clean := dedupeTrim(staticEndpoints)
	r := &EndpointRotator{
		fallback:     clean,
		active:       clean,
		nodeFile:     strings.TrimSpace(nodeFile),
		statInterval: 250 * time.Millisecond,
	}
	if r.nodeFile != "" {
		r.reloadIfChanged()
	}
	return r
}

// Pick selects an endpoint using the caller's seeded PRNG.
func (r *EndpointRotator) Pick(rng *rand.Rand) string {
	if r.nodeFile != "" {
		r.reloadIfChanged()
	}
	r.mu.RLock()
	list := r.active
	if len(list) == 0 {
		list = r.fallback
	}
	if len(list) == 0 {
		r.mu.RUnlock()
		return ""
	}
	idx := rng.Intn(len(list))
	ep := list[idx]
	r.mu.RUnlock()
	return ep
}

// Snapshot returns a copy of all currently known endpoints.
func (r *EndpointRotator) Snapshot() []string {
	if r.nodeFile != "" {
		r.reloadIfChanged()
	}
	r.mu.RLock()
	defer r.mu.RUnlock()
	src := r.active
	if len(src) == 0 {
		src = r.fallback
	}
	out := make([]string, len(src))
	copy(out, src)
	return out
}

func (r *EndpointRotator) reloadIfChanged() {
	now := time.Now()
	r.mu.RLock()
	tooSoon := !r.lastStatTime.IsZero() && now.Sub(r.lastStatTime) < r.statInterval
	r.mu.RUnlock()
	if tooSoon {
		return
	}

	info, err := os.Stat(r.nodeFile)
	if err != nil {
		return
	}

	r.mu.Lock()
	defer r.mu.Unlock()
	r.lastStatTime = now
	if info.ModTime().Equal(r.lastModTime) && info.Size() == r.lastSize {
		return
	}

	parsed, err := readEndpointsFile(r.nodeFile)
	if err != nil || len(parsed) == 0 {
		return
	}
	r.active = parsed
	r.lastModTime = info.ModTime()
	r.lastSize = info.Size()
}

func readEndpointsFile(path string) ([]string, error) {
	f, err := os.Open(path)
	if err != nil {
		return nil, err
	}
	defer f.Close()

	var raw []string
	sc := bufio.NewScanner(f)
	for sc.Scan() {
		line := strings.TrimSpace(sc.Text())
		if line == "" || strings.HasPrefix(line, "#") {
			continue
		}
		if _, after, hasEq := strings.Cut(line, "="); hasEq && strings.HasPrefix(strings.TrimSpace(after), "http") {
			line = strings.TrimSpace(after)
		}
		raw = append(raw, line)
	}
	if err := sc.Err(); err != nil {
		return nil, err
	}
	return dedupeTrim(raw), nil
}

func dedupeTrim(in []string) []string {
	seen := make(map[string]struct{}, len(in))
	out := make([]string, 0, len(in))
	for _, s := range in {
		trimmed := strings.TrimRight(strings.TrimSpace(s), "/")
		if trimmed == "" {
			continue
		}
		if _, ok := seen[trimmed]; ok {
			continue
		}
		seen[trimmed] = struct{}{}
		out = append(out, trimmed)
	}
	return out
}

package s3worker

import (
	"math/rand"
	"sync"

	"github.com/kriyanshii/fuss/internal/s3client"
)

type keyETagState struct {
	latest   string
	previous string
}

// ETagTracker caches the latest and previous ETag per key.
type ETagTracker struct {
	mu    sync.RWMutex
	byKey map[string]keyETagState
}

// NewETagTracker returns an empty tracker.
func NewETagTracker() *ETagTracker {
	return &ETagTracker{byKey: make(map[string]keyETagState)}
}

// Observe updates the per-key ETag cache from a completed S3 operation.
func (t *ETagTracker) Observe(in s3client.OpInput, out s3client.OpOutput, expectedWriteETag string) {
	if in.Key == "" {
		return
	}
	t.mu.Lock()
	defer t.mu.Unlock()
	cur := t.byKey[in.Key]

	switch in.Kind {
	case s3client.OpPut, s3client.OpPutIfAbsent, s3client.OpPutIfMatch:
		if out.Class != s3client.OutcomeOK {
			return
		}
		etag := out.ETag
		if etag == "" {
			etag = expectedWriteETag
		}
		if etag != "" && etag != cur.latest {
			if cur.latest != "" {
				cur.previous = cur.latest
			}
			cur.latest = etag
		}
		t.byKey[in.Key] = cur
	case s3client.OpGet:
		if out.Class == s3client.OutcomeOK && out.ETag != "" {
			if out.ETag != cur.latest {
				if cur.latest != "" {
					cur.previous = cur.latest
				}
				cur.latest = out.ETag
			}
			t.byKey[in.Key] = cur
		} else if out.Class == s3client.OutcomeNotFound {
			if cur.latest != "" {
				cur.previous = cur.latest
				cur.latest = ""
				t.byKey[in.Key] = cur
			}
		}
	case s3client.OpDelete:
		if out.Class == s3client.OutcomeOK && cur.latest != "" {
			cur.previous = cur.latest
			cur.latest = ""
			t.byKey[in.Key] = cur
		}
	}
}

// SelectForPutIfMatch picks an ETag candidate for OpPutIfMatch.
func (t *ETagTracker) SelectForPutIfMatch(key string, rng *rand.Rand, stalePercent int) (string, bool) {
	t.mu.RLock()
	cur, ok := t.byKey[key]
	t.mu.RUnlock()
	if !ok {
		return "", false
	}
	wantStale := stalePercent > 0 && rng.Intn(100) < stalePercent
	if wantStale && cur.previous != "" {
		return cur.previous, true
	}
	if cur.latest != "" {
		return cur.latest, true
	}
	if cur.previous != "" {
		return cur.previous, true
	}
	return "", false
}

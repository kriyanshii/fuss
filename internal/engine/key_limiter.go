package engine

import (
	"context"
	"strconv"
	"sync"
)

// keyLimiter bounds concurrent in-flight operations per key while allowing
// operations on distinct keys to run in parallel. A nil limiter or limit <= 0
// acts as a no-op.
type keyLimiter struct {
	limit int
	mu    sync.Mutex
	sems  map[string]chan struct{}
}

func newKeyLimiter(limit int) *keyLimiter {
	if limit <= 0 {
		return nil
	}
	return &keyLimiter{
		limit: limit,
		sems:  make(map[string]chan struct{}),
	}
}

func (l *keyLimiter) sem(key string) chan struct{} {
	l.mu.Lock()
	defer l.mu.Unlock()
	ch, ok := l.sems[key]
	if !ok {
		ch = make(chan struct{}, l.limit)
		l.sems[key] = ch
	}
	return ch
}

// TryAcquire attempts to reserve an in-flight slot for key without blocking.
func (l *keyLimiter) TryAcquire(key string) (release func(), ok bool) {
	if l == nil || l.limit <= 0 {
		return func() {}, true
	}
	ch := l.sem(key)
	select {
	case ch <- struct{}{}:
		var once sync.Once
		return func() { once.Do(func() { <-ch }) }, true
	default:
		return nil, false
	}
}

// Acquire reserves an in-flight slot for key, waiting until a slot opens or
// ctx is cancelled.
func (l *keyLimiter) Acquire(ctx context.Context, key string) (release func(), ok bool) {
	if l == nil || l.limit <= 0 {
		return func() {}, true
	}
	if ctx == nil {
		ctx = context.Background()
	}
	ch := l.sem(key)
	select {
	case ch <- struct{}{}:
		var once sync.Once
		return func() { once.Do(func() { <-ch }) }, true
	case <-ctx.Done():
		return nil, false
	}
}

func kvKeyNames(n int) []string {
	keys := make([]string, n)
	for i := 0; i < n; i++ {
		keys[i] = "k" + strconv.Itoa(i)
	}
	return keys
}

func acquireHotKey(ctx context.Context, limiter *keyLimiter, keys []string, start int) (key string, release func(), ok bool) {
	if len(keys) == 0 {
		return "", nil, false
	}
	if start < 0 || start >= len(keys) {
		start = 0
	}
	if limiter == nil {
		return keys[start], func() {}, true
	}
	for i := 0; i < len(keys); i++ {
		k := keys[(start+i)%len(keys)]
		if rel, acquired := limiter.TryAcquire(k); acquired {
			return k, rel, true
		}
	}
	k := keys[start]
	rel, acquired := limiter.Acquire(ctx, k)
	return k, rel, acquired
}

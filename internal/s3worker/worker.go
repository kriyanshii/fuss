package s3worker

import (
	"context"
	"fmt"
	"math/rand"
	"sort"
	"sync"
	"time"

	"github.com/kriyanshii/fuss/history"
	"github.com/kriyanshii/fuss/internal/s3client"
)

const seedMixConstant int64 = -7046029254386353131 // 0x9e3779b97f4a7c15

// Runner executes the concurrent seeded S3 workload.
type Runner struct {
	cfg      Config
	client   *s3client.Client
	rotator  *EndpointRotator
	etags    *ETagTracker
	recorder *Recorder
	keys     []string
}

// NewRunner builds a runner. log may be nil for unit tests.
func NewRunner(cfg Config, log *history.Log) (*Runner, error) {
	norm, err := cfg.normalized()
	if err != nil {
		return nil, err
	}
	cli, err := s3client.NewClient(norm.Client)
	if err != nil {
		return nil, err
	}
	keys := make([]string, norm.KeyCount)
	for i := 0; i < norm.KeyCount; i++ {
		keys[i] = fmt.Sprintf("%sk%d", norm.KeyPrefix, i)
	}
	return &Runner{
		cfg:      norm,
		client:   cli,
		rotator:  NewEndpointRotator(norm.Endpoints, norm.NodeFile),
		etags:    NewETagTracker(),
		recorder: NewRecorder(log),
		keys:     keys,
	}, nil
}

// Recorder returns the live recorder.
func (r *Runner) Recorder() *Recorder {
	return r.recorder
}

// Inflight returns the number of S3 requests currently in flight.
func (r *Runner) Inflight() int64 {
	if r == nil || r.recorder == nil {
		return 0
	}
	return r.recorder.Inflight()
}

// Close releases idle client sockets.
func (r *Runner) Close() {
	r.client.CloseIdleConnections()
}

// Bootstrap creates the test bucket on the first reachable endpoint.
func (r *Runner) Bootstrap(ctx context.Context) error {
	endpoints := r.rotator.Snapshot()
	if len(endpoints) == 0 {
		return fmt.Errorf("s3worker: no endpoints available for bucket bootstrap")
	}
	var lastErr error
	for _, ep := range endpoints {
		if err := r.client.EnsureBucket(ctx, ep); err == nil {
			return nil
		} else {
			lastErr = err
		}
	}
	return fmt.Errorf("s3worker: failed to ensure bucket on %d endpoints: %w", len(endpoints), lastErr)
}

// Run executes the concurrent seeded workload until ctx is cancelled.
func (r *Runner) Run(ctx context.Context) {
	var wg sync.WaitGroup
	for clientID := 0; clientID < r.cfg.Concurrency; clientID++ {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			r.workerLoop(ctx, id)
		}(clientID)
	}
	wg.Wait()
}

func (r *Runner) workerLoop(ctx context.Context, clientID int) {
	workerSeed := r.cfg.Seed ^ (int64(clientID+1) * seedMixConstant)
	rng := rand.New(rand.NewSource(workerSeed))
	seq := 0
	for {
		if ctx.Err() != nil {
			return
		}
		seq++
		in, expectedETag := r.nextOp(rng, clientID, seq)
		endpoint := r.rotator.Pick(rng)
		if endpoint == "" {
			if !sleepContext(ctx, 25*time.Millisecond) {
				return
			}
			continue
		}
		if ctx.Err() != nil {
			return
		}
		opIdx, callNs := r.recorder.BeginInvoke()
		out := r.client.Execute(ctx, endpoint, in)
		r.recorder.EndInvoke(clientID, opIdx, callNs, in, out, expectedETag)
		r.etags.Observe(in, out, expectedETag)
		if r.cfg.OpInterval > 0 {
			jitter := time.Duration(rng.Int63n(int64(r.cfg.OpInterval/2 + 1)))
			if !sleepContext(ctx, r.cfg.OpInterval+jitter) {
				return
			}
		}
	}
}

func (r *Runner) nextOp(rng *rand.Rand, clientID, seq int) (s3client.OpInput, string) {
	kind := r.drawOpKind(rng)
	key := r.keys[rng.Intn(len(r.keys))]
	switch kind {
	case s3client.OpGet:
		return s3client.OpInput{Kind: s3client.OpGet, Key: key}, ""
	case s3client.OpDelete:
		return s3client.OpInput{Kind: s3client.OpDelete, Key: key}, ""
	case s3client.OpListV2:
		return s3client.OpInput{Kind: s3client.OpListV2, Prefix: r.cfg.KeyPrefix}, ""
	case s3client.OpPutIfMatch:
		matchETag, ok := r.etags.SelectForPutIfMatch(key, rng, r.cfg.StaleETagPercent)
		token := fmt.Sprintf("c%d-s%d", clientID, seq)
		expectedWriteETag := r.precomputeSinglePartETag(token)
		if !ok {
			return s3client.OpInput{Kind: s3client.OpPutIfAbsent, Key: key, ValueToken: token}, expectedWriteETag
		}
		return s3client.OpInput{Kind: s3client.OpPutIfMatch, Key: key, ValueToken: token, ExpectedETag: matchETag}, expectedWriteETag
	case s3client.OpPutIfAbsent:
		token := fmt.Sprintf("c%d-s%d", clientID, seq)
		return s3client.OpInput{Kind: s3client.OpPutIfAbsent, Key: key, ValueToken: token}, r.precomputeSinglePartETag(token)
	default:
		token := fmt.Sprintf("c%d-s%d", clientID, seq)
		return s3client.OpInput{Kind: s3client.OpPut, Key: key, ValueToken: token}, r.precomputeSinglePartETag(token)
	}
}

func (r *Runner) drawOpKind(rng *rand.Rand) s3client.OpKind {
	w := r.cfg.Weights
	roll := rng.Intn(w.total())
	if roll < w.Get {
		return s3client.OpGet
	}
	roll -= w.Get
	if roll < w.Put {
		return s3client.OpPut
	}
	roll -= w.Put
	if roll < w.PutIfAbsent {
		return s3client.OpPutIfAbsent
	}
	roll -= w.PutIfAbsent
	if roll < w.PutIfMatch {
		return s3client.OpPutIfMatch
	}
	roll -= w.PutIfMatch
	if roll < w.Delete {
		return s3client.OpDelete
	}
	roll -= w.Delete
	if roll < w.ListV2 {
		return s3client.OpListV2
	}
	return s3client.OpPut
}

func (r *Runner) precomputeSinglePartETag(token string) string {
	enc, err := s3client.EncodePayload(token, r.cfg.Client.PayloadBytes)
	if err != nil {
		return ""
	}
	return enc.MD5Hex
}

// RunDurabilitySweep runs one deterministic GET pass over every key plus a
// final ListObjectsV2 after faults heal.
func (r *Runner) RunDurabilitySweep(ctx context.Context) error {
	endpoints := r.rotator.Snapshot()
	if len(endpoints) == 0 {
		return fmt.Errorf("s3worker: no endpoints available for durability sweep")
	}
	sweepClientID := r.cfg.Concurrency
	sortedKeys := append([]string(nil), r.keys...)
	sort.Strings(sortedKeys)
	for i, key := range sortedKeys {
		if ctx.Err() != nil {
			return ctx.Err()
		}
		ep := endpoints[i%len(endpoints)]
		in := s3client.OpInput{Kind: s3client.OpGet, Key: key}
		if ctx.Err() != nil {
			return ctx.Err()
		}
		opIdx, callNs := r.recorder.BeginInvoke()
		out := r.client.Execute(ctx, ep, in)
		r.recorder.EndInvoke(sweepClientID, opIdx, callNs, in, out, "")
	}
	if r.cfg.EnableListCheck && ctx.Err() == nil {
		ep := endpoints[0]
		in := s3client.OpInput{Kind: s3client.OpListV2, Prefix: r.cfg.KeyPrefix}
		if ctx.Err() != nil {
			return ctx.Err()
		}
		opIdx, callNs := r.recorder.BeginInvoke()
		out := r.client.Execute(ctx, ep, in)
		r.recorder.EndInvoke(sweepClientID, opIdx, callNs, in, out, "")
	}
	return nil
}

func sleepContext(ctx context.Context, d time.Duration) bool {
	t := time.NewTimer(d)
	defer t.Stop()
	select {
	case <-ctx.Done():
		return false
	case <-t.C:
		return true
	}
}

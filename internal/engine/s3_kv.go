package engine

import (
	"context"
	"fmt"
	"math/rand"
	"strings"
	"sync"
	"time"

	"github.com/kriyanshii/fuss/history"
	"github.com/kriyanshii/fuss/internal/s3client"
	"github.com/kriyanshii/fuss/internal/s3worker"
)

func (y *YAMLAdapter) startS3Workload(t *BaseTrial, rt *topologyRuntime, rng *rand.Rand, origin time.Time, targets []string) (func(), error) {
	if rng == nil {
		return nil, fmt.Errorf("workload: trial rng is missing")
	}
	spec := y.cfg.Workload
	base := y.workloadVars(t, rt)
	if len(targets) == 0 {
		targets = splitTargets(expandWorkload(spec.Targets, base))
	}
	if len(targets) == 0 {
		return nil, fmt.Errorf("workload: no targets from %q", spec.Targets)
	}
	endpoints := make([]string, 0, len(targets))
	for _, target := range targets {
		target = strings.TrimSpace(target)
		if target == "" {
			continue
		}
		if !strings.Contains(target, "://") {
			target = "http://" + target
		}
		endpoints = append(endpoints, target)
	}
	if len(endpoints) == 0 {
		return nil, fmt.Errorf("workload: no s3 endpoints from %q", spec.Targets)
	}

	keyCount := spec.S3.KeyCount
	if keyCount <= 0 {
		keyCount = 6
	}
	cfg := s3worker.Config{
		Client: s3client.Config{
			Bucket:         spec.S3.Bucket,
			Region:         spec.S3.Region,
			AccessKey:      spec.S3.AccessKey,
			SecretKey:      spec.S3.SecretKey,
			RequestTimeout: spec.timeout,
			PayloadBytes:   spec.S3.PayloadBytes,
		},
		Endpoints:         endpoints,
		NodeFile:          spec.S3.NodeFile,
		KeyPrefix:         spec.S3.KeyPrefix,
		KeyCount:          keyCount,
		Concurrency:       spec.Workers,
		Seed:              rng.Int63(),
		EnableConditional: spec.S3.EnableConditional,
		EnableListCheck:   spec.S3.EnableListCheck,
		StaleETagPercent:  spec.S3.StaleETagPercent,
		Weights: s3worker.OpWeights{
			Get:         spec.S3.Weights.Get,
			Put:         spec.S3.Weights.Put,
			PutIfAbsent: spec.S3.Weights.PutIfAbsent,
			PutIfMatch:  spec.S3.Weights.PutIfMatch,
			Delete:      spec.S3.Weights.Delete,
			ListV2:      spec.S3.Weights.ListV2,
		},
	}
	if spec.Rate > 0 {
		cfg.OpInterval = time.Duration(float64(time.Second) / spec.Rate)
	}

	log := history.NewLog(origin)
	runner, err := s3worker.NewRunner(cfg, log)
	if err != nil {
		return nil, fmt.Errorf("workload: %w", err)
	}
	bootCtx, bootCancel := context.WithTimeout(t.Context(), 20*time.Second)
	err = runner.Bootstrap(bootCtx)
	bootCancel()
	if err != nil {
		runner.Close()
		return nil, fmt.Errorf("workload: s3 bootstrap: %w", err)
	}

	t.Data()["history"] = log
	t.Data()["workload_targets"] = targets
	t.Data()["s3_runner"] = runner
	t.Data()["s3_inflight"] = runner.Inflight

	ctx, cancel := context.WithCancel(t.Context())
	var wg sync.WaitGroup
	wg.Add(1)
	go func() {
		defer wg.Done()
		runner.Run(ctx)
	}()

	var once sync.Once
	stop := func() {
		once.Do(func() {
			cancel()
			wg.Wait()
			sweepCtx, sweepCancel := context.WithTimeout(context.Background(), s3SweepTimeout(keyCount, spec.timeout))
			if err := runner.RunDurabilitySweep(sweepCtx); err != nil {
				t.Data()["s3_sweep_error"] = err.Error()
			}
			sweepCancel()
			runner.Close()
			time.Sleep(workloadSettle)
		})
	}
	return stop, nil
}

func s3SweepTimeout(keyCount int, reqTimeout time.Duration) time.Duration {
	if reqTimeout <= 0 {
		reqTimeout = 3 * time.Second
	}
	if keyCount < 0 {
		keyCount = 0
	}
	d := time.Duration(keyCount+1) * reqTimeout
	if d < 15*time.Second {
		return 15 * time.Second
	}
	if d > 60*time.Second {
		return 60 * time.Second
	}
	return d
}

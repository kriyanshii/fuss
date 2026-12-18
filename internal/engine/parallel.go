package engine

import (
	"context"
	"os"
	"os/signal"
	"sync"
	"syscall"
	"time"
)

func withTrialSignals(run func(context.Context) int) int {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	signals := make(chan os.Signal, 1)
	signal.Notify(signals, os.Interrupt, syscall.SIGTERM)
	defer signal.Stop(signals)
	var code int
	done := make(chan struct{})
	go func() {
		defer close(done)
		select {
		case sig := <-signals:
			code = 128 + int(sig.(syscall.Signal))
			cancel()
		case <-ctx.Done():
		}
	}()
	result := run(ctx)
	cancel()
	<-done
	if code != 0 {
		return code
	}
	return result
}

func waitTrial(ctx context.Context, d time.Duration) bool {
	if d <= 0 {
		return ctx.Err() == nil
	}
	timer := time.NewTimer(d)
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return false
	case <-timer.C:
		return ctx.Err() == nil
	}
}

type trialCompletion struct {
	result *adapterTrialResult
	err    error
}

// Trials can finish in any order. Only the caller reports results, walking
// the slots in seed order. On an early return, drain unreported directories
// after every worker has finished its teardown.
func runTrials(ctx context.Context, adapter Adapter, bin string, seed int64, n, jobs int, doKill bool, report func(int64, *adapterTrialResult) error) error {
	ctx, cancel := context.WithCancel(ctx)
	var workers sync.WaitGroup
	jobs = min(jobs, n)
	slots := make([]chan trialCompletion, jobs)
	queue := make(chan int, jobs)
	for i := range slots {
		slots[i] = make(chan trialCompletion, 1)
	}
	defer func() {
		cancel()
		workers.Wait()
		for _, slot := range slots {
			select {
			case run := <-slot:
				if run.result != nil && !run.result.unmountFailed {
					_ = os.RemoveAll(run.result.dir)
				}
			default:
			}
		}
	}()

	// Explicit port assignments retain their configured values. Trials that
	// need the same address take turns, even if their seeds are far apart.
	var portLocks sync.Map
	y, _ := adapter.(*YAMLAdapter)
	for range jobs {
		workers.Go(func() {
			for {
				var i int
				select {
				case <-ctx.Done():
					return
				case i = <-queue:
				}
				s := seed + int64(i)
				var completion trialCompletion
				if key, fixed := trialPortLock(y, s); fixed {
					lock, _ := portLocks.LoadOrStore(key, make(chan struct{}, 1))
					token := lock.(chan struct{})
					select {
					case token <- struct{}{}:
						completion.result, completion.err = runAdapterTrialContext(ctx, adapter, s, bin, doKill)
						<-token
					case <-ctx.Done():
						return
					}
				} else {
					completion.result, completion.err = runAdapterTrialContext(ctx, adapter, s, bin, doKill)
				}
				slots[i%jobs] <- completion
				if completion.err != nil {
					return
				}
			}
		})
	}
	for i := range jobs {
		queue <- i
	}
	for i := range n {
		select {
		case <-ctx.Done():
			return ctx.Err()
		case run := <-slots[i%jobs]:
			if run.err != nil {
				return run.err
			}
			if next := i + jobs; next < n {
				queue <- next
			}
			if err := report(seed+int64(i), run.result); err != nil {
				if !run.result.unmountFailed {
					_ = os.RemoveAll(run.result.dir)
				}
				return err
			}
		}
	}
	return ctx.Err()
}

func trialPortLock(y *YAMLAdapter, seed int64) (int64, bool) {
	if y == nil {
		return 0, false
	}
	topo := y.cfg.Topology
	if topo.Nodes == 0 {
		mod := y.cfg.PortMod
		if mod <= 0 {
			mod = 500
		}
		return seed % int64(mod), true
	}
	return 0, topo.Ports.Base != 0 || (topo.hasClientPorts() && topo.Ports.clientBase() > 0)
}

package engine

import (
	"context"
	"fmt"
	"math/rand"
	"strings"
	"time"

	"github.com/kriyanshii/fuss/internal/crashfs"
)

type slowDiskMount interface {
	SlowDisks() *crashfs.SlowDiskController
}

func requireDirectIOForReadOps(path string, cfg *yamlTarget, ops []string, action string) error {
	for _, op := range ops {
		if strings.TrimSpace(op) != "read" {
			continue
		}
		mode, err := crashfs.ParseIOMode(cfg.Topology.CrashFSIOMode)
		if err != nil {
			return fmt.Errorf("target-config %s: topology.crash_fs_io_mode: %w", path, err)
		}
		if mode != crashfs.IOModeDirect {
			return fmt.Errorf("target-config %s: %s.ops read requires topology.crash_fs_io_mode: direct; write_through serves hot reads from kernel page cache and bypasses FUSE Read", path, action)
		}
	}
	return nil
}

func validateSlowDiskAction(path string, cfg *yamlTarget, a *yamlNemesisAction) error {
	if a.latency <= 0 {
		return fmt.Errorf("target-config %s: slow_disk.latency must be > 0", path)
	}
	if strings.TrimSpace(a.Jitter) != "" && a.jitter < 0 {
		return fmt.Errorf("target-config %s: slow_disk.jitter must be >= 0", path)
	}
	if a.Ops == nil {
		a.Ops = []string{"write", "fsync"}
	}
	if len(a.Ops) == 0 {
		return fmt.Errorf("target-config %s: slow_disk.ops must be a non-empty subset of read,write,fsync", path)
	}
	seen := map[string]bool{}
	for _, op := range a.Ops {
		op = strings.TrimSpace(op)
		switch op {
		case "read", "write", "fsync":
		default:
			return fmt.Errorf("target-config %s: slow_disk.ops %q is not supported (read, write, or fsync)", path, op)
		}
		if seen[op] {
			return fmt.Errorf("target-config %s: slow_disk.ops contains duplicate %q", path, op)
		}
		seen[op] = true
	}
	if err := requireDirectIOForReadOps(path, cfg, a.Ops, "slow_disk"); err != nil {
		return err
	}
	if strings.TrimSpace(a.Duration) == "" {
		return fmt.Errorf("target-config %s: slow_disk.duration is required", path)
	}
	d, err := time.ParseDuration(a.Duration)
	if err != nil {
		return fmt.Errorf("target-config %s: slow_disk.duration %q: %w", path, a.Duration, err)
	}
	if d <= 0 {
		return fmt.Errorf("target-config %s: slow_disk.duration must be > 0", path)
	}
	a.slowDiskFor = d
	if err := validateDiskErrorGlob(a.Glob); err != nil {
		return fmt.Errorf("target-config %s: %w", path, err)
	}
	return nil
}

func slowDiskRule(a yamlNemesisAction) crashfs.SlowDiskRule {
	rule := crashfs.SlowDiskRule{
		Latency: a.latency,
		Jitter:  a.jitter,
		Glob:    strings.TrimSpace(a.Glob),
	}
	ops := a.Ops
	if len(ops) == 0 {
		ops = []string{"write", "fsync"}
	}
	for _, op := range ops {
		switch strings.TrimSpace(op) {
		case "read":
			rule.OnRead = true
		case "write":
			rule.OnWrite = true
		case "fsync":
			rule.OnFsync = true
		}
	}
	return rule
}

func (rt *topologyRuntime) slowDiskController(idx int) *crashfs.SlowDiskController {
	if rt == nil || idx < 0 || idx >= len(rt.crashMounts) || rt.crashMounts[idx] == nil {
		return nil
	}
	mount, ok := rt.crashMounts[idx].(slowDiskMount)
	if !ok {
		return nil
	}
	return mount.SlowDisks()
}

func (y *YAMLAdapter) runSlowDisk(t *BaseTrial, rt *topologyRuntime, idx int, action yamlNemesisAction, origin time.Time) string {
	if y.cfg.Topology.isSidecar(idx) {
		return "error=slow_disk cannot target sidecar"
	}
	ctrl := rt.slowDiskController(idx)
	if ctrl == nil {
		return "error=no crashfs mount"
	}
	rule := slowDiskRule(action)

	ctx := context.Background()
	if t != nil && t.Context() != nil {
		ctx = t.Context()
	}
	holdCtx, cancel := context.WithCancel(ctx)
	duration := action.slowDiskFor
	if duration <= 0 {
		duration = 1 * time.Millisecond
	}

	for {
		rt.mu.Lock()
		var wait <-chan struct{}
		var oldGen uint64
		haveOld := false
		for i := range rt.slowDisks {
			if rt.slowDisks[i].idx != idx {
				continue
			}
			if rt.slowDisks[i].finishing {
				wait = rt.slowDisks[i].done
			} else {
				haveOld = true
				oldGen = rt.slowDisks[i].gen
			}
			break
		}
		rt.mu.Unlock()
		if wait != nil {
			<-wait
			continue
		}
		if haveOld {
			y.finishSlowDisk(rt, idx, oldGen, origin)
			continue
		}
		break
	}

	seed := int64(1)
	if t != nil {
		seed = t.Seed()
	}
	ctrl.SetRand(rand.New(rand.NewSource(seed ^ int64(idx+1)*0x5851f42d4c957f2d)))

	rt.mu.Lock()
	gen := ctrl.Activate(rule)
	state := activeSlowDisk{idx: idx, gen: gen, cancel: cancel, done: make(chan struct{})}
	rt.slowDisks = append(rt.slowDisks, state)
	timer := time.AfterFunc(duration, func() {
		y.finishSlowDisk(rt, idx, gen, origin)
	})
	for i := range rt.slowDisks {
		if rt.slowDisks[i].idx == idx && rt.slowDisks[i].gen == gen {
			rt.slowDisks[i].timer = timer
			break
		}
	}
	rt.mu.Unlock()

	go func() {
		<-holdCtx.Done()
		y.finishSlowDisk(rt, idx, gen, origin)
	}()

	ops := strings.Join(action.Ops, ",")
	if ops == "" {
		ops = "write,fsync"
	}
	return fmt.Sprintf("slow_disk_node=%d slow_disk_ops=%s slow_disk_glob=%s slow_disk_latency=%s slow_disk_jitter=%s slow_disk_duration=%s",
		idx, ops, strings.TrimSpace(action.Glob), action.latency, action.jitter, duration)
}

func (y *YAMLAdapter) finishSlowDisk(rt *topologyRuntime, idx int, gen uint64, origin time.Time) {
	if rt == nil {
		return
	}
	rt.mu.Lock()
	found := -1
	for i := range rt.slowDisks {
		if rt.slowDisks[i].idx == idx && rt.slowDisks[i].gen == gen {
			found = i
			break
		}
	}
	if found < 0 {
		rt.mu.Unlock()
		return
	}
	if rt.slowDisks[found].finishing {
		done := rt.slowDisks[found].done
		rt.mu.Unlock()
		if done != nil {
			<-done
		}
		return
	}
	rt.slowDisks[found].finishing = true
	if rt.slowDisks[found].timer != nil {
		rt.slowDisks[found].timer.Stop()
	}
	if rt.slowDisks[found].cancel != nil {
		rt.slowDisks[found].cancel()
	}
	done := rt.slowDisks[found].done
	rt.mu.Unlock()

	hits, delay := int64(0), int64(0)
	if ctrl := rt.slowDiskController(idx); ctrl != nil {
		if n, d, ok := ctrl.ClearGen(gen); ok {
			hits, delay = n, d
		}
	}
	if origin.IsZero() {
		origin = rt.nemesisOrigin
	}
	if origin.IsZero() {
		origin = time.Now()
	}
	rt.recordNemesis(origin, NemesisEvent{
		Action:  "slow_disk_clear",
		Targets: []string{rt.nodeID(idx)},
		Details: fmt.Sprintf("slow_disk_node=%d slow_disk_hits=%d total_delay_ms=%d", idx, hits, delay/int64(time.Millisecond)),
	})

	rt.mu.Lock()
	for i := range rt.slowDisks {
		if rt.slowDisks[i].idx == idx && rt.slowDisks[i].gen == gen {
			rt.slowDisks = append(rt.slowDisks[:i], rt.slowDisks[i+1:]...)
			break
		}
	}
	rt.mu.Unlock()
	if done != nil {
		close(done)
	}
}

func (y *YAMLAdapter) clearSlowDisks(rt *topologyRuntime) {
	if rt == nil {
		return
	}
	rt.mu.Lock()
	pending := append([]activeSlowDisk(nil), rt.slowDisks...)
	rt.mu.Unlock()
	origin := rt.nemesisOrigin
	for _, state := range pending {
		y.finishSlowDisk(rt, state.idx, state.gen, origin)
	}
}

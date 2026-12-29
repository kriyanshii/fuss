package engine

import (
	"context"
	"fmt"
	"strconv"
	"strings"
	"time"

	"github.com/kriyanshii/fuss/internal/crashfs"
)

type corruptReadMount interface {
	CorruptReads() *crashfs.CorruptReadController
}

func validateCorruptReadAction(path string, cfg *yamlTarget, a *yamlNemesisAction) error {
	if strings.TrimSpace(a.Duration) == "" {
		return fmt.Errorf("target-config %s: corrupt_read.duration is required", path)
	}
	d, err := time.ParseDuration(a.Duration)
	if err != nil {
		return fmt.Errorf("target-config %s: corrupt_read.duration %q: %w", path, a.Duration, err)
	}
	if d <= 0 {
		return fmt.Errorf("target-config %s: corrupt_read.duration must be > 0", path)
	}
	a.corruptReadFor = d

	bits := 1
	if a.Bits != nil {
		bits = *a.Bits
	}
	if bits < 1 || bits > 64 {
		return fmt.Errorf("target-config %s: corrupt_read.bits must be in 1..64", path)
	}
	a.corruptReadBits = bits

	prob := 1.0
	if a.Probability != nil {
		prob = *a.Probability
	}
	if prob <= 0 || prob > 1 {
		return fmt.Errorf("target-config %s: corrupt_read.probability must be in (0, 1]", path)
	}
	a.corruptReadProb = prob

	mode := strings.TrimSpace(a.Mode)
	if mode == "" {
		mode = "flip"
	}
	switch mode {
	case "flip", "zero":
		a.Mode = mode
	default:
		return fmt.Errorf("target-config %s: corrupt_read.mode %q is not supported (flip or zero)", path, a.Mode)
	}

	ioMode, err := crashfs.ParseIOMode(cfg.Topology.CrashFSIOMode)
	if err != nil {
		return fmt.Errorf("target-config %s: topology.crash_fs_io_mode: %w", path, err)
	}
	if ioMode != crashfs.IOModeDirect {
		return fmt.Errorf("target-config %s: corrupt_read requires topology.crash_fs_io_mode: direct; write_through serves hot reads from kernel page cache and bypasses FUSE Read", path)
	}
	if err := validateDiskErrorGlob(a.Glob); err != nil {
		return fmt.Errorf("target-config %s: %w", path, err)
	}
	return nil
}

func corruptReadConfig(a yamlNemesisAction) crashfs.CorruptReadConfig {
	bits := a.corruptReadBits
	if bits == 0 {
		bits = 1
	}
	prob := a.corruptReadProb
	if prob == 0 {
		prob = 1
	}
	mode := strings.TrimSpace(a.Mode)
	if mode == "" {
		mode = "flip"
	}
	return crashfs.CorruptReadConfig{
		Glob:        strings.TrimSpace(a.Glob),
		Bits:        bits,
		Probability: prob,
		Mode:        mode,
	}
}

func (rt *topologyRuntime) corruptReadController(idx int) *crashfs.CorruptReadController {
	if rt == nil || idx < 0 || idx >= len(rt.crashMounts) || rt.crashMounts[idx] == nil {
		return nil
	}
	mount, ok := rt.crashMounts[idx].(corruptReadMount)
	if !ok {
		return nil
	}
	return mount.CorruptReads()
}

func (y *YAMLAdapter) runCorruptRead(t *BaseTrial, rt *topologyRuntime, idx int, action yamlNemesisAction, origin time.Time) string {
	if y.cfg.Topology.isSidecar(idx) {
		return "error=corrupt_read cannot target sidecar"
	}
	guard := rt.ensureStorageGuard(y.replicaCount())
	if budget, exceed := guard.exceeds(idx); exceed {
		return fmt.Sprintf("corrupt_read refused: node %d would exceed minority budget %d", idx, budget)
	}
	ctrl := rt.corruptReadController(idx)
	if ctrl == nil {
		return "error=no crashfs mount"
	}
	cfg := corruptReadConfig(action)
	guard.Mark(idx)

	ctx := context.Background()
	if t != nil && t.Context() != nil {
		ctx = t.Context()
	}
	holdCtx, cancel := context.WithCancel(ctx)
	duration := action.corruptReadFor
	if duration <= 0 {
		duration = 1 * time.Millisecond
	}

	for {
		rt.mu.Lock()
		var wait <-chan struct{}
		var oldGen uint64
		haveOld := false
		for i := range rt.corruptReads {
			if rt.corruptReads[i].idx != idx {
				continue
			}
			if rt.corruptReads[i].finishing {
				wait = rt.corruptReads[i].done
			} else {
				haveOld = true
				oldGen = rt.corruptReads[i].gen
			}
			break
		}
		rt.mu.Unlock()
		if wait != nil {
			<-wait
			continue
		}
		if haveOld {
			y.finishCorruptRead(rt, idx, oldGen, origin)
			continue
		}
		break
	}

	seed := int64(1)
	if action.corruptReadSeedSet {
		seed = action.corruptReadSeed
	} else if t != nil {
		seed = t.Seed()
	}

	rt.mu.Lock()
	gen := ctrl.Gen() + 1
	ctrl.Activate(gen, seed, cfg)
	state := activeCorruptRead{idx: idx, gen: gen, cancel: cancel, done: make(chan struct{})}
	rt.corruptReads = append(rt.corruptReads, state)
	timer := time.AfterFunc(duration, func() {
		y.finishCorruptRead(rt, idx, gen, origin)
	})
	for i := range rt.corruptReads {
		if rt.corruptReads[i].idx == idx && rt.corruptReads[i].gen == gen {
			rt.corruptReads[i].timer = timer
			break
		}
	}
	rt.mu.Unlock()

	go func() {
		<-holdCtx.Done()
		y.finishCorruptRead(rt, idx, gen, origin)
	}()

	return fmt.Sprintf("corrupt_read_node=%d corrupt_read_glob=%s corrupt_read_bits=%d corrupt_read_probability=%s corrupt_read_mode=%s corrupt_read_seed=%d corrupt_read_duration=%s",
		idx, cfg.Glob, cfg.Bits, strconv.FormatFloat(cfg.Probability, 'g', -1, 64), cfg.Mode, seed, duration)
}

func (y *YAMLAdapter) finishCorruptRead(rt *topologyRuntime, idx int, gen uint64, origin time.Time) {
	if rt == nil {
		return
	}
	rt.mu.Lock()
	found := -1
	for i := range rt.corruptReads {
		if rt.corruptReads[i].idx == idx && rt.corruptReads[i].gen == gen {
			found = i
			break
		}
	}
	if found < 0 {
		rt.mu.Unlock()
		return
	}
	if rt.corruptReads[found].finishing {
		done := rt.corruptReads[found].done
		rt.mu.Unlock()
		if done != nil {
			<-done
		}
		return
	}
	rt.corruptReads[found].finishing = true
	if rt.corruptReads[found].timer != nil {
		rt.corruptReads[found].timer.Stop()
	}
	if rt.corruptReads[found].cancel != nil {
		rt.corruptReads[found].cancel()
	}
	done := rt.corruptReads[found].done
	rt.mu.Unlock()

	hits, flipped := int64(0), int64(0)
	if ctrl := rt.corruptReadController(idx); ctrl != nil {
		if n, b, ok := ctrl.ClearGen(gen); ok {
			hits, flipped = n, b
		}
	}
	if origin.IsZero() {
		origin = rt.nemesisOrigin
	}
	if origin.IsZero() {
		origin = time.Now()
	}
	rt.recordNemesis(origin, NemesisEvent{
		Action:  "corrupt_read_clear",
		Targets: []string{rt.nodeID(idx)},
		Details: fmt.Sprintf("corrupt_read_node=%d corrupt_read_hits=%d corrupt_read_bytes=%d", idx, hits, flipped),
	})

	rt.mu.Lock()
	for i := range rt.corruptReads {
		if rt.corruptReads[i].idx == idx && rt.corruptReads[i].gen == gen {
			rt.corruptReads = append(rt.corruptReads[:i], rt.corruptReads[i+1:]...)
			break
		}
	}
	rt.mu.Unlock()
	if done != nil {
		close(done)
	}
}

func (y *YAMLAdapter) clearCorruptReads(rt *topologyRuntime) {
	if rt == nil {
		return
	}
	rt.mu.Lock()
	pending := append([]activeCorruptRead(nil), rt.corruptReads...)
	rt.mu.Unlock()
	origin := rt.nemesisOrigin
	for _, state := range pending {
		y.finishCorruptRead(rt, state.idx, state.gen, origin)
	}
}

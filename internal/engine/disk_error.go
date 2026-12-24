package engine

import (
	"context"
	"fmt"
	"path"
	"path/filepath"
	"strings"
	"time"

	"github.com/kriyanshii/fuss/internal/crashfs"
)

type diskFaultMount interface {
	DiskFaults() *crashfs.DiskFaultController
}

func validateDiskErrorAction(path string, cfg *yamlTarget, a *yamlNemesisAction) error {
	if len(cfg.Topology.clusterIndices()) < 3 {
		return fmt.Errorf("target-config %s: disk_error requires a cluster of at least 3 nodes", path)
	}
	switch strings.TrimSpace(a.Error) {
	case "enospc", "eio":
		a.Error = strings.TrimSpace(a.Error)
	case "":
		return fmt.Errorf("target-config %s: disk_error.error is required (enospc or eio)", path)
	default:
		return fmt.Errorf("target-config %s: disk_error.error %q is not supported (enospc or eio)", path, a.Error)
	}
	if a.Ops == nil {
		a.Ops = []string{"write", "fsync"}
	}
	if len(a.Ops) == 0 {
		return fmt.Errorf("target-config %s: disk_error.ops must be a non-empty subset of write,fsync", path)
	}
	seen := map[string]bool{}
	for _, op := range a.Ops {
		op = strings.TrimSpace(op)
		switch op {
		case "write", "fsync":
		default:
			return fmt.Errorf("target-config %s: disk_error.ops %q is not supported (write or fsync)", path, op)
		}
		if seen[op] {
			return fmt.Errorf("target-config %s: disk_error.ops contains duplicate %q", path, op)
		}
		seen[op] = true
	}
	if strings.TrimSpace(a.Duration) == "" {
		return fmt.Errorf("target-config %s: disk_error.duration is required", path)
	}
	d, err := time.ParseDuration(a.Duration)
	if err != nil {
		return fmt.Errorf("target-config %s: disk_error.duration %q: %w", path, a.Duration, err)
	}
	if d <= 0 {
		return fmt.Errorf("target-config %s: disk_error.duration must be > 0", path)
	}
	a.diskErrorFor = d
	if err := validateDiskErrorGlob(a.Glob); err != nil {
		return fmt.Errorf("target-config %s: %w", path, err)
	}
	return nil
}

func validateDiskErrorGlob(glob string) error {
	glob = strings.TrimSpace(glob)
	if glob == "" {
		return nil
	}
	if strings.HasPrefix(glob, "/") || strings.HasPrefix(glob, `\`) || filepath.IsAbs(glob) {
		return fmt.Errorf("disk_error.glob %q must be relative to the node data directory", glob)
	}
	if strings.Contains(glob, "..") {
		return fmt.Errorf("disk_error.glob %q must not contain ..", glob)
	}
	if _, err := path.Match(filepath.ToSlash(glob), "x"); err != nil {
		return fmt.Errorf("disk_error.glob %q: %w", glob, err)
	}
	return nil
}

func diskErrorRule(a yamlNemesisAction) crashfs.DiskFaultRule {
	rule := crashfs.DiskFaultRule{
		Code: crashfs.DiskErrorCode(a.Error),
		Glob: strings.TrimSpace(a.Glob),
	}
	ops := a.Ops
	if len(ops) == 0 {
		ops = []string{"write", "fsync"}
	}
	for _, op := range ops {
		switch strings.TrimSpace(op) {
		case "write":
			rule.OnWrite = true
		case "fsync":
			rule.OnFsync = true
		}
	}
	return rule
}

func (rt *topologyRuntime) diskFaultController(idx int) *crashfs.DiskFaultController {
	if rt == nil || idx < 0 || idx >= len(rt.crashMounts) || rt.crashMounts[idx] == nil {
		return nil
	}
	mount, ok := rt.crashMounts[idx].(diskFaultMount)
	if !ok {
		return nil
	}
	return mount.DiskFaults()
}

func (y *YAMLAdapter) runDiskError(t *BaseTrial, rt *topologyRuntime, idx int, action yamlNemesisAction, origin time.Time) string {
	if y.cfg.Topology.isSidecar(idx) {
		return "error=disk_error cannot target sidecar"
	}
	guard := rt.ensureStorageGuard(y.replicaCount())
	if budget, exceed := guard.exceeds(idx); exceed {
		return fmt.Sprintf("disk_error refused: node %d would exceed minority budget %d", idx, budget)
	}
	ctrl := rt.diskFaultController(idx)
	if ctrl == nil {
		return "error=no crashfs mount"
	}
	rule := diskErrorRule(action)
	ctrl.Activate(rule)
	guard.Mark(idx)

	ctx := context.Background()
	if t != nil && t.Context() != nil {
		ctx = t.Context()
	}
	holdCtx, cancel := context.WithCancel(ctx)
	rt.mu.Lock()
	gen := 1
	for i := range rt.diskErrors {
		if rt.diskErrors[i].idx == idx {
			if rt.diskErrors[i].timer != nil {
				rt.diskErrors[i].timer.Stop()
			}
			if rt.diskErrors[i].cancel != nil {
				rt.diskErrors[i].cancel()
			}
			gen = rt.diskErrors[i].gen + 1
			rt.diskErrors = append(rt.diskErrors[:i], rt.diskErrors[i+1:]...)
			break
		}
	}
	state := activeDiskError{idx: idx, gen: gen, cancel: cancel}
	rt.diskErrors = append(rt.diskErrors, state)
	rt.mu.Unlock()

	duration := action.diskErrorFor
	if duration <= 0 {
		duration = 1 * time.Millisecond
	}
	timer := time.AfterFunc(duration, func() {
		y.finishDiskError(rt, idx, gen, origin)
	})
	rt.mu.Lock()
	for i := range rt.diskErrors {
		if rt.diskErrors[i].idx == idx && rt.diskErrors[i].gen == gen {
			rt.diskErrors[i].timer = timer
			break
		}
	}
	rt.mu.Unlock()

	go func() {
		<-holdCtx.Done()
		y.finishDiskError(rt, idx, gen, origin)
	}()

	ops := strings.Join(action.Ops, ",")
	if ops == "" {
		ops = "write,fsync"
	}
	return fmt.Sprintf("disk_error_node=%d disk_error_code=%s disk_error_ops=%s disk_error_glob=%s disk_error_duration=%s",
		idx, action.Error, ops, strings.TrimSpace(action.Glob), duration)
}

func (y *YAMLAdapter) finishDiskError(rt *topologyRuntime, idx, gen int, origin time.Time) {
	if rt == nil {
		return
	}
	rt.mu.Lock()
	found := false
	for i := range rt.diskErrors {
		if rt.diskErrors[i].idx == idx && rt.diskErrors[i].gen == gen {
			if rt.diskErrors[i].timer != nil {
				rt.diskErrors[i].timer.Stop()
			}
			if rt.diskErrors[i].cancel != nil {
				rt.diskErrors[i].cancel()
			}
			rt.diskErrors = append(rt.diskErrors[:i], rt.diskErrors[i+1:]...)
			found = true
			break
		}
	}
	rt.mu.Unlock()
	if !found {
		return
	}
	hits := int64(0)
	if ctrl := rt.diskFaultController(idx); ctrl != nil {
		hits = ctrl.Clear()
	}
	if origin.IsZero() {
		origin = rt.nemesisOrigin
	}
	if origin.IsZero() {
		origin = time.Now()
	}
	rt.recordNemesis(origin, NemesisEvent{
		Action:  "disk_error_clear",
		Targets: []string{rt.nodeID(idx)},
		Details: fmt.Sprintf("disk_error_node=%d disk_error_hits=%d", idx, hits),
	})
}

func (y *YAMLAdapter) clearDiskErrors(rt *topologyRuntime) {
	if rt == nil {
		return
	}
	rt.mu.Lock()
	pending := append([]activeDiskError(nil), rt.diskErrors...)
	rt.mu.Unlock()
	origin := rt.nemesisOrigin
	for _, state := range pending {
		y.finishDiskError(rt, state.idx, state.gen, origin)
	}
}

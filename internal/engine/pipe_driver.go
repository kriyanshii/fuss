package engine

import (
	"context"
	"encoding/json"
	"fmt"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/kriyanshii/fuss/history"
	"github.com/kriyanshii/fuss/pkg/elle"
)

type pipeSlot struct {
	mu         sync.Mutex
	worker     *pipeWorker
	pid        int
	initFails  int
	crashTimes []time.Time
	tripped    error
}

// pipePool is a 1:1 slot pool backing pipe_kv and pipe_op.
type pipePool struct {
	cfg     PipeConfig
	addrs   []string
	slots   []pipeSlot
	nextPID atomic.Int64
	closed  atomic.Bool
}

func startPipePool(cfg PipeConfig, workers int, addrs []string) (*pipePool, error) {
	cfg = cfg.withDefaults()
	if err := cfg.validate(); err != nil {
		return nil, err
	}
	if workers <= 0 {
		workers = 1
	}
	p := &pipePool{
		cfg:   cfg,
		addrs: append([]string(nil), addrs...),
		slots: make([]pipeSlot, workers),
	}
	for i := range p.slots {
		p.slots[i].pid = int(p.nextPID.Add(1))
		if err := p.spawnLocked(&p.slots[i], i); err != nil {
			_ = p.Close()
			return nil, err
		}
	}
	return p, nil
}

func (p *pipePool) PID(slot int) int {
	if p == nil || slot < 0 || slot >= len(p.slots) {
		return 0
	}
	s := &p.slots[slot]
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.pid
}

func (p *pipePool) OSPid(slot int) int {
	if p == nil || slot < 0 || slot >= len(p.slots) {
		return 0
	}
	s := &p.slots[slot]
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.worker == nil {
		return 0
	}
	return s.worker.pid()
}

func (p *pipePool) Call(ctx context.Context, slot int, req PipeRequest) (PipeResponse, int, error) {
	if p == nil || p.closed.Load() {
		return PipeResponse{Status: PipeStatusInfo, Error: "host pool closed"}, 0, ErrWorkerReset
	}
	if slot < 0 || slot >= len(p.slots) {
		return PipeResponse{Status: PipeStatusInfo, Error: "host bad slot"}, 0, fmt.Errorf("pipe: slot %d out of range", slot)
	}
	s := &p.slots[slot]
	s.mu.Lock()
	defer s.mu.Unlock()
	pid := s.pid
	if s.tripped != nil {
		return PipeResponse{Status: PipeStatusInfo, Error: s.tripped.Error()}, pid, s.tripped
	}
	if s.worker == nil {
		if err := p.spawnLocked(s, slot); err != nil {
			return PipeResponse{Status: PipeStatusInfo, Error: err.Error()}, pid, err
		}
	}
	if req.TimeoutMS == 0 {
		req.TimeoutMS = p.cfg.OpTimeout.Milliseconds()
	}
	resp, err := s.worker.Call(ctx, req)
	if err == nil {
		s.initFails = 0
		return resp, pid, nil
	}
	s.worker = nil
	p.noteCrashLocked(s)
	oldPID := s.pid
	s.pid = int(p.nextPID.Add(1))
	if s.tripped != nil {
		return PipeResponse{ID: req.ID, Status: PipeStatusInfo, Error: s.tripped.Error()}, oldPID, s.tripped
	}
	if spawnErr := p.spawnLocked(s, slot); spawnErr != nil {
		return PipeResponse{ID: req.ID, Status: PipeStatusInfo, Error: spawnErr.Error()}, oldPID, spawnErr
	}
	if err == ErrWorkerReset || strings.Contains(err.Error(), ErrWorkerReset.Error()) {
		if resp.Error == "" {
			resp.Error = err.Error()
		} else if !strings.Contains(resp.Error, "stderr=") && strings.Contains(err.Error(), "stderr=") {
			resp.Error = err.Error()
		}
		return resp, oldPID, fmt.Errorf("%w: %s", ErrWorkerReset, resp.Error)
	}
	return resp, oldPID, err
}

func (p *pipePool) spawnLocked(s *pipeSlot, slot int) error {
	if s.tripped != nil {
		return s.tripped
	}
	for {
		w, err := startPipeWorker(p.cfg, slot, p.addrs)
		if err == nil {
			s.worker = w
			s.initFails = 0
			return nil
		}
		s.initFails++
		p.noteCrashLocked(s)
		if s.initFails >= pipeCrashInitLimit || s.tripped != nil {
			s.tripped = fmt.Errorf("%w: %v", ErrWorkerCrashLoop, err)
			return s.tripped
		}
	}
}

func (p *pipePool) noteCrashLocked(s *pipeSlot) {
	now := time.Now()
	kept := s.crashTimes[:0]
	for _, ts := range s.crashTimes {
		if now.Sub(ts) <= pipeCrashBurstWindow {
			kept = append(kept, ts)
		}
	}
	s.crashTimes = append(kept, now)
	if len(s.crashTimes) > pipeCrashBurstLimit {
		tail := ""
		if s.worker != nil {
			tail = s.worker.stderr.Tail()
		}
		s.tripped = fmt.Errorf("%w: %d crashes within %s stderr=%s", ErrWorkerCrashLoop, len(s.crashTimes), pipeCrashBurstWindow, tail)
	}
}

func (p *pipePool) Close() error {
	if p == nil {
		return nil
	}
	if !p.closed.CompareAndSwap(false, true) {
		return nil
	}
	var wg sync.WaitGroup
	for i := range p.slots {
		wg.Add(1)
		go func(s *pipeSlot) {
			defer wg.Done()
			s.mu.Lock()
			w := s.worker
			s.worker = nil
			s.mu.Unlock()
			if w != nil {
				_ = w.Close()
			}
		}(&p.slots[i])
	}
	wg.Wait()
	return nil
}

func (p *pipePool) kv(ctx context.Context, slot int, op, key, value, old, target string) (status, got string, absent bool, detail string) {
	req := PipeRequest{
		Op:        op,
		Target:    target,
		Key:       key,
		Value:     value,
		TimeoutMS: p.cfg.OpTimeout.Milliseconds(),
	}
	if op == history.OpCas {
		req.Old = old
		req.New = value
	}
	resp, _, err := p.Call(ctx, slot, req)
	if err != nil {
		return history.StatusInfo, "", false, resp.Error
	}
	switch resp.Status {
	case PipeStatusOK:
		if op == history.OpGet {
			if !resp.Found {
				return history.StatusOK, "", true, ""
			}
			return history.StatusOK, resp.Value, false, ""
		}
		return history.StatusOK, resp.Value, false, ""
	case PipeStatusFail:
		return history.StatusFail, "", false, resp.Error
	default:
		return history.StatusInfo, "", false, resp.Error
	}
}

func (p *pipePool) txn(ctx context.Context, slot int, target string, invoke []elle.MicroOp) ([]elle.MicroOp, elle.OpType, int) {
	raw, err := encodeElleMops(invoke)
	pid := p.PID(slot)
	if err != nil {
		return nil, elle.OpInfo, pid
	}
	req := PipeRequest{
		Op:        "txn",
		Target:    target,
		Mops:      raw,
		TimeoutMS: p.cfg.OpTimeout.Milliseconds(),
	}
	resp, usedPID, callErr := p.Call(ctx, slot, req)
	if callErr != nil {
		return nil, elle.OpInfo, usedPID
	}
	switch resp.Status {
	case PipeStatusFail:
		return cloneElleMops(invoke), elle.OpFail, usedPID
	case PipeStatusOK:
		completed, ok := decodeElleMops(resp.Mops, invoke)
		if !ok {
			return nil, elle.OpInfo, usedPID
		}
		return completed, elle.OpOk, usedPID
	default:
		return nil, elle.OpInfo, usedPID
	}
}

func encodeElleMops(mops []elle.MicroOp) (json.RawMessage, error) {
	val := make([]any, 0, len(mops))
	for _, mop := range mops {
		if mop.Kind == elle.MicroRead {
			var rd any
			if mop.Read != nil {
				rd = mop.Read
			}
			val = append(val, []any{"r", mop.Key, rd})
			continue
		}
		val = append(val, []any{"append", mop.Key, mop.Append})
	}
	return json.Marshal(val)
}

func decodeElleMops(raw json.RawMessage, invoke []elle.MicroOp) ([]elle.MicroOp, bool) {
	if len(raw) == 0 {
		return nil, false
	}
	var rows [][]json.RawMessage
	if err := json.Unmarshal(raw, &rows); err != nil {
		return nil, false
	}
	if len(rows) != len(invoke) {
		return nil, false
	}
	out := make([]elle.MicroOp, len(invoke))
	for i, want := range invoke {
		parts := rows[i]
		if len(parts) < 2 {
			return nil, false
		}
		var kind, key string
		if err := json.Unmarshal(parts[0], &kind); err != nil {
			return nil, false
		}
		if err := json.Unmarshal(parts[1], &key); err != nil {
			return nil, false
		}
		if key != want.Key {
			return nil, false
		}
		switch want.Kind {
		case elle.MicroRead:
			if kind != "r" && kind != "read" {
				return nil, false
			}
			var vals []int64
			if len(parts) >= 3 && string(parts[2]) != "null" {
				if err := json.Unmarshal(parts[2], &vals); err != nil {
					return nil, false
				}
			}
			out[i] = elle.MicroOp{Kind: elle.MicroRead, Key: want.Key, Read: vals}
		case elle.MicroAppend:
			if kind != "append" && kind != "w" {
				return nil, false
			}
			if len(parts) < 3 {
				return nil, false
			}
			var v int64
			if err := json.Unmarshal(parts[2], &v); err != nil || v != want.Append {
				return nil, false
			}
			out[i] = elle.MicroOp{Kind: elle.MicroAppend, Key: want.Key, Append: v}
		default:
			return nil, false
		}
	}
	return out, true
}

func isPipeDriver(driver string) bool {
	return driver == "pipe_kv" || driver == "pipe_op"
}

func expandPipeCmd(cmd []string, vars map[string]string) []string {
	out := make([]string, len(cmd))
	for i, a := range cmd {
		out[i] = expandTemplates(a, vars)
	}
	return out
}

func expandPipeEnv(env map[string]string, vars map[string]string) map[string]string {
	if len(env) == 0 {
		return nil
	}
	out := make(map[string]string, len(env))
	for k, v := range env {
		out[k] = expandTemplates(v, vars)
	}
	return out
}

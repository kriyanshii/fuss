package engine

import (
	"context"
	"encoding/json"
	"fmt"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/kriyanshii/fuss/history"
	"github.com/kriyanshii/fuss/pkg/elle"
)

type pipeSlot struct {
	mu         sync.Mutex
	callMu     sync.Mutex
	worker     *pipeWorker
	pid        int
	initFails  int
	crashTimes []time.Time
	tripped    error
}

// pipePool is a 1:1 slot pool backing pipe_kv and pipe_op.
type pipePool struct {
	cfg         PipeConfig
	addrs       []string
	slots       []pipeSlot
	nextPID     atomic.Int64
	closed      atomic.Bool
	fatalMu     sync.Mutex
	fatal       error
	cancel      context.CancelFunc
	trialCancel context.CancelFunc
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

func (p *pipePool) setCancel(cancel context.CancelFunc) {
	if p == nil {
		return
	}
	p.fatalMu.Lock()
	p.cancel = cancel
	p.fatalMu.Unlock()
}

func (p *pipePool) setTrialCancel(cancel context.CancelFunc) {
	if p == nil {
		return
	}
	p.fatalMu.Lock()
	p.trialCancel = cancel
	p.fatalMu.Unlock()
}

func (p *pipePool) Fatal() error {
	return p.FatalErr()
}

func (p *pipePool) FatalErr() error {
	if p == nil {
		return nil
	}
	p.fatalMu.Lock()
	defer p.fatalMu.Unlock()
	return p.fatal
}

func (p *pipePool) tripFatal(err error) {
	if p == nil || err == nil {
		return
	}
	p.fatalMu.Lock()
	if p.fatal == nil {
		p.fatal = err
	}
	cancel := p.cancel
	trialCancel := p.trialCancel
	p.fatalMu.Unlock()
	if cancel != nil {
		cancel()
	}
	if trialCancel != nil {
		trialCancel()
	}
	_ = p.Close()
}

func pipePoolFatal(t *BaseTrial) error {
	if t == nil {
		return nil
	}
	if err, ok := t.Data()["pipe_fatal"].(error); ok && err != nil {
		return err
	}
	pool, _ := t.Data()["pipe_pool"].(*pipePool)
	if pool == nil {
		return nil
	}
	return pool.Fatal()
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
	s.callMu.Lock()
	defer s.callMu.Unlock()

	s.mu.Lock()
	pid := s.pid
	if s.tripped != nil {
		err := s.tripped
		s.mu.Unlock()
		p.tripFatal(err)
		return PipeResponse{Status: PipeStatusInfo, Error: err.Error()}, pid, err
	}
	if p.closed.Load() {
		s.mu.Unlock()
		return PipeResponse{Status: PipeStatusInfo, Error: "host pool closed"}, pid, ErrWorkerReset
	}
	if s.worker != nil && s.worker.needsReset() {
		tail := s.worker.StderrTail()
		wdead := s.worker
		s.worker = nil
		s.mu.Unlock()
		wdead.kill()
		s.mu.Lock()
		p.noteCrashLocked(s, tail)
		if s.tripped != nil {
			trip := s.tripped
			oldPID := s.pid
			s.pid = int(p.nextPID.Add(1))
			s.mu.Unlock()
			p.tripFatal(trip)
			return PipeResponse{Status: PipeStatusInfo, Error: trip.Error()}, oldPID, trip
		}
	}
	if s.worker == nil {
		if err := p.spawnLocked(s, slot); err != nil {
			oldPID := s.pid
			s.pid = int(p.nextPID.Add(1))
			s.mu.Unlock()
			p.tripFatal(err)
			return PipeResponse{Status: PipeStatusInfo, Error: err.Error()}, oldPID, err
		}
	}
	w := s.worker
	s.mu.Unlock()

	if req.TimeoutMS == 0 {
		req.TimeoutMS = p.cfg.OpTimeout.Milliseconds()
	}
	resp, err := w.Call(ctx, req)

	s.mu.Lock()
	if err == nil {
		s.initFails = 0
		if resp.Status == PipeStatusInfo {
			oldPID := s.pid
			s.pid = int(p.nextPID.Add(1))
			s.mu.Unlock()
			return resp, oldPID, nil
		}
		s.mu.Unlock()
		return resp, pid, nil
	}
	tail := ""
	if w != nil {
		tail = w.StderrTail()
	}
	if s.worker == w {
		s.worker = nil
	}
	p.noteCrashLocked(s, tail)
	oldPID := s.pid
	s.pid = int(p.nextPID.Add(1))
	if s.tripped != nil {
		trip := s.tripped
		s.mu.Unlock()
		p.tripFatal(trip)
		return PipeResponse{ID: req.ID, Status: PipeStatusInfo, Error: trip.Error()}, oldPID, trip
	}
	if p.closed.Load() {
		s.mu.Unlock()
		if resp.Error == "" {
			resp.Error = err.Error()
		}
		return resp, oldPID, err
	}
	if spawnErr := p.spawnLocked(s, slot); spawnErr != nil {
		s.mu.Unlock()
		p.tripFatal(spawnErr)
		return PipeResponse{ID: req.ID, Status: PipeStatusInfo, Error: spawnErr.Error()}, oldPID, spawnErr
	}
	s.mu.Unlock()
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

func (p *pipePool) resetSlot(slot int) {
	if p == nil || slot < 0 || slot >= len(p.slots) {
		return
	}
	s := &p.slots[slot]
	s.callMu.Lock()
	defer s.callMu.Unlock()
	s.mu.Lock()
	if p.closed.Load() || s.tripped != nil {
		s.mu.Unlock()
		return
	}
	tail := ""
	if s.worker != nil {
		tail = s.worker.StderrTail()
		w := s.worker
		s.worker = nil
		s.mu.Unlock()
		w.kill()
		s.mu.Lock()
	}
	p.noteCrashLocked(s, tail)
	s.pid = int(p.nextPID.Add(1))
	if s.tripped != nil {
		trip := s.tripped
		s.mu.Unlock()
		p.tripFatal(trip)
		return
	}
	err := p.spawnLocked(s, slot)
	s.mu.Unlock()
	if err != nil {
		p.tripFatal(err)
	}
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
		p.noteCrashLocked(s, "")
		if s.initFails >= pipeCrashInitLimit || s.tripped != nil {
			s.tripped = fmt.Errorf("%w: %v", ErrWorkerCrashLoop, err)
			return s.tripped
		}
	}
}

func (p *pipePool) noteCrashLocked(s *pipeSlot, tail string) {
	now := time.Now()
	kept := s.crashTimes[:0]
	for _, ts := range s.crashTimes {
		if now.Sub(ts) <= pipeCrashBurstWindow {
			kept = append(kept, ts)
		}
	}
	s.crashTimes = append(kept, now)
	if len(s.crashTimes) > pipeCrashBurstLimit {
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
			if resp.Found == nil {
				p.resetSlot(slot)
				return history.StatusInfo, "", false, "host omitted found"
			}
			if !*resp.Found {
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
	return p.txnTimeout(ctx, slot, target, invoke, p.cfg.OpTimeout)
}

func (p *pipePool) txnTimeout(ctx context.Context, slot int, target string, invoke []elle.MicroOp, timeout time.Duration) ([]elle.MicroOp, elle.OpType, int) {
	raw, err := encodeElleMops(invoke)
	pid := p.PID(slot)
	if err != nil {
		return nil, elle.OpInfo, pid
	}
	if timeout <= 0 {
		timeout = p.cfg.OpTimeout
	}
	req := PipeRequest{
		Op:        "txn",
		Target:    target,
		Mops:      raw,
		TimeoutMS: timeout.Milliseconds(),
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
			p.resetSlot(slot)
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
	if len(raw) == 0 || string(raw) == "null" {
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
		if len(parts) != 3 {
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
			if kind != "r" {
				return nil, false
			}
			vals, ok := decodeElleReadList(parts[2])
			if !ok {
				return nil, false
			}
			out[i] = elle.MicroOp{Kind: elle.MicroRead, Key: want.Key, Read: vals}
		case elle.MicroAppend:
			if kind != "append" {
				return nil, false
			}
			v, ok := parseJSONInt64Token(parts[2])
			if !ok || v != want.Append {
				return nil, false
			}
			out[i] = elle.MicroOp{Kind: elle.MicroAppend, Key: want.Key, Append: v}
		default:
			return nil, false
		}
	}
	return out, true
}

func decodeElleReadList(raw json.RawMessage) ([]int64, bool) {
	trim := strings.TrimSpace(string(raw))
	if trim == "" || trim == "null" || trim[0] != '[' {
		return nil, false
	}
	var elems []json.RawMessage
	if err := json.Unmarshal(raw, &elems); err != nil {
		return nil, false
	}
	vals := make([]int64, 0, len(elems))
	for _, elem := range elems {
		v, ok := parseJSONInt64Token(elem)
		if !ok {
			return nil, false
		}
		vals = append(vals, v)
	}
	return vals, true
}

func parseJSONInt64Token(raw json.RawMessage) (int64, bool) {
	s := strings.TrimSpace(string(raw))
	if s == "" || s == "null" || s == "true" || s == "false" {
		return 0, false
	}
	if s[0] == '"' || s[0] == '{' || s[0] == '[' {
		return 0, false
	}
	if strings.ContainsAny(s, ".eE") {
		return 0, false
	}
	n, err := strconv.ParseInt(s, 10, 64)
	if err != nil {
		return 0, false
	}
	return n, true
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

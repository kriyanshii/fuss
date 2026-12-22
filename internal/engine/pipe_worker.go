package engine

import (
	"bufio"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"os/exec"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"time"
)

type stderrRing struct {
	mu  sync.Mutex
	buf []byte
	max int
}

func newStderrRing(max int) *stderrRing {
	if max <= 0 {
		max = pipeStderrRingBytes
	}
	return &stderrRing{max: max}
}

func (r *stderrRing) Write(p []byte) (int, error) {
	if r == nil {
		return len(p), nil
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	r.buf = append(r.buf, p...)
	if len(r.buf) > r.max {
		r.buf = append([]byte(nil), r.buf[len(r.buf)-r.max:]...)
	}
	return len(p), nil
}

func (r *stderrRing) Tail() string {
	if r == nil {
		return ""
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	return string(r.buf)
}

type pipeRead struct {
	resp PipeResponse
	err  error
}

// pipeWorker owns one long-lived synchronous worker process.
type pipeWorker struct {
	cfg       PipeConfig
	cmd       *exec.Cmd
	stdin     *os.File
	stderr    *stderrRing
	respCh    chan pipeRead
	doneCh    chan struct{}
	killCh    chan struct{}
	workerID  int
	addrs     []string
	pgid      int
	nextID    atomic.Int64
	closed    atomic.Bool
	expecting atomic.Bool
	killOnce  sync.Once
	closeOnce sync.Once
	waitErr   error
	mu        sync.Mutex
}

func startPipeWorker(cfg PipeConfig, workerID int, addrs []string) (*pipeWorker, error) {
	cfg = cfg.withDefaults()
	if err := cfg.validate(); err != nil {
		return nil, err
	}
	args := anchorArgv(append([]string(nil), cfg.Cmd...))
	cmd := exec.Command(args[0], args[1:]...)
	cmd.SysProcAttr = &syscall.SysProcAttr{Setpgid: true}
	cmd.WaitDelay = cfg.StopGrace
	cmd.Env = pipeWorkerEnv(cfg.Env, workerID, addrs)

	stdinR, stdinW, err := os.Pipe()
	if err != nil {
		return nil, err
	}
	cmd.Stdin = stdinR
	stdout, err := cmd.StdoutPipe()
	if err != nil {
		_ = stdinR.Close()
		_ = stdinW.Close()
		return nil, err
	}
	stderr := newStderrRing(pipeStderrRingBytes)
	cmd.Stderr = stderr

	if err := cmd.Start(); err != nil {
		_ = stdinR.Close()
		_ = stdinW.Close()
		_ = stdout.Close()
		return nil, fmt.Errorf("pipe: start worker: %w", err)
	}
	_ = stdinR.Close()

	w := &pipeWorker{
		cfg:      cfg,
		cmd:      cmd,
		stdin:    stdinW,
		stderr:   stderr,
		respCh:   make(chan pipeRead, 1),
		doneCh:   make(chan struct{}),
		killCh:   make(chan struct{}),
		workerID: workerID,
		addrs:    append([]string(nil), addrs...),
	}
	if cmd.Process != nil {
		w.pgid = cmd.Process.Pid
	}
	go w.readLoop(bufio.NewReader(stdout))

	initCtx, cancel := context.WithTimeout(context.Background(), cfg.StartTimeout)
	defer cancel()
	resp, err := w.handshake(initCtx)
	if err != nil {
		w.kill()
		return nil, err
	}
	if resp.Status != PipeStatusOK || resp.Protocol != pipeProtocolVersion {
		w.kill()
		return nil, fmt.Errorf("pipe: init handshake failed: status=%q protocol=%d stderr=%s", resp.Status, resp.Protocol, stderr.Tail())
	}
	return w, nil
}

func pipeWorkerEnv(extra map[string]string, workerID int, addrs []string) []string {
	env := append([]string{}, os.Environ()...)
	for k, v := range extra {
		env = setEnvVar(env, k, v)
	}
	env = setEnvVar(env, "FUSS_WORKER_ID", strconv.Itoa(workerID))
	env = setEnvVar(env, "FUSS_CLIENT_ADDRS", strings.Join(addrs, ","))
	env = setEnvVar(env, "FUSS_NODE_COUNT", strconv.Itoa(len(addrs)))
	return env
}

func (w *pipeWorker) readLoop(r *bufio.Reader) {
	defer close(w.doneCh)
	for {
		line, err := readBoundedLine(r, w.cfg.MaxLineBytes)
		if err != nil {
			w.deliver(pipeRead{err: err})
			return
		}
		var resp PipeResponse
		if uerr := json.Unmarshal(line, &resp); uerr != nil {
			w.deliver(pipeRead{err: fmt.Errorf("pipe: invalid JSON: %w", uerr)})
			return
		}
		if !validPipeStatus(resp.Status) {
			w.deliver(pipeRead{err: fmt.Errorf("pipe: unexpected status %q", resp.Status)})
			return
		}
		if !w.expecting.Load() {
			w.deliver(pipeRead{err: fmt.Errorf("pipe: unexpected stdout line")})
			return
		}
		if !w.deliver(pipeRead{resp: resp}) {
			return
		}
	}
}

func (w *pipeWorker) deliver(msg pipeRead) bool {
	select {
	case w.respCh <- msg:
		return msg.err == nil
	case <-w.killCh:
		return false
	default:
		if msg.err != nil {
			return false
		}
		select {
		case w.respCh <- msg:
			return true
		case <-w.killCh:
			return false
		}
	}
}

func (w *pipeWorker) handshake(ctx context.Context) (PipeResponse, error) {
	req := PipeRequest{
		ID:       0,
		Op:       "init",
		WorkerID: w.workerID,
		Addrs:    append([]string(nil), w.addrs...),
	}
	resp, err := w.roundTrip(ctx, req)
	if err != nil {
		return PipeResponse{}, fmt.Errorf("pipe: init: %w (stderr=%s)", err, w.stderr.Tail())
	}
	if resp.ID != 0 {
		return PipeResponse{}, fmt.Errorf("pipe: init id %d, want 0 (stderr=%s)", resp.ID, w.stderr.Tail())
	}
	return resp, nil
}

// Call sends one request and waits for the matching response or ctx cancellation.
func (w *pipeWorker) Call(ctx context.Context, req PipeRequest) (PipeResponse, error) {
	if w == nil || w.closed.Load() {
		return PipeResponse{Status: PipeStatusInfo, Error: "host worker closed"}, ErrWorkerReset
	}
	if ctx == nil {
		ctx = context.Background()
	}
	req.ID = w.nextID.Add(1)
	if req.TimeoutMS == 0 && w.cfg.OpTimeout > 0 {
		req.TimeoutMS = w.cfg.OpTimeout.Milliseconds()
	}
	resp, err := w.roundTrip(ctx, req)
	if err != nil {
		if errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) || ctx.Err() != nil {
			w.kill()
			return PipeResponse{ID: req.ID, Status: PipeStatusInfo, Error: "host op_timeout"}, ErrWorkerReset
		}
		w.kill()
		return PipeResponse{ID: req.ID, Status: PipeStatusInfo, Error: err.Error()}, fmt.Errorf("%w: %v (stderr=%s)", ErrWorkerReset, err, w.stderr.Tail())
	}
	if resp.ID != req.ID {
		w.kill()
		return PipeResponse{ID: req.ID, Status: PipeStatusInfo, Error: "host id_mismatch"}, fmt.Errorf("%w: response id %d != %d (stderr=%s)", ErrWorkerReset, resp.ID, req.ID, w.stderr.Tail())
	}
	return resp, nil
}

func (w *pipeWorker) roundTrip(ctx context.Context, req PipeRequest) (PipeResponse, error) {
	line, err := marshalPipeLine(req)
	if err != nil {
		return PipeResponse{}, err
	}
	if leftover, ok := w.takeLeftover(); ok {
		if leftover.err != nil {
			return PipeResponse{}, leftover.err
		}
		return PipeResponse{}, fmt.Errorf("pipe: unexpected stdout line")
	}
	w.expecting.Store(true)
	defer w.expecting.Store(false)
	if err := w.writeLine(ctx, line); err != nil {
		return PipeResponse{}, err
	}
	select {
	case got := <-w.respCh:
		if got.err != nil {
			return PipeResponse{}, got.err
		}
		return got.resp, nil
	case <-w.doneCh:
		select {
		case got := <-w.respCh:
			if got.err != nil {
				return PipeResponse{}, got.err
			}
			return got.resp, nil
		default:
			return PipeResponse{}, io.EOF
		}
	case <-ctx.Done():
		select {
		case got := <-w.respCh:
			if got.err != nil {
				return PipeResponse{}, got.err
			}
			return got.resp, nil
		default:
			return PipeResponse{}, ctx.Err()
		}
	}
}

func (w *pipeWorker) needsReset() bool {
	if w == nil || w.closed.Load() {
		return true
	}
	select {
	case <-w.respCh:
		return true
	default:
		return false
	}
}

func (w *pipeWorker) takeLeftover() (pipeRead, bool) {
	select {
	case got := <-w.respCh:
		return got, true
	default:
		return pipeRead{}, false
	}
}

func (w *pipeWorker) writeLine(ctx context.Context, line []byte) error {
	w.mu.Lock()
	stdin := w.stdin
	w.mu.Unlock()
	if stdin == nil {
		return fmt.Errorf("pipe: stdin closed")
	}
	deadline := time.Time{}
	if d, ok := ctx.Deadline(); ok {
		deadline = d
	}
	_ = stdin.SetWriteDeadline(deadline)
	stop := context.AfterFunc(ctx, func() {
		w.unblockIO()
	})
	defer stop()
	_, err := stdin.Write(line)
	if err != nil {
		if ctx.Err() != nil {
			return ctx.Err()
		}
		return err
	}
	return nil
}

func (w *pipeWorker) unblockIO() {
	w.mu.Lock()
	if w.stdin != nil {
		_ = w.stdin.Close()
		w.stdin = nil
	}
	w.mu.Unlock()
	if w.pgid > 0 {
		_ = syscall.Kill(-w.pgid, syscall.SIGKILL)
	}
}

func (w *pipeWorker) pid() int {
	if w == nil || w.cmd == nil || w.cmd.Process == nil {
		return 0
	}
	return w.cmd.Process.Pid
}

func (w *pipeWorker) StderrTail() string {
	if w == nil {
		return ""
	}
	return w.stderr.Tail()
}

func (w *pipeWorker) kill() {
	if w == nil {
		return
	}
	w.killOnce.Do(func() {
		w.closed.Store(true)
		close(w.killCh)
		w.unblockIO()
		if w.cmd != nil {
			w.waitErr = w.cmd.Wait()
		}
		<-w.doneCh
	})
}

// Close asks the worker to shut down, then escalates to SIGKILL of -pgid.
func (w *pipeWorker) Close() error {
	if w == nil {
		return nil
	}
	w.closeOnce.Do(func() {
		if w.closed.Load() {
			w.kill()
			return
		}
		w.closed.Store(true)
		timer := time.NewTimer(w.cfg.StopGrace)
		defer timer.Stop()

		line, err := marshalPipeLine(PipeRequest{ID: -1, Op: "shutdown"})
		w.mu.Lock()
		stdin := w.stdin
		w.mu.Unlock()
		if err == nil && stdin != nil {
			_ = stdin.SetWriteDeadline(time.Now().Add(w.cfg.StopGrace))
			_, _ = stdin.Write(line)
		}
		w.mu.Lock()
		if w.stdin != nil {
			_ = w.stdin.Close()
			w.stdin = nil
		}
		w.mu.Unlock()

		select {
		case <-w.doneCh:
		case <-timer.C:
		}
		if w.pgid > 0 {
			_ = syscall.Kill(-w.pgid, syscall.SIGKILL)
		}
		w.killOnce.Do(func() {
			close(w.killCh)
			if w.cmd != nil {
				w.waitErr = w.cmd.Wait()
			}
		})
		select {
		case <-w.doneCh:
		case <-time.After(w.cfg.StopGrace):
		}
	})
	return w.waitErr
}

package engine

import (
	"bufio"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"time"
)

// PipeStatus is the worker response status on the v1 NDJSON protocol.
type PipeStatus string

const (
	PipeStatusOK   PipeStatus = "ok"
	PipeStatusFail PipeStatus = "fail"
	PipeStatusInfo PipeStatus = "info"

	pipeProtocolVersion = 1

	pipeDefaultStartTimeout = 5 * time.Second
	pipeDefaultOpTimeout    = 2 * time.Second
	pipeDefaultStopGrace    = 500 * time.Millisecond
	pipeDefaultMaxLineBytes = 4 << 20
	pipeMinLineBytes        = 64
	pipeStderrRingBytes     = 4 << 10

	pipeCrashInitLimit   = 3
	pipeCrashBurstLimit  = 5
	pipeCrashBurstWindow = 2 * time.Second
)

// ErrLineTooLong is returned when an NDJSON line exceeds MaxLineBytes.
var ErrLineTooLong = errors.New("pipe: NDJSON line exceeds max_line_bytes")

// ErrWorkerReset is returned when a worker times out, crashes, or violates
// the protocol. The caller records OpInfo, retires the Jepsen pid, and respawns.
var ErrWorkerReset = errors.New("pipe: worker reset")

// ErrWorkerCrashLoop is returned when a slot repeatedly fails init or crashes.
var ErrWorkerCrashLoop = errors.New("worker_crash_loop")

// PipeRequest is one host-to-worker NDJSON command.
type PipeRequest struct {
	ID        int64           `json:"id"`
	Op        string          `json:"op"`
	WorkerID  int             `json:"worker_id,omitempty"`
	Addrs     []string        `json:"addrs,omitempty"`
	Target    string          `json:"target,omitempty"`
	Key       string          `json:"key,omitempty"`
	Value     string          `json:"value,omitempty"`
	Old       string          `json:"old,omitempty"`
	New       string          `json:"new,omitempty"`
	Mops      json.RawMessage `json:"mops,omitempty"`
	TimeoutMS int64           `json:"timeout_ms,omitempty"`
}

// PipeResponse is one worker-to-host NDJSON reply.
type PipeResponse struct {
	ID       int64           `json:"id"`
	Status   PipeStatus      `json:"status"`
	Protocol int             `json:"protocol,omitempty"`
	Found    *bool           `json:"found,omitempty"`
	Value    string          `json:"value,omitempty"`
	Mops     json.RawMessage `json:"mops,omitempty"`
	Error    string          `json:"error,omitempty"`
}

// PipeConfig is the launch and framing configuration for one worker pool.
type PipeConfig struct {
	Cmd          []string
	Env          map[string]string
	StartTimeout time.Duration
	OpTimeout    time.Duration
	StopGrace    time.Duration
	MaxLineBytes int
}

func (c PipeConfig) withDefaults() PipeConfig {
	if c.StartTimeout == 0 {
		c.StartTimeout = pipeDefaultStartTimeout
	}
	if c.OpTimeout == 0 {
		c.OpTimeout = pipeDefaultOpTimeout
	}
	if c.StopGrace == 0 {
		c.StopGrace = pipeDefaultStopGrace
	}
	if c.MaxLineBytes == 0 {
		c.MaxLineBytes = pipeDefaultMaxLineBytes
	}
	return c
}

func (c PipeConfig) validate() error {
	c = c.withDefaults()
	if len(c.Cmd) == 0 || strings.TrimSpace(c.Cmd[0]) == "" {
		return fmt.Errorf("pipe: cmd is required")
	}
	if c.MaxLineBytes < pipeMinLineBytes {
		return fmt.Errorf("pipe: max_line_bytes must be >= %d", pipeMinLineBytes)
	}
	if c.StartTimeout <= 0 {
		return fmt.Errorf("pipe: start_timeout must be > 0")
	}
	if c.OpTimeout <= 0 {
		return fmt.Errorf("pipe: timeout must be > 0")
	}
	if c.StopGrace <= 0 {
		return fmt.Errorf("pipe: stop_grace must be > 0")
	}
	return nil
}

func validPipeStatus(s PipeStatus) bool {
	switch s {
	case PipeStatusOK, PipeStatusFail, PipeStatusInfo:
		return true
	default:
		return false
	}
}

// readBoundedLine reads one NDJSON line without bufio.Scanner's 64 KiB cap.
// Fragments from ReadSlice are accumulated until '\n' or maxBytes is exceeded.
func readBoundedLine(r *bufio.Reader, maxBytes int) ([]byte, error) {
	if r == nil {
		return nil, fmt.Errorf("pipe: nil reader")
	}
	if maxBytes <= 0 {
		return nil, fmt.Errorf("pipe: max_line_bytes must be > 0")
	}
	var buf []byte
	for {
		frag, err := r.ReadSlice('\n')
		if len(buf)+len(frag) > maxBytes {
			return nil, ErrLineTooLong
		}
		if len(frag) > 0 {
			buf = append(buf, frag...)
		}
		if err == bufio.ErrBufferFull {
			continue
		}
		if err != nil {
			return buf, err
		}
		if n := len(buf); n > 0 && buf[n-1] == '\n' {
			buf = buf[:n-1]
		}
		if n := len(buf); n > 0 && buf[n-1] == '\r' {
			buf = buf[:n-1]
		}
		return buf, nil
	}
}

func marshalPipeLine(v any) ([]byte, error) {
	body, err := json.Marshal(v)
	if err != nil {
		return nil, err
	}
	return append(body, '\n'), nil
}

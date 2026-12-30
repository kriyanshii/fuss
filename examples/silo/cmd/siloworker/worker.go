package main

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"os"
	"strings"
	"time"
)

const pipeProtocolVersion = 1

type kvRequest struct {
	ID        int64    `json:"id"`
	Op        string   `json:"op"`
	WorkerID  int      `json:"worker_id,omitempty"`
	Addrs     []string `json:"addrs,omitempty"`
	Target    string   `json:"target,omitempty"`
	Key       string   `json:"key,omitempty"`
	Value     string   `json:"value,omitempty"`
	Old       string   `json:"old,omitempty"`
	TimeoutMS int64    `json:"timeout_ms,omitempty"`
}

type kvResponse struct {
	ID       int64  `json:"id"`
	Status   string `json:"status"`
	Protocol int    `json:"protocol,omitempty"`
	Found    *bool  `json:"found,omitempty"`
	Value    string `json:"value,omitempty"`
	Error    string `json:"error,omitempty"`
}

type worker struct {
	bucket string
	access string
	secret string
	silo   string
}

func newWorker(bucket, access, secret, silo string) *worker {
	return &worker{bucket: bucket, access: access, secret: secret, silo: silo}
}

func (w *worker) endpoint(target string) string {
	if strings.TrimSpace(w.silo) != "" {
		return w.silo
	}
	return target
}

func (w *worker) client(target string, timeoutMS int64) *s3Client {
	return newS3Client(w.endpoint(target), w.bucket, w.access, w.secret, opTimeout(timeoutMS))
}

func (w *worker) run(ctx context.Context, r io.Reader, out io.Writer) error {
	br := bufio.NewReaderSize(r, 64*1024)
	bw := bufio.NewWriterSize(out, 64*1024)
	for {
		if ctx.Err() != nil {
			return nil
		}
		line, err := readNDJSONLine(br)
		if err != nil {
			if errors.Is(err, io.EOF) {
				return nil
			}
			return err
		}
		trimmed := bytes.TrimSpace(line)
		if len(trimmed) == 0 {
			continue
		}
		var req kvRequest
		if err := json.Unmarshal(trimmed, &req); err != nil {
			return fmt.Errorf("invalid request json: %w", err)
		}
		resp, exitNow := w.handle(ctx, req)
		if err := writeNDJSONLine(bw, resp); err != nil {
			return err
		}
		if exitNow {
			return nil
		}
	}
}

func (w *worker) handle(ctx context.Context, req kvRequest) (kvResponse, bool) {
	switch req.Op {
	case "init":
		if err := w.init(ctx, req); err != nil {
			fmt.Fprintf(os.Stderr, "siloworker init: %v\n", err)
			return kvResponse{ID: req.ID, Status: "fail", Error: err.Error()}, false
		}
		return kvResponse{ID: req.ID, Status: "ok", Protocol: pipeProtocolVersion}, false
	case "shutdown":
		return kvResponse{ID: req.ID, Status: "ok"}, true
	case "put":
		return w.doPut(ctx, req), false
	case "get":
		return w.doGet(ctx, req), false
	case "cas":
		return w.doCAS(ctx, req), false
	default:
		return kvResponse{ID: req.ID, Status: "fail", Error: "unsupported op"}, false
	}
}

func (w *worker) init(ctx context.Context, req kvRequest) error {
	if len(req.Addrs) == 0 {
		return fmt.Errorf("init missing addrs")
	}
	// Retry across isolate_client / pause_node windows. Each attempt is short
	// so a blackhole or stopped bridge cannot pin init until Fuss kills us.
	deadline := time.Now().Add(25 * time.Second)
	target := req.Addrs[0]
	var last error
	for time.Now().Before(deadline) {
		if ctx.Err() != nil {
			if last != nil {
				return last
			}
			return ctx.Err()
		}
		c := w.client(target, 2000)
		attempt, cancel := context.WithTimeout(ctx, 2*time.Second)
		last = c.createBucket(attempt)
		cancel()
		c.closeIdle()
		if last == nil {
			return nil
		}
		time.Sleep(200 * time.Millisecond)
	}
	if last == nil {
		return fmt.Errorf("init timed out")
	}
	return last
}

func (w *worker) doPut(ctx context.Context, req kvRequest) kvResponse {
	body, _, err := encodePayload(req.Key, req.Value)
	if err != nil {
		return kvResponse{ID: req.ID, Status: "fail", Error: err.Error()}
	}
	cctx, cancel := withTimeout(ctx, req.TimeoutMS)
	defer cancel()
	c := w.client(req.Target, req.TimeoutMS)
	defer c.closeIdle()
	code, err := c.putObject(cctx, req.Key, body)
	if err != nil {
		return infoResp(req.ID, err)
	}
	return classifyWrite(req.ID, code)
}

func (w *worker) doGet(ctx context.Context, req kvRequest) kvResponse {
	cctx, cancel := withTimeout(ctx, req.TimeoutMS)
	defer cancel()
	c := w.client(req.Target, req.TimeoutMS)
	defer c.closeIdle()
	code, body, err := c.getObject(cctx, req.Key)
	if err != nil {
		return kvResponse{ID: req.ID, Status: "fail", Error: err.Error()}
	}
	if code == http.StatusNotFound {
		found := false
		return kvResponse{ID: req.ID, Status: "ok", Found: &found}
	}
	if code != http.StatusOK {
		return kvResponse{ID: req.ID, Status: "fail", Error: fmt.Sprintf("http %d", code)}
	}
	value, _, err := decodePayload(body)
	if err != nil {
		return kvResponse{ID: req.ID, Status: "fail", Error: err.Error()}
	}
	found := true
	return kvResponse{ID: req.ID, Status: "ok", Found: &found, Value: value}
}

func (w *worker) doCAS(ctx context.Context, req kvRequest) kvResponse {
	got := w.doGet(ctx, req)
	if got.Status != "ok" {
		return kvResponse{ID: req.ID, Status: got.Status, Error: got.Error}
	}
	if got.Found == nil || !*got.Found {
		if req.Old != "" {
			return kvResponse{ID: req.ID, Status: "fail", Error: "cas mismatch"}
		}
	} else if got.Value != req.Old {
		return kvResponse{ID: req.ID, Status: "fail", Error: "cas mismatch"}
	}
	return w.doPut(ctx, kvRequest{ID: req.ID, Target: req.Target, Key: req.Key, Value: req.Value, TimeoutMS: req.TimeoutMS})
}

func classifyWrite(id int64, code int) kvResponse {
	if code >= 200 && code < 300 {
		return kvResponse{ID: id, Status: "ok"}
	}
	if code >= 500 && code < 600 {
		return kvResponse{ID: id, Status: "info", Error: fmt.Sprintf("http %d", code)}
	}
	if code >= 400 && code < 600 {
		return kvResponse{ID: id, Status: "fail", Error: fmt.Sprintf("http %d", code)}
	}
	return kvResponse{ID: id, Status: "info", Error: fmt.Sprintf("http %d", code)}
}

func infoResp(id int64, err error) kvResponse {
	msg := ""
	if err != nil {
		msg = err.Error()
	}
	return kvResponse{ID: id, Status: "info", Error: msg}
}

func opTimeout(timeoutMS int64) time.Duration {
	if timeoutMS <= 0 {
		return 2 * time.Second
	}
	timeout := time.Duration(timeoutMS) * time.Millisecond
	// Finish before the Fuss pipe deadline so a cut proxy returns info
	// instead of a killed worker that must re-init through the same cut.
	if timeout > 400*time.Millisecond {
		timeout -= 250 * time.Millisecond
	}
	return timeout
}

func withTimeout(ctx context.Context, timeoutMS int64) (context.Context, context.CancelFunc) {
	return context.WithTimeout(ctx, opTimeout(timeoutMS))
}

func readNDJSONLine(r *bufio.Reader) ([]byte, error) {
	line, err := r.ReadBytes('\n')
	if err != nil {
		return line, err
	}
	if n := len(line); n > 0 && line[n-1] == '\n' {
		line = line[:n-1]
	}
	if n := len(line); n > 0 && line[n-1] == '\r' {
		line = line[:n-1]
	}
	return line, nil
}

func writeNDJSONLine(w *bufio.Writer, resp kvResponse) error {
	body, err := json.Marshal(resp)
	if err != nil {
		return err
	}
	if _, err := w.Write(body); err != nil {
		return err
	}
	if err := w.WriteByte('\n'); err != nil {
		return err
	}
	return w.Flush()
}

func envOr(key, fallback string) string {
	if v := strings.TrimSpace(os.Getenv(key)); v != "" {
		return v
	}
	return fallback
}

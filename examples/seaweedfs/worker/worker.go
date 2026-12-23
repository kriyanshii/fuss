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
	"sync"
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

// Worker is one pipe_kv SeaweedFS filer client.
type Worker struct {
	ackLog string
	client *http.Client
	mu     sync.Mutex
}

func NewWorker(ackLog string) *Worker {
	return &Worker{
		ackLog: ackLog,
		client: &http.Client{
			Timeout: 0,
			CheckRedirect: func(*http.Request, []*http.Request) error {
				return http.ErrUseLastResponse
			},
		},
	}
}

func (w *Worker) Run(ctx context.Context, r io.Reader, out io.Writer) error {
	br := bufio.NewReaderSize(r, 64*1024)
	bw := bufio.NewWriterSize(out, 64*1024)
	for {
		if ctx.Err() != nil {
			return nil
		}
		line, err := readNDJSONLine(br)
		if err != nil {
			if errors.Is(err, io.EOF) && len(bytes.TrimSpace(line)) == 0 {
				return nil
			}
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

func (w *Worker) handle(ctx context.Context, req kvRequest) (kvResponse, bool) {
	switch req.Op {
	case "init":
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

func (w *Worker) doPut(ctx context.Context, req kvRequest) kvResponse {
	status, _, _, err := w.httpDo(ctx, req, http.MethodPut, req.Value)
	if err != nil {
		return infoResp(req.ID, err)
	}
	switch classifyWrite(status) {
	case "ok":
		if err := w.recordAck(req.Key, req.Value); err != nil {
			return infoResp(req.ID, err)
		}
		return kvResponse{ID: req.ID, Status: "ok"}
	case "fail":
		return kvResponse{ID: req.ID, Status: "fail", Error: fmt.Sprintf("http %d", status)}
	default:
		return kvResponse{ID: req.ID, Status: "info", Error: fmt.Sprintf("http %d", status)}
	}
}

func (w *Worker) doGet(ctx context.Context, req kvRequest) kvResponse {
	status, body, _, err := w.httpDo(ctx, req, http.MethodGet, "")
	if err != nil {
		return kvResponse{ID: req.ID, Status: "fail", Error: err.Error()}
	}
	if status == http.StatusNotFound {
		found := false
		return kvResponse{ID: req.ID, Status: "ok", Found: &found}
	}
	if status >= 200 && status < 300 {
		found := true
		return kvResponse{ID: req.ID, Status: "ok", Found: &found, Value: string(body)}
	}
	return kvResponse{ID: req.ID, Status: "fail", Error: fmt.Sprintf("http %d", status)}
}

func (w *Worker) doCAS(ctx context.Context, req kvRequest) kvResponse {
	status, body, _, err := w.httpDo(ctx, req, http.MethodGet, "")
	if err != nil {
		return infoResp(req.ID, err)
	}
	if status == http.StatusNotFound {
		if req.Old != "" {
			return kvResponse{ID: req.ID, Status: "fail", Error: "cas mismatch"}
		}
	} else if status >= 200 && status < 300 {
		if string(body) != req.Old {
			return kvResponse{ID: req.ID, Status: "fail", Error: "cas mismatch"}
		}
	} else if status >= 500 {
		return kvResponse{ID: req.ID, Status: "info", Error: fmt.Sprintf("http %d", status)}
	} else {
		return kvResponse{ID: req.ID, Status: "fail", Error: fmt.Sprintf("http %d", status)}
	}
	return w.doPut(ctx, kvRequest{ID: req.ID, Target: req.Target, Key: req.Key, Value: req.Value, TimeoutMS: req.TimeoutMS})
}

func (w *Worker) httpDo(ctx context.Context, req kvRequest, method, body string) (int, []byte, http.Header, error) {
	timeout := time.Duration(req.TimeoutMS) * time.Millisecond
	if timeout <= 0 {
		timeout = 2 * time.Second
	}
	cctx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()
	url := filerURL(req.Target, req.Key)
	var rdr io.Reader
	if method == http.MethodPut {
		rdr = strings.NewReader(body)
	}
	httpReq, err := http.NewRequestWithContext(cctx, method, url, rdr)
	if err != nil {
		return 0, nil, nil, err
	}
	if method == http.MethodPut {
		httpReq.Header.Set("Content-Type", "text/plain")
	}
	resp, err := w.client.Do(httpReq)
	if err != nil {
		return 0, nil, nil, err
	}
	defer resp.Body.Close()
	buf, readErr := io.ReadAll(io.LimitReader(resp.Body, 1<<20))
	if readErr != nil {
		return resp.StatusCode, buf, resp.Header, readErr
	}
	return resp.StatusCode, buf, resp.Header, nil
}

func (w *Worker) recordAck(key, value string) error {
	if w.ackLog == "" {
		return nil
	}
	if strings.ContainsAny(key, " \n") || strings.ContainsAny(value, "\n") {
		return fmt.Errorf("ack log cannot record key %q", key)
	}
	w.mu.Lock()
	defer w.mu.Unlock()
	f, err := os.OpenFile(w.ackLog, os.O_CREATE|os.O_APPEND|os.O_WRONLY, 0o644)
	if err != nil {
		return err
	}
	_, werr := fmt.Fprintf(f, "%s %s\n", key, value)
	cerr := f.Close()
	if werr != nil {
		return werr
	}
	return cerr
}

func classifyWrite(status int) string {
	if status >= 200 && status < 300 {
		return "ok"
	}
	if status >= 500 && status < 600 {
		return "info"
	}
	if status >= 400 && status < 600 {
		return "fail"
	}
	return "info"
}

func infoResp(id int64, err error) kvResponse {
	msg := ""
	if err != nil {
		msg = err.Error()
	}
	return kvResponse{ID: id, Status: "info", Error: msg}
}

func filerURL(target, key string) string {
	base := strings.TrimSpace(target)
	if base == "" {
		base = "127.0.0.1"
	}
	if !strings.Contains(base, "://") {
		base = "http://" + base
	}
	return strings.TrimRight(base, "/") + "/kv/" + key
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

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

type Config struct {
	Bucket      string
	Endpoints   []string
	DialTimeout time.Duration
	Mode        string
	TrialDir    string
}

type kvRequest struct {
	ID        int64    `json:"id"`
	Op        string   `json:"op"`
	WorkerID  int      `json:"worker_id,omitempty"`
	Addrs     []string `json:"addrs,omitempty"`
	Target    string   `json:"target,omitempty"`
	Key       string   `json:"key,omitempty"`
	Value     string   `json:"value,omitempty"`
	Old       string   `json:"old,omitempty"`
	New       string   `json:"new,omitempty"`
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

type Worker struct {
	cfg     Config
	client  *http.Client
	mu      sync.Mutex
	initAdd []string
	proto   protocolState
}

func NewWorker(cfg Config) (*Worker, error) {
	if cfg.Bucket == "" {
		cfg.Bucket = bucketName
	}
	if cfg.DialTimeout <= 0 {
		cfg.DialTimeout = 2 * time.Second
	}
	if cfg.TrialDir == "" {
		cfg.TrialDir = os.Getenv("FUSS_TRIAL_DIR")
	}
	return &Worker{cfg: cfg, client: newHTTPClient()}, nil
}

func (w *Worker) Run(ctx context.Context, r io.Reader, out io.Writer) error {
	br := bufio.NewReaderSize(r, 64*1024)
	bw := bufio.NewWriterSize(out, 64*1024)
	for {
		if ctx.Err() != nil {
			return nil
		}
		line, err := br.ReadBytes('\n')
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
		enc, err := json.Marshal(resp)
		if err != nil {
			return err
		}
		if _, err := bw.Write(append(enc, '\n')); err != nil {
			return err
		}
		if err := bw.Flush(); err != nil {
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
		w.mu.Lock()
		w.initAdd = append([]string(nil), req.Addrs...)
		w.mu.Unlock()
		return kvResponse{ID: req.ID, Status: "ok", Protocol: pipeProtocolVersion}, false
	case "shutdown":
		return kvResponse{ID: req.ID, Status: "ok"}, true
	case "put":
		if w.cfg.Mode == "protocol" {
			return w.doProtocolPut(ctx, req), false
		}
		return w.doPut(ctx, req), false
	case "get":
		if w.cfg.Mode == "protocol" {
			return w.doProtocolGet(ctx, req), false
		}
		return w.doGet(ctx, req), false
	case "cas":
		if w.cfg.Mode == "protocol" {
			return w.doProtocolPut(ctx, req), false
		}
		return w.doCAS(ctx, req), false
	default:
		return kvResponse{ID: req.ID, Status: "fail", Error: "unsupported op"}, false
	}
}

func opTimeout(ms int64) time.Duration {
	if ms <= 0 {
		return 2 * time.Second
	}
	return time.Duration(ms) * time.Millisecond
}

func infoResp(id int64, err error) kvResponse {
	msg := ""
	if err != nil {
		msg = err.Error()
	}
	return kvResponse{ID: id, Status: "info", Error: msg}
}

func failResp(id int64, err error) kvResponse {
	msg := ""
	if err != nil {
		msg = err.Error()
	}
	return kvResponse{ID: id, Status: "fail", Error: msg}
}

func (w *Worker) bases(target string) []string {
	w.mu.Lock()
	defer w.mu.Unlock()
	var out []string
	add := func(a string) {
		a = normalizeBase(a)
		if a == "" {
			return
		}
		for _, have := range out {
			if have == a {
				return
			}
		}
		out = append(out, a)
	}
	add(target)
	for _, a := range w.initAdd {
		add(a)
	}
	for _, a := range w.cfg.Endpoints {
		add(a)
	}
	return out
}

func (w *Worker) doPut(ctx context.Context, req kvRequest) kvResponse {
	timeout := opTimeout(req.TimeoutMS)
	ctx, cancel := withTimeout(ctx, timeout)
	defer cancel()
	if err := w.ensureStream(ctx, req.Target, req.Key); err != nil {
		return classifyErr(req.ID, err)
	}
	if err := w.appendValue(ctx, req.Target, req.Key, req.Value, true); err != nil {
		return classifyErr(req.ID, err)
	}
	return kvResponse{ID: req.ID, Status: "ok"}
}

func (w *Worker) doGet(ctx context.Context, req kvRequest) kvResponse {
	timeout := opTimeout(req.TimeoutMS)
	ctx, cancel := withTimeout(ctx, timeout)
	defer cancel()
	found, value, err := w.readKey(ctx, req.Target, req.Key, true, true)
	if err != nil {
		return classifyErr(req.ID, err)
	}
	resp := kvResponse{ID: req.ID, Status: "ok", Found: &found}
	if found {
		resp.Value = value
	}
	return resp
}

func (w *Worker) doCAS(ctx context.Context, req kvRequest) kvResponse {
	timeout := opTimeout(req.TimeoutMS)
	ctx, cancel := withTimeout(ctx, timeout)
	defer cancel()
	newVal := req.New
	if newVal == "" {
		newVal = req.Value
	}
	if err := w.ensureStream(ctx, req.Target, req.Key); err != nil {
		return classifyErr(req.ID, err)
	}
	for {
		if ctx.Err() != nil {
			return infoResp(req.ID, ctx.Err())
		}
		recs, err := w.readRecords(ctx, req.Target, req.Key, true, true)
		if err != nil {
			return classifyErr(req.ID, err)
		}
		found := len(recs) > 0
		cur := ""
		if found {
			cur = recs[len(recs)-1]
		}
		if found {
			if cur != req.Old {
				return kvResponse{ID: req.ID, Status: "fail", Error: "cas mismatch"}
			}
		} else if req.Old != "" {
			return kvResponse{ID: req.ID, Status: "fail", Error: "cas mismatch"}
		}
		err = w.appendAt(ctx, req.Target, req.Key, newVal, len(recs))
		if err == nil {
			return kvResponse{ID: req.ID, Status: "ok"}
		}
		if errors.Is(err, errSeqConflict) {
			continue
		}
		return classifyErr(req.ID, err)
	}
}

var (
	errSeqConflict = errors.New("stream seq conflict")
	errDefinite    = errors.New("definite failure")
)

func classifyErr(id int64, err error) kvResponse {
	if err == nil {
		return kvResponse{ID: id, Status: "ok"}
	}
	if errors.Is(err, errDefinite) {
		return failResp(id, err)
	}
	return infoResp(id, err)
}

func (w *Worker) ensureStream(ctx context.Context, target, key string) error {
	headers := map[string]string{"Content-Type": contentType}
	res, err := w.call(ctx, target, http.MethodPut, streamPath(key), nil, headers, true)
	if err != nil {
		return err
	}
	switch res.Status {
	case http.StatusOK, http.StatusCreated:
		return nil
	case http.StatusConflict:
		return fmt.Errorf("%w: create conflict", errDefinite)
	default:
		if res.Status >= 500 || res.Status == http.StatusRequestTimeout {
			return fmt.Errorf("create stream HTTP %d", res.Status)
		}
		if res.Status >= 400 {
			return fmt.Errorf("%w: create stream HTTP %d", errDefinite, res.Status)
		}
		return fmt.Errorf("create stream HTTP %d", res.Status)
	}
}

func (w *Worker) appendValue(ctx context.Context, target, key, value string, retrySeq bool) error {
	for {
		if ctx.Err() != nil {
			return ctx.Err()
		}
		recs, err := w.readRecords(ctx, target, key, true, true)
		if err != nil {
			return err
		}
		err = w.appendAt(ctx, target, key, value, len(recs))
		if err == nil {
			return nil
		}
		if retrySeq && errors.Is(err, errSeqConflict) {
			continue
		}
		return err
	}
}

func (w *Worker) appendAt(ctx context.Context, target, key, value string, seq int) error {
	headers := map[string]string{
		"Content-Type": contentType,
		"Stream-Seq":   formatSeq(seq),
	}
	res, err := w.call(ctx, target, http.MethodPost, streamPath(key), encodeRecord(value), headers, true)
	if err != nil {
		return err
	}
	switch res.Status {
	case http.StatusOK, http.StatusNoContent:
		return nil
	case http.StatusConflict:
		if strings.Contains(string(res.Body), "STREAM_SEQ_CONFLICT") || res.Header.Get("Stream-Last-Seq") != "" {
			return errSeqConflict
		}
		return fmt.Errorf("%w: append conflict HTTP 409", errDefinite)
	default:
		if res.Status >= 500 || res.Status == http.StatusRequestTimeout {
			return fmt.Errorf("append HTTP %d", res.Status)
		}
		if res.Status >= 400 {
			return fmt.Errorf("%w: append HTTP %d", errDefinite, res.Status)
		}
		return fmt.Errorf("append HTTP %d", res.Status)
	}
}

func (w *Worker) readKey(ctx context.Context, target, key string, leader, follow bool) (bool, string, error) {
	recs, err := w.readRecords(ctx, target, key, leader, follow)
	if err != nil {
		return false, "", err
	}
	if len(recs) == 0 {
		return false, "", nil
	}
	return true, recs[len(recs)-1], nil
}

func (w *Worker) readRecords(ctx context.Context, target, key string, leader, follow bool) ([]string, error) {
	q := localQuery
	if leader {
		q = leaderQuery
	}
	res, err := w.call(ctx, target, http.MethodGet, streamPath(key)+"?"+q, nil, nil, follow)
	if err != nil {
		return nil, err
	}
	switch res.Status {
	case http.StatusOK:
		return parseRecords(res.Body), nil
	case http.StatusNotFound:
		return nil, nil
	default:
		if res.Status >= 500 || res.Status == http.StatusRequestTimeout || res.Status == http.StatusServiceUnavailable {
			return nil, fmt.Errorf("read HTTP %d", res.Status)
		}
		if res.Status >= 400 {
			return nil, fmt.Errorf("%w: read HTTP %d", errDefinite, res.Status)
		}
		return nil, fmt.Errorf("read HTTP %d", res.Status)
	}
}

func (w *Worker) call(ctx context.Context, target, method, path string, body []byte, headers map[string]string, follow bool) (httpResult, error) {
	bases := w.bases(target)
	if len(bases) == 0 {
		return httpResult{}, fmt.Errorf("no ursula endpoints")
	}
	rawURL := bases[0] + path
	var last error
	for hop := 0; hop <= maxRedirects; hop++ {
		res, err := doHTTP(ctx, w.client, method, rawURL, body, headers)
		if err != nil {
			return httpResult{}, err
		}
		if res.Status != http.StatusTemporaryRedirect {
			return res, nil
		}
		if !follow {
			return res, nil
		}
		next, err := resolveRedirect(rawURL, res.Location)
		if err != nil {
			return httpResult{}, err
		}
		rawURL = next
		last = fmt.Errorf("too many redirects")
	}
	if last == nil {
		last = fmt.Errorf("too many redirects")
	}
	return httpResult{}, last
}

func (w *Worker) Ping(ctx context.Context, addr string) error {
	base := normalizeBase(addr)
	res, err := doHTTP(ctx, w.client, http.MethodGet, base+"/__ursula/ready", nil, nil)
	if err != nil {
		return err
	}
	if res.Status != http.StatusOK {
		return fmt.Errorf("ready HTTP %d", res.Status)
	}
	return nil
}

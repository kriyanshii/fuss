package main

import (
	"bufio"
	"bytes"
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"strconv"
	"strings"
	"sync"
	"time"
)

const (
	pipeProtocolVersion = 1
	defaultBucket       = "fuss_kv"
	defaultOpTimeoutMS  = 2000
	jsErrMsgNotFound    = 10037
	jsErrStreamNameUsed = 10058
	jsErrTimeout        = 10008
	jsErrNoQuorum       = 10023
	jsErrWrongLastSeq   = 10071
	jsErrRaftTimeout    = 10077
)

// Config is the natsworker process configuration.
type Config struct {
	Endpoints   []string
	Bucket      string
	ReadMode    string
	AckLog      string
	Monitors    []string
	DialTimeout time.Duration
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

type jsAPIError struct {
	Code        int    `json:"code"`
	ErrCode     int    `json:"err_code"`
	Description string `json:"description"`
}

type jsAPIResponse struct {
	Error   *jsAPIError `json:"error"`
	Stream  string      `json:"stream"`
	Seq     uint64      `json:"seq"`
	Config  *jsStreamConfig `json:"config"`
	Message *jsStoredMsg    `json:"message"`
}

type jsStreamConfig struct {
	Name              string   `json:"name"`
	Subjects          []string `json:"subjects"`
	MaxMsgsPerSubject int64    `json:"max_msgs_per_subject"`
	NumReplicas       int      `json:"num_replicas"`
	AllowDirect       bool     `json:"allow_direct"`
	AllowRollup       bool     `json:"allow_rollup_hdrs"`
	DenyDelete        bool     `json:"deny_delete"`
}

type jsStoredMsg struct {
	Subject string `json:"subject"`
	Seq     uint64 `json:"seq"`
	Data    string `json:"data"`
	Hdrs    string `json:"hdrs"`
}

type kvEntry struct {
	Found bool
	Value string
	Seq   uint64
}

// Worker is one pipe_kv JetStream KV client.
type Worker struct {
	cfg     Config
	mu      sync.Mutex
	conn    *natsConn
	connAt  string
	initAdd []string
}

func NewWorker(cfg Config) (*Worker, error) {
	if err := cfg.normalize(); err != nil {
		return nil, err
	}
	return &Worker{cfg: cfg}, nil
}

func (c *Config) normalize() error {
	c.Bucket = strings.TrimSpace(c.Bucket)
	if c.Bucket == "" {
		c.Bucket = defaultBucket
	}
	if !validBucket(c.Bucket) {
		return fmt.Errorf("invalid -bucket %q", c.Bucket)
	}
	mode := strings.ToLower(strings.TrimSpace(c.ReadMode))
	if mode == "" {
		mode = "leader"
	}
	if mode != "leader" && mode != "direct" {
		return fmt.Errorf("unsupported -read-mode %q (want leader or direct)", c.ReadMode)
	}
	c.ReadMode = mode
	if c.DialTimeout <= 0 {
		c.DialTimeout = defaultDialWait
	}
	c.Endpoints = cleanAddrs(c.Endpoints)
	c.Monitors = cleanAddrs(c.Monitors)
	return nil
}

func validBucket(s string) bool {
	if s == "" || len(s) > 64 {
		return false
	}
	for i := 0; i < len(s); i++ {
		ch := s[i]
		ok := (ch >= 'a' && ch <= 'z') || (ch >= 'A' && ch <= 'Z') || (ch >= '0' && ch <= '9') || ch == '_' || ch == '-'
		if !ok {
			return false
		}
	}
	return true
}

func cleanAddrs(in []string) []string {
	var out []string
	seen := map[string]struct{}{}
	for _, raw := range in {
		for _, part := range strings.Split(raw, ",") {
			part = strings.TrimSpace(part)
			part = strings.TrimPrefix(part, "nats://")
			if part == "" {
				continue
			}
			if _, ok := seen[part]; ok {
				continue
			}
			seen[part] = struct{}{}
			out = append(out, part)
		}
	}
	return out
}

func (w *Worker) Close() {
	w.mu.Lock()
	defer w.mu.Unlock()
	w.closeLocked()
}

func (w *Worker) closeLocked() {
	if w.conn != nil {
		_ = w.conn.Close()
		w.conn = nil
		w.connAt = ""
	}
}

func (w *Worker) streamName() string { return "KV_" + w.cfg.Bucket }

func (w *Worker) kvSubject(key string) string {
	return "$KV." + w.cfg.Bucket + "." + key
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
		w.mu.Lock()
		w.initAdd = cleanAddrs(req.Addrs)
		w.mu.Unlock()
		return kvResponse{ID: req.ID, Status: "ok", Protocol: pipeProtocolVersion}, false
	case "shutdown":
		w.Close()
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
	timeout := opTimeout(req.TimeoutMS)
	if err := w.ensureConn(req.Target, timeout); err != nil {
		return infoResp(req.ID, err)
	}
	if err := w.ensureBucket(timeout); err != nil {
		w.dropConn()
		return infoResp(req.ID, err)
	}
	ack, err := w.publishKV(req.Key, []byte(req.Value), nil, timeout)
	if err != nil {
		w.dropConn()
		return infoResp(req.ID, err)
	}
	if ack.Error != nil {
		if ambiguousJS(ack.Error) {
			w.dropConn()
			return infoResp(req.ID, fmt.Errorf("jetstream %d: %s", ack.Error.ErrCode, ack.Error.Description))
		}
		return kvResponse{ID: req.ID, Status: "fail", Error: ack.Error.Description}
	}
	if ack.Stream != w.streamName() || ack.Seq == 0 {
		w.dropConn()
		return infoResp(req.ID, fmt.Errorf("unexpected puback stream=%q seq=%d", ack.Stream, ack.Seq))
	}
	if err := w.recordAck(req.Key, req.Value); err != nil {
		return infoResp(req.ID, err)
	}
	return kvResponse{ID: req.ID, Status: "ok"}
}

func (w *Worker) doGet(ctx context.Context, req kvRequest) kvResponse {
	timeout := opTimeout(req.TimeoutMS)
	if err := w.ensureConn(req.Target, timeout); err != nil {
		return infoResp(req.ID, err)
	}
	if err := w.ensureBucket(timeout); err != nil {
		w.dropConn()
		return infoResp(req.ID, err)
	}
	entry, err := w.readKey(req.Key, timeout)
	if err != nil {
		w.dropConn()
		if ambiguousErr(err) {
			return infoResp(req.ID, err)
		}
		return kvResponse{ID: req.ID, Status: "fail", Error: err.Error()}
	}
	found := entry.Found
	resp := kvResponse{ID: req.ID, Status: "ok", Found: &found}
	if found {
		resp.Value = entry.Value
	}
	return resp
}

func (w *Worker) doCAS(ctx context.Context, req kvRequest) kvResponse {
	timeout := opTimeout(req.TimeoutMS)
	newVal := req.New
	if newVal == "" {
		newVal = req.Value
	}
	if err := w.ensureConn(req.Target, timeout); err != nil {
		return infoResp(req.ID, err)
	}
	if err := w.ensureBucket(timeout); err != nil {
		w.dropConn()
		return infoResp(req.ID, err)
	}
	entry, err := w.readKeyLeader(req.Key, timeout)
	if err != nil {
		w.dropConn()
		return infoResp(req.ID, err)
	}
	if entry.Found {
		if entry.Value != req.Old {
			return kvResponse{ID: req.ID, Status: "fail", Error: "cas mismatch"}
		}
	} else if req.Old != "" {
		return kvResponse{ID: req.ID, Status: "fail", Error: "cas mismatch"}
	}
	expected := uint64(0)
	if entry.Found {
		expected = entry.Seq
	}
	hdr := map[string]string{
		"Nats-Expected-Last-Subject-Sequence": strconv.FormatUint(expected, 10),
	}
	ack, err := w.publishKV(req.Key, []byte(newVal), hdr, timeout)
	if err != nil {
		w.dropConn()
		return infoResp(req.ID, err)
	}
	if ack.Error != nil {
		if ack.Error.ErrCode == jsErrWrongLastSeq {
			return kvResponse{ID: req.ID, Status: "fail", Error: ack.Error.Description}
		}
		if ambiguousJS(ack.Error) {
			w.dropConn()
			return infoResp(req.ID, fmt.Errorf("jetstream %d: %s", ack.Error.ErrCode, ack.Error.Description))
		}
		return kvResponse{ID: req.ID, Status: "fail", Error: ack.Error.Description}
	}
	if ack.Stream != w.streamName() || ack.Seq == 0 {
		w.dropConn()
		return infoResp(req.ID, fmt.Errorf("unexpected puback stream=%q seq=%d", ack.Stream, ack.Seq))
	}
	if err := w.recordAck(req.Key, newVal); err != nil {
		return infoResp(req.ID, err)
	}
	return kvResponse{ID: req.ID, Status: "ok"}
}

func (w *Worker) Ping() error {
	timeout := w.cfg.DialTimeout
	addrs := w.candidateAddrs("")
	if len(addrs) == 0 {
		return fmt.Errorf("no nats endpoints")
	}
	var last error
	for _, addr := range addrs {
		conn, err := dialNATS(addr, timeout)
		if err != nil {
			last = err
			continue
		}
		msg, err := conn.request("$JS.API.INFO", nil, nil, timeout)
		_ = conn.Close()
		if err != nil {
			last = err
			continue
		}
		var resp jsAPIResponse
		if err := json.Unmarshal(msg.Data, &resp); err != nil {
			last = err
			continue
		}
		if resp.Error != nil {
			last = fmt.Errorf("jetstream info: %s", resp.Error.Description)
			continue
		}
		return nil
	}
	if last == nil {
		last = fmt.Errorf("jetstream ping failed")
	}
	return last
}

func (w *Worker) EnsureBucket() error {
	timeout := w.cfg.DialTimeout
	if timeout < 5*time.Second {
		timeout = 5 * time.Second
	}
	if err := w.ensureConn("", timeout); err != nil {
		return err
	}
	defer w.Close()
	return w.ensureBucket(timeout)
}

func (w *Worker) WaitBucket() error {
	timeout := w.cfg.DialTimeout
	deadline := time.Now().Add(15 * time.Second)
	var last error
	for time.Now().Before(deadline) {
		if err := w.ensureConn("", timeout); err != nil {
			last = err
			time.Sleep(100 * time.Millisecond)
			continue
		}
		_, err := w.streamInfo(timeout)
		w.Close()
		if err == nil {
			return nil
		}
		last = err
		time.Sleep(100 * time.Millisecond)
	}
	if last == nil {
		last = fmt.Errorf("stream %s not found", w.streamName())
	}
	return last
}

func (w *Worker) ensureConn(target string, timeout time.Duration) error {
	w.mu.Lock()
	defer w.mu.Unlock()
	if w.conn != nil {
		select {
		case <-w.conn.closed:
			w.closeLocked()
		default:
			if target == "" || w.connAt == stripNATS(target) {
				return nil
			}
			w.closeLocked()
		}
	}
	var last error
	for _, addr := range w.candidateAddrsLocked(target) {
		conn, err := dialNATS(addr, minDuration(timeout, w.cfg.DialTimeout))
		if err != nil {
			last = err
			continue
		}
		w.conn = conn
		w.connAt = addr
		return nil
	}
	if last == nil {
		last = fmt.Errorf("no nats endpoints")
	}
	return last
}

func (w *Worker) dropConn() {
	w.mu.Lock()
	defer w.mu.Unlock()
	w.closeLocked()
}

func (w *Worker) candidateAddrs(target string) []string {
	w.mu.Lock()
	defer w.mu.Unlock()
	return w.candidateAddrsLocked(target)
}

func (w *Worker) candidateAddrsLocked(target string) []string {
	var out []string
	add := func(a string) {
		a = stripNATS(a)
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
	// Prefer configured NATS endpoints. pipe_kv read-back targets may be the
	// HTTP bridge proxies, which do not speak the NATS client protocol.
	for _, a := range w.cfg.Endpoints {
		add(a)
	}
	add(target)
	for _, a := range w.initAdd {
		add(a)
	}
	return out
}

func stripNATS(addr string) string {
	addr = strings.TrimSpace(addr)
	addr = strings.TrimPrefix(addr, "nats://")
	return addr
}

func (w *Worker) ensureBucket(timeout time.Duration) error {
	cfg := map[string]any{
		"name":                 w.streamName(),
		"subjects":             []string{"$KV." + w.cfg.Bucket + ".*"},
		"retention":            "limits",
		"storage":              "file",
		"max_msgs_per_subject": 1,
		"discard":              "new",
		"num_replicas":         3,
		"allow_rollup_hdrs":    true,
		"allow_direct":         true,
		"deny_delete":          true,
	}
	body, err := json.Marshal(cfg)
	if err != nil {
		return err
	}
	resp, err := w.api("$JS.API.STREAM.CREATE."+w.streamName(), body, timeout)
	if err != nil {
		return err
	}
	if resp.Error == nil {
		return w.checkStreamConfig(resp.Config)
	}
	if resp.Error.ErrCode == jsErrStreamNameUsed || strings.Contains(strings.ToLower(resp.Error.Description), "stream name already in use") {
		info, ierr := w.streamInfo(timeout)
		if ierr != nil {
			return ierr
		}
		return w.checkStreamConfig(info.Config)
	}
	if ambiguousJS(resp.Error) {
		return fmt.Errorf("jetstream %d: %s", resp.Error.ErrCode, resp.Error.Description)
	}
	return fmt.Errorf("stream create: %s", resp.Error.Description)
}

func (w *Worker) streamInfo(timeout time.Duration) (jsAPIResponse, error) {
	resp, err := w.api("$JS.API.STREAM.INFO."+w.streamName(), nil, timeout)
	if err != nil {
		return jsAPIResponse{}, err
	}
	if resp.Error != nil {
		return resp, fmt.Errorf("stream info: %s", resp.Error.Description)
	}
	return resp, nil
}

func (w *Worker) checkStreamConfig(cfg *jsStreamConfig) error {
	if cfg == nil {
		return nil
	}
	if cfg.Name != "" && cfg.Name != w.streamName() {
		return fmt.Errorf("stream name %q, want %s", cfg.Name, w.streamName())
	}
	if cfg.NumReplicas != 0 && cfg.NumReplicas != 3 {
		return fmt.Errorf("stream replicas %d, want 3", cfg.NumReplicas)
	}
	return nil
}

func (w *Worker) publishKV(key string, payload []byte, hdr map[string]string, timeout time.Duration) (jsAPIResponse, error) {
	msg, err := w.request(w.kvSubject(key), payload, hdr, timeout)
	if err != nil {
		return jsAPIResponse{}, err
	}
	var ack jsAPIResponse
	if err := json.Unmarshal(msg.Data, &ack); err != nil {
		return jsAPIResponse{}, fmt.Errorf("puback json: %w", err)
	}
	return ack, nil
}

func (w *Worker) readKey(key string, timeout time.Duration) (kvEntry, error) {
	if w.cfg.ReadMode == "direct" {
		return w.readKeyDirect(key, timeout)
	}
	return w.readKeyLeader(key, timeout)
}

func (w *Worker) readKeyLeader(key string, timeout time.Duration) (kvEntry, error) {
	body, _ := json.Marshal(map[string]string{"last_by_subj": w.kvSubject(key)})
	resp, err := w.api("$JS.API.STREAM.MSG.GET."+w.streamName(), body, timeout)
	if err != nil {
		return kvEntry{}, err
	}
	if resp.Error != nil {
		if resp.Error.ErrCode == jsErrMsgNotFound || resp.Error.Code == 404 {
			return kvEntry{}, nil
		}
		if ambiguousJS(resp.Error) {
			return kvEntry{}, fmt.Errorf("jetstream %d: %s", resp.Error.ErrCode, resp.Error.Description)
		}
		return kvEntry{}, fmt.Errorf("msg get: %s", resp.Error.Description)
	}
	if resp.Message == nil {
		return kvEntry{}, nil
	}
	return decodeStored(*resp.Message)
}

func (w *Worker) readKeyDirect(key string, timeout time.Duration) (kvEntry, error) {
	subj := "$JS.API.DIRECT.GET." + w.streamName() + "." + w.kvSubject(key)
	msg, err := w.request(subj, nil, nil, timeout)
	if err != nil {
		return kvEntry{}, err
	}
	if msg.Status == 404 {
		return kvEntry{}, nil
	}
	if op := headerValue(msg.Header, "KV-Operation"); op == "DEL" || op == "PURGE" {
		return kvEntry{}, nil
	}
	return kvEntry{Found: true, Value: string(msg.Data), Seq: parseSeq(headerValue(msg.Header, "Nats-Sequence"))}, nil
}

func decodeStored(msg jsStoredMsg) (kvEntry, error) {
	if msg.Hdrs != "" {
		raw, err := base64.StdEncoding.DecodeString(msg.Hdrs)
		if err != nil {
			return kvEntry{}, fmt.Errorf("hdrs base64: %w", err)
		}
		hdr, _ := parseNATSHeaders(raw)
		if op := headerValue(hdr, "KV-Operation"); op == "DEL" || op == "PURGE" {
			return kvEntry{}, nil
		}
	}
	var data []byte
	if msg.Data != "" {
		decoded, err := base64.StdEncoding.DecodeString(msg.Data)
		if err != nil {
			return kvEntry{}, fmt.Errorf("data base64: %w", err)
		}
		data = decoded
	}
	return kvEntry{Found: true, Value: string(data), Seq: msg.Seq}, nil
}

func (w *Worker) api(subject string, payload []byte, timeout time.Duration) (jsAPIResponse, error) {
	msg, err := w.request(subject, payload, nil, timeout)
	if err != nil {
		return jsAPIResponse{}, err
	}
	var resp jsAPIResponse
	if err := json.Unmarshal(msg.Data, &resp); err != nil {
		return jsAPIResponse{}, fmt.Errorf("api json: %w", err)
	}
	return resp, nil
}

func (w *Worker) request(subject string, payload []byte, hdr map[string]string, timeout time.Duration) (natsMsg, error) {
	w.mu.Lock()
	conn := w.conn
	w.mu.Unlock()
	if conn == nil {
		return natsMsg{}, errNATSClosed
	}
	headroom := timeout - 150*time.Millisecond
	if headroom < 200*time.Millisecond {
		headroom = timeout
	}
	return conn.request(subject, payload, hdr, headroom)
}

func (w *Worker) recordAck(key, value string) error {
	if w.cfg.AckLog == "" {
		return nil
	}
	if strings.ContainsAny(key, " \n") || strings.ContainsAny(value, "\n") {
		return fmt.Errorf("ack log cannot record key %q", key)
	}
	w.mu.Lock()
	defer w.mu.Unlock()
	f, err := os.OpenFile(w.cfg.AckLog, os.O_CREATE|os.O_APPEND|os.O_WRONLY, 0o644)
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

func opTimeout(ms int64) time.Duration {
	if ms <= 0 {
		ms = defaultOpTimeoutMS
	}
	return time.Duration(ms) * time.Millisecond
}

func minDuration(a, b time.Duration) time.Duration {
	if a <= 0 {
		return b
	}
	if b <= 0 || a < b {
		return a
	}
	return b
}

func ambiguousJS(err *jsAPIError) bool {
	if err == nil {
		return false
	}
	switch err.ErrCode {
	case jsErrTimeout, jsErrNoQuorum, jsErrRaftTimeout:
		return true
	}
	if err.Code == 503 || err.Code == 408 {
		return true
	}
	return false
}

func ambiguousErr(err error) bool {
	if err == nil {
		return false
	}
	if errors.Is(err, errNATSTimeout) || errors.Is(err, errNATSClosed) || errors.Is(err, errNoResponders) || errors.Is(err, io.EOF) {
		return true
	}
	msg := strings.ToLower(err.Error())
	if strings.Contains(msg, "timeout") || strings.Contains(msg, "eof") || strings.Contains(msg, "connection reset") || strings.Contains(msg, "broken pipe") {
		return true
	}
	// readKey wraps quorum errors as "jetstream 10008: ...".
	return strings.Contains(msg, "jetstream 10008") || strings.Contains(msg, "jetstream 10023") || strings.Contains(msg, "jetstream 10077") || strings.Contains(msg, "no responders")
}

func headerValue(hdr map[string]string, key string) string {
	if hdr == nil {
		return ""
	}
	if v, ok := hdr[key]; ok {
		return v
	}
	for k, v := range hdr {
		if strings.EqualFold(k, key) {
			return v
		}
	}
	return ""
}

func parseSeq(s string) uint64 {
	n, _ := strconv.ParseUint(s, 10, 64)
	return n
}

func infoResp(id int64, err error) kvResponse {
	msg := ""
	if err != nil {
		msg = err.Error()
	}
	return kvResponse{ID: id, Status: "info", Error: msg}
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

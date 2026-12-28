package main

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"strings"
	"sync"
	"sync/atomic"
	"time"
)

const (
	pipeProtocolVersion = 1
	defaultQueue        = "fuss-durable"
	defaultUser         = "fuss"
	defaultPassword     = "fuss-pass"
	defaultVHost        = "/"
	defaultDialWait     = 2 * time.Second
)

type Config struct {
	Endpoints   []string
	Queue       string
	User        string
	Password    string
	VHost       string
	AckLog      string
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

type Worker struct {
	cfg     Config
	mu      sync.Mutex
	conn    *amqpConn
	connAt  string
	initAdd []string
	seq     atomic.Uint64
	rr      atomic.Uint64
}

func NewWorker(cfg Config) (*Worker, error) {
	if err := cfg.normalize(); err != nil {
		return nil, err
	}
	return &Worker{cfg: cfg}, nil
}

func (c *Config) normalize() error {
	c.Queue = strings.TrimSpace(c.Queue)
	if c.Queue == "" {
		c.Queue = defaultQueue
	}
	c.User = strings.TrimSpace(c.User)
	if c.User == "" {
		c.User = defaultUser
	}
	if c.Password == "" {
		c.Password = defaultPassword
	}
	c.VHost = strings.TrimSpace(c.VHost)
	if c.VHost == "" {
		c.VHost = defaultVHost
	}
	if c.DialTimeout <= 0 {
		c.DialTimeout = defaultDialWait
	}
	c.Endpoints = cleanAddrs(c.Endpoints)
	return nil
}

func cleanAddrs(in []string) []string {
	var out []string
	seen := map[string]struct{}{}
	for _, raw := range in {
		for _, part := range strings.Split(raw, ",") {
			part = strings.TrimSpace(part)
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
		resp, exitNow := w.handle(req)
		if err := writeNDJSONLine(bw, resp); err != nil {
			return err
		}
		if exitNow {
			return nil
		}
	}
}

func (w *Worker) handle(req kvRequest) (kvResponse, bool) {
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
		return w.doPut(req), false
	case "get":
		return w.doGet(req), false
	case "cas":
		return w.doCAS(req), false
	default:
		return kvResponse{ID: req.ID, Status: "fail", Error: "unsupported op"}, false
	}
}

func (w *Worker) Ping() error {
	return w.ensureConn("", w.cfg.DialTimeout)
}

func (w *Worker) EnsureQueue() error {
	if err := w.ensureConn("", w.cfg.DialTimeout); err != nil {
		return err
	}
	w.mu.Lock()
	defer w.mu.Unlock()
	if w.conn == nil {
		return errAMQPClosed
	}
	return w.conn.declareQueue(w.cfg.Queue, w.cfg.DialTimeout)
}

func (w *Worker) doPut(req kvRequest) kvResponse {
	timeout := opTimeout(req.TimeoutMS)
	if err := w.ensureConn(req.Target, timeout); err != nil {
		return infoResp(req.ID, err)
	}
	seq := w.seq.Add(1)
	body := encodePayload(req.Key, seq, req.Value)
	w.mu.Lock()
	conn := w.conn
	w.mu.Unlock()
	if conn == nil {
		return infoResp(req.ID, errAMQPClosed)
	}
	if err := conn.publishConfirm(w.cfg.Queue, body, timeout); err != nil {
		w.dropConn()
		if errors.Is(err, errAMQPNack) {
			return kvResponse{ID: req.ID, Status: "fail", Error: err.Error()}
		}
		return infoResp(req.ID, err)
	}
	if err := w.recordAck(req.Key, req.Value); err != nil {
		return infoResp(req.ID, err)
	}
	return kvResponse{ID: req.ID, Status: "ok"}
}

func (w *Worker) doGet(req kvRequest) kvResponse {
	timeout := opTimeout(req.TimeoutMS)
	if err := w.ensureConn(req.Target, timeout); err != nil {
		return infoResp(req.ID, err)
	}
	found, value, err := w.lookup(req.Key, timeout)
	if err != nil {
		w.dropConn()
		return infoResp(req.ID, err)
	}
	resp := kvResponse{ID: req.ID, Status: "ok", Found: &found}
	if found {
		resp.Value = value
	}
	return resp
}

func (w *Worker) doCAS(req kvRequest) kvResponse {
	timeout := opTimeout(req.TimeoutMS)
	newVal := req.New
	if newVal == "" {
		newVal = req.Value
	}
	if err := w.ensureConn(req.Target, timeout); err != nil {
		return infoResp(req.ID, err)
	}
	found, value, err := w.lookup(req.Key, timeout)
	if err != nil {
		w.dropConn()
		return infoResp(req.ID, err)
	}
	if found {
		if value != req.Old {
			return kvResponse{ID: req.ID, Status: "fail", Error: "cas mismatch"}
		}
	} else if req.Old != "" {
		return kvResponse{ID: req.ID, Status: "fail", Error: "cas mismatch"}
	}
	req.Value = newVal
	return w.doPut(req)
}

func (w *Worker) lookup(key string, timeout time.Duration) (bool, string, error) {
	entries, err := w.scanQueue(timeout)
	if err != nil {
		return false, "", err
	}
	value, ok := entries[key]
	return ok, value, nil
}

type scannedWrite struct {
	Key   string
	Value string
}

func (w *Worker) scanQueue(timeout time.Duration) (map[string]string, error) {
	entries, _, err := w.scanMessages(timeout)
	if err != nil {
		return nil, err
	}
	latest := map[string]string{}
	for _, entry := range entries {
		latest[entry.Key] = entry.Value
	}
	return latest, nil
}

func (w *Worker) scanMessages(timeout time.Duration) ([]scannedWrite, int, error) {
	w.mu.Lock()
	conn := w.conn
	w.mu.Unlock()
	if conn == nil {
		return nil, 0, errAMQPClosed
	}
	var entries []scannedWrite
	var tags []uint64
	scanned := 0
	for {
		del, err := conn.get(w.cfg.Queue, timeout)
		if err != nil {
			_ = requeueAll(conn, tags, timeout)
			return nil, scanned, err
		}
		if del.Empty {
			break
		}
		scanned++
		tags = append(tags, del.Tag)
		key, _, value, ok := decodePayload(del.Body)
		if ok {
			entries = append(entries, scannedWrite{Key: key, Value: value})
		}
	}
	if err := requeueAll(conn, tags, timeout); err != nil {
		return nil, scanned, err
	}
	return entries, scanned, nil
}

func requeueAll(conn *amqpConn, tags []uint64, timeout time.Duration) error {
	for _, tag := range tags {
		if err := conn.nackRequeue(tag, timeout); err != nil {
			return err
		}
	}
	return nil
}

func (w *Worker) ensureConn(target string, timeout time.Duration) error {
	w.mu.Lock()
	defer w.mu.Unlock()
	addrs := w.dialOrder(target)
	if len(addrs) == 0 {
		return errors.New("no amqp endpoints")
	}
	if w.conn != nil && w.connAt != "" {
		if err := w.conn.declareQueue(w.cfg.Queue, timeout); err == nil {
			return nil
		}
		w.closeLocked()
	}
	var last error
	for _, addr := range addrs {
		conn, err := dialAMQP(addr, w.cfg.User, w.cfg.Password, w.cfg.VHost, timeout)
		if err != nil {
			last = err
			continue
		}
		if err := conn.declareQueue(w.cfg.Queue, timeout); err != nil {
			_ = conn.Close()
			last = err
			continue
		}
		w.conn = conn
		w.connAt = addr
		return nil
	}
	if last == nil {
		last = errors.New("amqp dial failed")
	}
	return last
}

func (w *Worker) dialOrder(target string) []string {
	var addrs []string
	if target != "" {
		addrs = append(addrs, target)
	}
	addrs = append(addrs, w.initAdd...)
	addrs = append(addrs, w.cfg.Endpoints...)
	addrs = cleanAddrs(addrs)
	if len(addrs) <= 1 {
		return addrs
	}
	start := int(w.rr.Add(1)-1) % len(addrs)
	out := make([]string, 0, len(addrs))
	out = append(out, addrs[start:]...)
	out = append(out, addrs[:start]...)
	if target != "" {
		return cleanAddrs(append([]string{target}, out...))
	}
	return out
}

func (w *Worker) dropConn() {
	w.mu.Lock()
	defer w.mu.Unlock()
	w.closeLocked()
}

func (w *Worker) recordAck(key, value string) error {
	if w.cfg.AckLog == "" {
		return nil
	}
	f, err := os.OpenFile(w.cfg.AckLog, os.O_CREATE|os.O_WRONLY|os.O_APPEND, 0o644)
	if err != nil {
		return err
	}
	defer f.Close()
	_, err = fmt.Fprintf(f, "%s %s\n", key, value)
	return err
}

func encodePayload(key string, seq uint64, value string) []byte {
	return []byte(fmt.Sprintf("%s:%d:%s", key, seq, value))
}

func decodePayload(body []byte) (string, uint64, string, bool) {
	parts := strings.SplitN(string(body), ":", 3)
	if len(parts) != 3 || parts[0] == "" {
		return "", 0, "", false
	}
	var seq uint64
	for i := 0; i < len(parts[1]); i++ {
		ch := parts[1][i]
		if ch < '0' || ch > '9' {
			return "", 0, "", false
		}
		seq = seq*10 + uint64(ch-'0')
	}
	return parts[0], seq, parts[2], true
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

package main

import (
	"bufio"
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math"
	"net"
	"os"
	"sort"
	"strconv"
	"strings"
	"time"
)

const (
	pipeProtocolVersion = 1
	defaultOpTimeoutMS  = 2000
	defaultDatabaseName = "fuss_dolt"
)

// Config configures the Dolt/MySQL pipe_op worker.
type Config struct {
	Host        string
	Port        int
	User        string
	Password    string
	Database    string
	Isolation   string
	DialTimeout time.Duration
	AckLog      string
}

func (c *Config) normalize() error {
	iso := strings.ToUpper(strings.TrimSpace(c.Isolation))
	if iso == "" {
		iso = "SERIALIZABLE"
	}
	iso = strings.Join(strings.Fields(iso), " ")
	switch iso {
	case "READ UNCOMMITTED", "READ COMMITTED", "REPEATABLE READ", "SERIALIZABLE":
		c.Isolation = iso
	default:
		return fmt.Errorf("unsupported -isolation %q (want READ UNCOMMITTED, READ COMMITTED, REPEATABLE READ, or SERIALIZABLE)", c.Isolation)
	}

	if c.Port < 0 || c.Port > 65535 {
		return fmt.Errorf("invalid -port %d", c.Port)
	}
	if c.DialTimeout <= 0 {
		c.DialTimeout = 5 * time.Second
	}
	if c.User == "" {
		c.User = "root"
	}
	if c.Database != "" && !validIdentifier(c.Database) {
		return fmt.Errorf("invalid -database identifier %q", c.Database)
	}
	return nil
}

func validIdentifier(s string) bool {
	if s == "" || len(s) > 64 {
		return false
	}
	for i := 0; i < len(s); i++ {
		ch := s[i]
		isLetter := (ch >= 'a' && ch <= 'z') || (ch >= 'A' && ch <= 'Z') || ch == '_'
		isDigit := ch >= '0' && ch <= '9'
		if i == 0 && !isLetter {
			return false
		}
		if !isLetter && !isDigit {
			return false
		}
	}
	return true
}

func (c Config) explicitAddr() string {
	if c.Port > 0 {
		host := strings.TrimSpace(c.Host)
		if host == "" {
			host = "127.0.0.1"
		}
		return net.JoinHostPort(host, strconv.Itoa(c.Port))
	}
	return ""
}

func (c Config) dbName() string {
	if c.Database != "" {
		return c.Database
	}
	return defaultDatabaseName
}

func (c Config) createDBStatement() string {
	return "CREATE DATABASE IF NOT EXISTS " + c.dbName()
}

func (c Config) useDBStatement() string {
	return "USE " + c.dbName()
}

func (c Config) createTableStatement() string {
	return "CREATE TABLE IF NOT EXISTS list_state (k INT NOT NULL, vals TEXT NOT NULL, PRIMARY KEY (k))"
}

func (c Config) setIsolationStatement() string {
	return "SET SESSION TRANSACTION ISOLATION LEVEL " + c.Isolation
}

// PipeRequest is one host-to-worker NDJSON command (pipe_op protocol v1).
type PipeRequest struct {
	ID        int64           `json:"id"`
	Op        string          `json:"op"`
	WorkerID  int             `json:"worker_id,omitempty"`
	Addrs     []string        `json:"addrs,omitempty"`
	Target    string          `json:"target,omitempty"`
	Mops      json.RawMessage `json:"mops,omitempty"`
	TimeoutMS int64           `json:"timeout_ms,omitempty"`
}

// PipeResponse is one worker-to-host NDJSON reply (pipe_op protocol v1).
type PipeResponse struct {
	ID       int64           `json:"id"`
	Status   string          `json:"status"`
	Protocol int             `json:"protocol,omitempty"`
	Mops     json.RawMessage `json:"mops,omitempty"`
	Error    string          `json:"error,omitempty"`
}

type parsedMop struct {
	kind      string
	rawKey    json.RawMessage
	sqlKey    int64
	appendVal int64
}

// Worker owns one persistent MySQL v10 TCP connection for a pipe_op slot.
type Worker struct {
	cfg               Config
	conn              *MySQLConn
	connAddr          string
	defaultAddr       string
	reportedIsolation string
}

func NewWorker(cfg Config) (*Worker, error) {
	if err := cfg.normalize(); err != nil {
		return nil, err
	}
	return &Worker{cfg: cfg}, nil
}

func (w *Worker) Close() {
	if w.conn != nil {
		_ = w.conn.Close()
		w.conn = nil
		w.connAddr = ""
	}
}

// InitSchema connects, creates fuss_dolt and list_state if needed, and closes cleanly.
func (w *Worker) InitSchema() error {
	addr := w.resolveAddr("")
	if err := w.ensureConn(addr, w.cfg.DialTimeout); err != nil {
		return err
	}
	defer w.Close()
	return nil
}

// Ping connects, runs SELECT 1, and closes cleanly.
func (w *Worker) Ping() error {
	return w.pingDatabase(w.cfg.Database)
}

// pingDatabase connects with the given schema name (empty skips handshake DB)
// and runs SELECT 1.
func (w *Worker) pingDatabase(database string) error {
	addr := w.resolveAddr("")
	conn, err := DialMySQL(addr, w.cfg.User, w.cfg.Password, database, w.cfg.DialTimeout)
	if err != nil {
		return err
	}
	defer conn.Close()
	_, err = conn.Query("SELECT 1", time.Now().Add(w.cfg.DialTimeout))
	return err
}

func (w *Worker) resolveAddr(target string) string {
	if addr := w.cfg.explicitAddr(); addr != "" {
		return addr
	}
	if t := strings.TrimSpace(target); t != "" {
		return t
	}
	if w.defaultAddr != "" {
		return w.defaultAddr
	}
	host := strings.TrimSpace(w.cfg.Host)
	if host == "" {
		host = "127.0.0.1"
	}
	return net.JoinHostPort(host, "3306")
}

func (w *Worker) ensureConn(addr string, timeout time.Duration) error {
	if w.conn != nil && w.connAddr == addr {
		return nil
	}
	w.Close()
	if timeout <= 0 {
		timeout = w.cfg.DialTimeout
	}
	deadline := time.Now().Add(timeout)

	// Handshake without a schema so a power_cut rollback of fuss_dolt cannot
	// fail reconnect with ERROR 1049 before CREATE DATABASE runs.
	conn, err := DialMySQL(addr, w.cfg.User, w.cfg.Password, "", timeout)
	if err != nil {
		return err
	}

	w.conn = conn
	w.connAddr = addr
	if err := w.ensureSchemaAndIsolation(deadline); err != nil {
		w.Close()
		return err
	}
	return nil
}

func (w *Worker) ensureConnWithBackoff(addr string, deadline time.Time) error {
	if w.conn != nil && w.connAddr == addr {
		return nil
	}
	capDeadline := time.Now().Add(250 * time.Millisecond)
	if deadline.Before(capDeadline) {
		capDeadline = deadline
	}
	var lastErr error
	for {
		rem := time.Until(capDeadline)
		if rem <= 0 {
			if lastErr != nil {
				return lastErr
			}
			return errors.New("mysql dial: deadline exceeded")
		}
		err := w.ensureConn(addr, rem)
		if err == nil {
			return nil
		}
		lastErr = err
		sleep := 50 * time.Millisecond
		if rem = time.Until(capDeadline); rem <= sleep {
			return lastErr
		}
		time.Sleep(sleep)
	}
}

func (w *Worker) ensureSchemaAndIsolation(deadline time.Time) error {
	if _, err := w.conn.Query(w.cfg.createDBStatement(), deadline); err != nil && !isConcurrentDDLError(err) {
		return err
	}
	if _, err := w.conn.Query(w.cfg.useDBStatement(), deadline); err != nil {
		return err
	}
	var lastErr error
	for attempt := 0; attempt < 5; attempt++ {
		_, err := w.conn.Query(w.cfg.createTableStatement(), deadline)
		if err == nil {
			lastErr = nil
			break
		}
		if isConcurrentDDLError(err) {
			lastErr = nil
			if time.Now().Before(deadline) {
				time.Sleep(20 * time.Millisecond)
				continue
			}
			break
		}
		lastErr = err
		break
	}
	if lastErr != nil {
		return lastErr
	}
	if _, err := w.conn.Query(w.cfg.setIsolationStatement(), deadline); err != nil {
		return err
	}
	qres, err := w.conn.Query("SELECT @@transaction_isolation", deadline)
	if err != nil {
		return err
	}
	if len(qres.Rows) > 0 && len(qres.Rows[0]) > 0 {
		w.reportedIsolation = strings.TrimSpace(qres.Rows[0][0])
		fmt.Fprintf(os.Stderr, "doltworker: session @@transaction_isolation=%s (requested=%s)\n", w.reportedIsolation, w.cfg.Isolation)
	}
	return nil
}

// Run serves pipe_op NDJSON requests from r and writes replies to out until
// shutdown, EOF, or ctx cancellation.
func (w *Worker) Run(ctx context.Context, r io.Reader, out io.Writer) error {
	defer w.Close()
	if ctx.Err() != nil {
		return nil
	}
	br := bufio.NewReaderSize(r, 64*1024)
	bw := bufio.NewWriterSize(out, 64*1024)

	type lineResult struct {
		line []byte
		err  error
	}
	lines := make(chan lineResult, 1)
	go func() {
		for {
			line, err := readNDJSONLine(br)
			lines <- lineResult{line: line, err: err}
			if err != nil {
				return
			}
		}
	}()

	for {
		var res lineResult
		select {
		case <-ctx.Done():
			return nil
		case res = <-lines:
		}
		if res.err != nil {
			if errors.Is(res.err, io.EOF) {
				if len(bytes.TrimSpace(res.line)) == 0 {
					return nil
				}
			} else {
				return res.err
			}
		}
		trimmed := bytes.TrimSpace(res.line)
		if len(trimmed) == 0 {
			if errors.Is(res.err, io.EOF) {
				return nil
			}
			continue
		}

		var req PipeRequest
		if err := json.Unmarshal(trimmed, &req); err != nil {
			return fmt.Errorf("invalid request json: %w", err)
		}

		resp, exitNow := w.handleRequest(req)
		if err := writeNDJSONLine(bw, resp); err != nil {
			return err
		}
		if exitNow || errors.Is(res.err, io.EOF) {
			return nil
		}
	}
}

func (w *Worker) handleRequest(req PipeRequest) (PipeResponse, bool) {
	switch req.Op {
	case "init":
		return w.handleInit(req), false
	case "shutdown":
		w.Close()
		return PipeResponse{ID: req.ID, Status: "ok"}, true
	case "txn":
		return w.handleTxn(req), false
	default:
		return PipeResponse{
			ID:     req.ID,
			Status: "fail",
			Error:  fmt.Sprintf("unsupported op %q", req.Op),
		}, false
	}
}

func (w *Worker) handleInit(req PipeRequest) PipeResponse {
	if len(req.Addrs) > 0 {
		idx := req.WorkerID % len(req.Addrs)
		if idx < 0 {
			idx = 0
		}
		w.defaultAddr = strings.TrimSpace(req.Addrs[idx])
	}
	addr := w.resolveAddr("")
	timeout := w.cfg.DialTimeout
	if req.TimeoutMS > 0 {
		timeout = time.Duration(req.TimeoutMS) * time.Millisecond
	}
	deadline := time.Now().Add(timeout)
	if err := w.ensureConn(addr, timeout); err != nil {
		fmt.Fprintf(os.Stderr, "doltworker init connect (%s): %v\n", addr, err)
		return PipeResponse{ID: req.ID, Status: "fail", Error: err.Error()}
	}
	if err := w.ensureSchemaAndIsolation(deadline); err != nil {
		fmt.Fprintf(os.Stderr, "doltworker init schema (%s): %v\n", addr, err)
		w.Close()
		return PipeResponse{ID: req.ID, Status: "fail", Error: err.Error()}
	}
	return PipeResponse{
		ID:       req.ID,
		Status:   "ok",
		Protocol: pipeProtocolVersion,
	}
}

func (w *Worker) handleTxn(req PipeRequest) PipeResponse {
	mops, err := parseMops(req.Mops)
	if err != nil {
		return PipeResponse{ID: req.ID, Status: "fail", Error: err.Error()}
	}

	timeoutMS := req.TimeoutMS
	if timeoutMS <= 0 {
		timeoutMS = defaultOpTimeoutMS
	}
	timeout := time.Duration(timeoutMS) * time.Millisecond
	margin := timeout / 5
	if margin > 250*time.Millisecond {
		margin = 250 * time.Millisecond
	}
	internalTimeout := timeout - margin
	if internalTimeout < 20*time.Millisecond {
		internalTimeout = timeout
	}
	deadline := time.Now().Add(internalTimeout)
	addr := w.resolveAddr(req.Target)

	infoResp := func(cause error) PipeResponse {
		w.reconnectAfterError(addr, deadline)
		nullMops, _ := encodeMopsNull(mops)
		return PipeResponse{
			ID:     req.ID,
			Status: "info",
			Mops:   nullMops,
			Error:  cause.Error(),
		}
	}

	if err := w.ensureConnWithBackoff(addr, deadline); err != nil {
		return infoResp(err)
	}

	if _, err := w.conn.Query("BEGIN", deadline); err != nil {
		if isMissingAcknowledgedSchema(err) {
			return infoResp(err)
		}
		if _, isMySQL := asMySQLError(err); isMySQL {
			w.rollbackBestEffort(deadline)
			return PipeResponse{ID: req.ID, Status: "fail", Error: err.Error()}
		}
		return infoResp(err)
	}

	reads := make([][]int64, len(mops))
	for i, mop := range mops {
		switch mop.kind {
		case "r":
			sql := fmt.Sprintf("SELECT vals FROM list_state WHERE k = %d", mop.sqlKey)
			qres, err := w.conn.Query(sql, deadline)
			if err != nil {
				if isMissingAcknowledgedSchema(err) {
					return infoResp(err)
				}
				if _, isMySQL := asMySQLError(err); isMySQL {
					w.rollbackBestEffort(deadline)
					return PipeResponse{ID: req.ID, Status: "fail", Error: err.Error()}
				}
				return infoResp(err)
			}
			vals, perr := decodeListStateRows(qres.Rows, qres.Nulls)
			if perr != nil {
				w.rollbackBestEffort(deadline)
				return infoResp(perr)
			}
			reads[i] = vals

		case "append":
			sql := fmt.Sprintf(
				"INSERT INTO list_state (k, vals) VALUES (%d, '%d') ON DUPLICATE KEY UPDATE vals = CONCAT(vals, ',', VALUES(vals))",
				mop.sqlKey, mop.appendVal,
			)
			if _, err := w.conn.Query(sql, deadline); err != nil {
				if isMissingAcknowledgedSchema(err) {
					return infoResp(err)
				}
				if _, isMySQL := asMySQLError(err); isMySQL {
					w.rollbackBestEffort(deadline)
					return PipeResponse{ID: req.ID, Status: "fail", Error: err.Error()}
				}
				return infoResp(err)
			}
		}
	}

	if _, err := w.conn.Query("COMMIT", deadline); err != nil {
		if isConflictError(err) {
			w.rollbackBestEffort(deadline)
			return PipeResponse{ID: req.ID, Status: "fail", Error: err.Error()}
		}
		return infoResp(err)
	}

	outMops, err := encodeMopsOK(mops, reads)
	if err != nil {
		return PipeResponse{ID: req.ID, Status: "info", Error: err.Error()}
	}
	if w.cfg.AckLog != "" {
		if logErr := appendAckLog(w.cfg.AckLog, mops); logErr != nil {
			fmt.Fprintf(os.Stderr, "doltworker ack-log (%s): %v\n", w.cfg.AckLog, logErr)
		}
	}
	return PipeResponse{
		ID:     req.ID,
		Status: "ok",
		Mops:   outMops,
	}
}

func (w *Worker) rollbackBestEffort(deadline time.Time) {
	if w.conn == nil {
		return
	}
	rbDeadline := deadline
	if time.Until(rbDeadline) < 50*time.Millisecond {
		rbDeadline = time.Now().Add(50 * time.Millisecond)
	}
	if _, err := w.conn.Query("ROLLBACK", rbDeadline); err != nil {
		if _, isMySQL := asMySQLError(err); !isMySQL {
			w.Close()
		}
	}
}

func (w *Worker) reconnectAfterError(addr string, deadline time.Time) {
	w.Close()
	rem := time.Until(deadline)
	if rem < 150*time.Millisecond {
		return
	}
	budget := rem / 2
	if budget > 150*time.Millisecond {
		budget = 150 * time.Millisecond
	}
	_ = w.ensureConn(addr, budget)
}

func parseValsList(raw string) ([]int64, error) {
	trimmed := strings.TrimSpace(raw)
	if trimmed == "" {
		return []int64{}, nil
	}
	parts := strings.Split(trimmed, ",")
	vals := make([]int64, 0, len(parts))
	for _, p := range parts {
		s := strings.TrimSpace(p)
		if s == "" {
			return nil, fmt.Errorf("mysql wire: empty element in vals %q", raw)
		}
		v, err := strconv.ParseInt(s, 10, 64)
		if err != nil {
			return nil, fmt.Errorf("mysql wire: parse integer %q in vals %q: %w", s, raw, err)
		}
		vals = append(vals, v)
	}
	return vals, nil
}

func decodeListStateRows(rows [][]string, nulls [][]bool) ([]int64, error) {
	if len(rows) == 0 {
		return []int64{}, nil
	}
	if len(rows) > 1 {
		return nil, fmt.Errorf("mysql wire: expected at most 1 row for primary key lookup, got %d", len(rows))
	}
	if len(rows[0]) == 0 || (len(nulls) > 0 && len(nulls[0]) > 0 && nulls[0][0]) {
		return nil, errors.New("mysql wire: empty or NULL row in SELECT vals")
	}
	return parseValsList(rows[0][0])
}

func appendAckLog(path string, mops []parsedMop) error {
	var buf bytes.Buffer
	for _, mop := range mops {
		if mop.kind != "append" {
			continue
		}
		fmt.Fprintf(&buf, "%d %d\n", mop.sqlKey, mop.appendVal)
	}
	if buf.Len() == 0 {
		return nil
	}
	f, err := os.OpenFile(path, os.O_CREATE|os.O_APPEND|os.O_WRONLY, 0o644)
	if err != nil {
		return err
	}
	_, werr := f.Write(buf.Bytes())
	cerr := f.Close()
	if werr != nil {
		return werr
	}
	return cerr
}

// VerifyAcks verifies every acknowledged (k, v) append in ackPath exists in
// list_state after restart and returns a deterministic digest for check.convergence.
func (w *Worker) VerifyAcks(ackPath string, allowEmpty bool) (string, error) {
	raw, err := os.ReadFile(ackPath)
	if err != nil {
		if os.IsNotExist(err) && allowEmpty {
			if err := w.pingDatabase(""); err != nil {
				return "", err
			}
			return "OK acks=0 keys=0", nil
		}
		return "", fmt.Errorf("read ack log %s: %w", ackPath, err)
	}

	wantByKey := make(map[int64][]int64)
	seenPair := make(map[[2]int64]struct{})
	totalAcks := 0
	sc := bufio.NewScanner(bytes.NewReader(raw))
	for sc.Scan() {
		line := strings.TrimSpace(sc.Text())
		if line == "" {
			continue
		}
		fields := strings.Fields(line)
		if len(fields) != 2 {
			return "", fmt.Errorf("malformed ack line %q", line)
		}
		k, err1 := parseCanonicalInt32(fields[0])
		v, err2 := parseCanonicalInt32(fields[1])
		if err1 != nil || err2 != nil {
			return "", fmt.Errorf("invalid integer in ack line %q", line)
		}
		pair := [2]int64{k, v}
		if _, dup := seenPair[pair]; dup {
			continue
		}
		seenPair[pair] = struct{}{}
		wantByKey[k] = append(wantByKey[k], v)
		totalAcks++
	}
	if err := sc.Err(); err != nil {
		return "", err
	}
	if totalAcks == 0 {
		if allowEmpty {
			if err := w.pingDatabase(""); err != nil {
				return "", err
			}
			return "OK acks=0 keys=0", nil
		}
		return "", errors.New("no acknowledged appends recorded in ack log")
	}

	keys := make([]int64, 0, len(wantByKey))
	for k := range wantByKey {
		keys = append(keys, k)
	}
	sort.Slice(keys, func(i, j int) bool { return keys[i] < keys[j] })

	addr := w.resolveAddr("")
	conn, err := DialMySQL(addr, w.cfg.User, w.cfg.Password, "", w.cfg.DialTimeout)
	if err != nil {
		return "", err
	}
	defer conn.Close()

	h := sha256.New()
	deadline := time.Now().Add(w.cfg.DialTimeout)
	if _, err := conn.Query(w.cfg.useDBStatement(), deadline); err != nil {
		if isMissingAcknowledgedSchema(err) {
			return "", fmt.Errorf("missing acknowledged data: %w", err)
		}
		return "", fmt.Errorf("verify USE %s: %w", w.cfg.dbName(), err)
	}
	qres, err := conn.Query("SELECT k, vals FROM list_state", deadline)
	if err != nil {
		if isMissingAcknowledgedSchema(err) {
			return "", fmt.Errorf("missing acknowledged data: %w", err)
		}
		return "", fmt.Errorf("verify query list_state: %w", err)
	}
	gotByKey := make(map[int64][]int64, len(qres.Rows))
	for rIdx, row := range qres.Rows {
		if len(row) < 2 {
			return "", errors.New("verify query: expected 2 columns (k, vals)")
		}
		if rIdx < len(qres.Nulls) && len(qres.Nulls[rIdx]) >= 2 && (qres.Nulls[rIdx][0] || qres.Nulls[rIdx][1]) {
			return "", errors.New("verify query: unexpected NULL column in list_state")
		}
		k, err1 := strconv.ParseInt(strings.TrimSpace(row[0]), 10, 64)
		if err1 != nil {
			return "", fmt.Errorf("verify parse key %q: %w", row[0], err1)
		}
		vals, err2 := parseValsList(row[1])
		if err2 != nil {
			return "", fmt.Errorf("verify parse vals for k=%d: %w", k, err2)
		}
		gotByKey[k] = vals
	}
	var missing []string
	for _, k := range keys {
		got := gotByKey[k]
		present := make(map[int64]struct{}, len(got))
		for _, v := range got {
			present[v] = struct{}{}
		}
		for _, wantV := range wantByKey[k] {
			if _, ok := present[wantV]; !ok {
				missing = append(missing, fmt.Sprintf("(k=%d,v=%d)", k, wantV))
			}
		}
		fmt.Fprintf(h, "%d:%v\n", k, got)
	}
	if len(missing) > 0 {
		preview := missing
		if len(preview) > 10 {
			preview = preview[:10]
		}
		return "", fmt.Errorf("lost %d acknowledged append(s): %s", len(missing), strings.Join(preview, ", "))
	}
	return fmt.Sprintf("OK acks=%d keys=%d sha256=%x", totalAcks, len(keys), h.Sum(nil)), nil
}

func parseMops(raw json.RawMessage) ([]parsedMop, error) {
	trim := bytes.TrimSpace(raw)
	if len(trim) == 0 || bytes.Equal(trim, []byte("null")) {
		return nil, errors.New("mops is required")
	}
	var tuples [][]json.RawMessage
	if err := json.Unmarshal(trim, &tuples); err != nil {
		return nil, fmt.Errorf("mops decode: %w", err)
	}
	if len(tuples) == 0 {
		return nil, errors.New("mops must be non-empty")
	}
	out := make([]parsedMop, len(tuples))
	for i, parts := range tuples {
		if len(parts) != 3 {
			return nil, fmt.Errorf("mops[%d]: want 3-tuple, got %d elements", i, len(parts))
		}
		var kind string
		if err := json.Unmarshal(parts[0], &kind); err != nil {
			return nil, fmt.Errorf("mops[%d]: kind: %w", i, err)
		}
		sqlKey, rawKey, err := parseKeyToken(parts[1])
		if err != nil {
			return nil, fmt.Errorf("mops[%d]: key: %w", i, err)
		}
		switch kind {
		case "r":
			valTrim := bytes.TrimSpace(parts[2])
			if !bytes.Equal(valTrim, []byte("null")) && (len(valTrim) == 0 || valTrim[0] != '[') {
				return nil, fmt.Errorf("mops[%d]: read payload must be null or array", i)
			}
			out[i] = parsedMop{
				kind:   "r",
				rawKey: rawKey,
				sqlKey: sqlKey,
			}
		case "append":
			v, err := parseStrictIntToken(parts[2])
			if err != nil {
				return nil, fmt.Errorf("mops[%d]: append value: %w", i, err)
			}
			out[i] = parsedMop{
				kind:      "append",
				rawKey:    rawKey,
				sqlKey:    sqlKey,
				appendVal: v,
			}
		default:
			return nil, fmt.Errorf("mops[%d]: unknown kind %q", i, kind)
		}
	}
	return out, nil
}

func parseKeyToken(raw json.RawMessage) (int64, json.RawMessage, error) {
	trim := bytes.TrimSpace(raw)
	if len(trim) == 0 {
		return 0, nil, errors.New("empty key")
	}
	if trim[0] == '"' {
		var s string
		if err := json.Unmarshal(trim, &s); err != nil {
			return 0, nil, err
		}
		if s == "" {
			return 0, nil, errors.New("empty string key")
		}
		numStr := s
		if strings.HasPrefix(s, "k") && len(s) > 1 {
			numStr = s[1:]
			if numStr[0] == '-' || numStr[0] == '+' {
				return 0, nil, fmt.Errorf("invalid key %q", s)
			}
		}
		n, err := parseCanonicalInt32(numStr)
		if err != nil {
			return 0, nil, fmt.Errorf("invalid key %q: %w", s, err)
		}
		return n, append(json.RawMessage(nil), trim...), nil
	}
	n, err := parseStrictIntToken(trim)
	if err != nil {
		return 0, nil, err
	}
	return n, append(json.RawMessage(nil), trim...), nil
}

func parseStrictIntToken(raw json.RawMessage) (int64, error) {
	s := strings.TrimSpace(string(raw))
	if s == "" || s == "null" || s == "true" || s == "false" {
		return 0, fmt.Errorf("not an integer: %q", s)
	}
	if s[0] == '"' || s[0] == '{' || s[0] == '[' || strings.ContainsAny(s, ".eE+") {
		return 0, fmt.Errorf("not an integer: %q", s)
	}
	return parseCanonicalInt32(s)
}

func parseCanonicalInt32(s string) (int64, error) {
	if s == "" {
		return 0, errors.New("empty integer")
	}
	start := 0
	if s[0] == '-' {
		start = 1
		if len(s) == 1 {
			return 0, fmt.Errorf("invalid integer %q", s)
		}
	}
	if len(s)-start > 1 && s[start] == '0' {
		return 0, fmt.Errorf("leading zero in integer %q", s)
	}
	for i := start; i < len(s); i++ {
		if s[i] < '0' || s[i] > '9' {
			return 0, fmt.Errorf("non-digit in integer %q", s)
		}
	}
	n, err := strconv.ParseInt(s, 10, 64)
	if err != nil {
		return 0, err
	}
	if n < math.MinInt32 || n > math.MaxInt32 {
		return 0, fmt.Errorf("integer %d overflows 32-bit SQL INT", n)
	}
	return n, nil
}

func encodeMopsOK(mops []parsedMop, reads [][]int64) (json.RawMessage, error) {
	out := make([][3]any, len(mops))
	for i, mop := range mops {
		if mop.kind == "r" {
			vals := reads[i]
			if vals == nil {
				vals = []int64{}
			}
			out[i] = [3]any{"r", mop.rawKey, vals}
		} else {
			out[i] = [3]any{"append", mop.rawKey, mop.appendVal}
		}
	}
	return json.Marshal(out)
}

func encodeMopsNull(mops []parsedMop) (json.RawMessage, error) {
	out := make([][3]any, len(mops))
	for i, mop := range mops {
		if mop.kind == "r" {
			out[i] = [3]any{"r", mop.rawKey, nil}
		} else {
			out[i] = [3]any{"append", mop.rawKey, mop.appendVal}
		}
	}
	return json.Marshal(out)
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

func writeNDJSONLine(w *bufio.Writer, resp PipeResponse) error {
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

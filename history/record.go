// Package history is the canonical operation log for a fuss trial.
// call_ns and return_ns are nanoseconds since the same scheduleStart the
// nemesis log uses, so a checker can place a timeout next to a partition.
package history

import (
	"bufio"
	"bytes"
	"encoding/json"
	"io"
	"maps"
	"net/http"
	"sync"
	"time"
)

const (
	OpPut         = "put"
	OpGet         = "get"
	OpCas         = "cas"
	OpVCas        = "vcas"
	OpTransfer    = "transfer"
	OpReadAll     = "read_all"
	OpPutIfAbsent = "put_if_absent"
	OpPutIfMatch  = "put_if_match"
	OpDelete      = "delete"
	OpListV2      = "list_v2"

	StatusOK   = "ok"
	StatusFail = "fail"
	StatusInfo = "info"
)

// OpRecord is one client operation. OldValue is set for cas and
// ExpectedVersion for vcas. Version is the revision returned by the store.
// Found is true when a successful get observed a key, including an empty
// value. Older history.jsonl files omit Found: a get with status ok and an
// empty value is then a completed read of a missing key.
// Target is the address or node the call used. Older history.jsonl files omit it.
type OpRecord struct {
	Process         int              `json:"process"`
	Op              string           `json:"op"`
	Key             string           `json:"key"`
	Value           string           `json:"value"`
	Found           bool             `json:"found,omitempty"`
	OldValue        string           `json:"old_value,omitempty"`
	ExpectedVersion *int64           `json:"expected_version,omitempty"`
	Version         *int64           `json:"version,omitempty"`
	From            string           `json:"from,omitempty"`
	To              string           `json:"to,omitempty"`
	Amount          int64            `json:"amount,omitempty"`
	Balances        map[string]int64 `json:"balances,omitempty"`
	Target          string           `json:"target,omitempty"`
	CallNS          int64            `json:"call_ns"`
	ReturnNS        int64            `json:"return_ns"`
	Status          string           `json:"status"`
	Error           string           `json:"error,omitempty"`
	S3              *S3OpMeta        `json:"s3,omitempty"`
}

// S3OpMeta carries S3-specific metadata on a single-line history.jsonl OpRecord.
// Nil for all non-S3 drivers so existing history.jsonl output is unchanged.
type S3OpMeta struct {
	OutcomeClass      string   `json:"outcome_class"`
	ExpectedMatchETag string   `json:"expected_match_etag,omitempty"`
	ExpectedWriteETag string   `json:"expected_write_etag,omitempty"`
	ReturnedETag      string   `json:"returned_etag,omitempty"`
	Prefix            string   `json:"prefix,omitempty"`
	ListedKeys        []string `json:"listed_keys,omitempty"`
	HTTPStatus        int      `json:"http_status,omitempty"`
	S3Code            string   `json:"s3_code,omitempty"`
	Endpoint          string   `json:"endpoint,omitempty"`
}

// IsAbsent reports whether this record is a missing key under the legacy
// empty-value convention. A recorded Found value of true keeps an empty
// string distinct from absence.
func (r OpRecord) IsAbsent() bool {
	return !r.Found && r.Value == ""
}

func (op OpRecord) clone() OpRecord {
	op.Balances = maps.Clone(op.Balances)
	if op.ExpectedVersion != nil {
		op.ExpectedVersion = new(*op.ExpectedVersion)
	}
	if op.Version != nil {
		op.Version = new(*op.Version)
	}
	if op.S3 != nil {
		meta := *op.S3
		meta.ListedKeys = append([]string(nil), op.S3.ListedKeys...)
		op.S3 = &meta
	}
	return op
}

func isWriteOp(op string) bool {
	return op == OpPut || op == OpCas || op == OpVCas
}

// Log appends operations against one scheduleStart.
type Log struct {
	mu     sync.Mutex
	origin time.Time
	ops    []OpRecord
}

// NewLog records operations against origin. origin is the trial scheduleStart,
// the same epoch the nemesis log uses.
func NewLog(origin time.Time) *Log {
	return &Log{origin: origin}
}

// Now is nanoseconds since scheduleStart. The epoch is the time passed to
// NewLog, which is the nemesis scheduleStart, not the wall clock.
func (l *Log) Now() int64 {
	if l == nil || l.origin.IsZero() {
		return 0
	}
	ns := time.Since(l.origin).Nanoseconds()
	if ns < 0 {
		return 0
	}
	return ns
}

// Append adds one completed operation. A nil log drops it.
func (l *Log) Append(op OpRecord) {
	if l == nil {
		return
	}
	l.mu.Lock()
	l.ops = append(l.ops, op.clone())
	l.mu.Unlock()
}

// Snapshot returns a copy of the operations recorded so far.
func (l *Log) Snapshot() []OpRecord {
	if l == nil {
		return nil
	}
	l.mu.Lock()
	defer l.mu.Unlock()
	out := make([]OpRecord, len(l.ops))
	for i, op := range l.ops {
		out[i] = op.clone()
	}
	return out
}

// ClassifyHTTP maps a completed HTTP response to a history status.
// 2xx is ok. A GET 404 is a completed read of absence (ok, absent), not a
// rejected write. A 5xx on a write is info: the server failed after
// receiving the request and the write may have committed. A 4xx on a
// write is fail, rejected before commit. A 4xx or 5xx on get is fail: a
// failed read does not change state. Anything else is indeterminate.
func ClassifyHTTP(op string, code int) (status string, absent bool) {
	if code >= 200 && code < 300 {
		return StatusOK, false
	}
	if op == OpGet && code == http.StatusNotFound {
		return StatusOK, true
	}
	if isWriteOp(op) && code >= 500 && code < 600 {
		return StatusInfo, false
	}
	if code >= 400 && code < 600 {
		return StatusFail, false
	}
	return StatusInfo, false
}

// WriteJSONL encodes one compact JSON object per line.
func WriteJSONL(ops []OpRecord) ([]byte, error) {
	var buf bytes.Buffer
	enc := json.NewEncoder(&buf)
	enc.SetEscapeHTML(false)
	for _, op := range ops {
		if err := enc.Encode(op); err != nil {
			return nil, err
		}
	}
	return buf.Bytes(), nil
}

// ReadJSONL reads a history.jsonl payload. Blank lines are skipped.
func ReadJSONL(r io.Reader) ([]OpRecord, error) {
	sc := bufio.NewScanner(r)
	sc.Buffer(make([]byte, 0, 64*1024), 4*1024*1024)
	var out []OpRecord
	for sc.Scan() {
		line := bytes.TrimSpace(sc.Bytes())
		if len(line) == 0 {
			continue
		}
		var op OpRecord
		if err := json.Unmarshal(line, &op); err != nil {
			return nil, err
		}
		out = append(out, op)
	}
	if err := sc.Err(); err != nil {
		return nil, err
	}
	return out, nil
}

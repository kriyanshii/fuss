// Package toytxn is an in-process HTTP/JSON list-append store used as a
// Fuss CI fixture. Each mode plants one isolation anomaly, except none,
// which holds a single mutex for the whole transaction.
package toytxn

import (
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"runtime"
	"sync"
	"sync/atomic"
)

const (
	ModeNone       = "none"
	ModeDirtyRead  = "dirty_read"
	ModeLostUpdate = "lost_update"
	ModeWriteSkew  = "write_skew"
	ModeLongFork   = "long_fork"
)

// Handler serves GET /healthz and POST /txn for one isolation mode.
type Handler struct {
	mode string
	mu   sync.RWMutex
	data map[string][]int64

	writeTxns atomic.Int64
}

type txnRequest struct {
	Ops []wireOp `json:"ops"`
}

type txnResponse struct {
	Status string   `json:"status"`
	Ops    []wireOp `json:"ops"`
}

type wireOp struct {
	Op string          `json:"op"`
	K  string          `json:"k"`
	V  json.RawMessage `json:"v,omitempty"`
}

// NewHandler returns an HTTP handler for mode. Unknown modes are rejected.
func NewHandler(mode string) (http.Handler, error) {
	switch mode {
	case ModeNone, ModeDirtyRead, ModeLostUpdate, ModeWriteSkew, ModeLongFork:
	default:
		return nil, fmt.Errorf("toytxn: unknown mode %q", mode)
	}
	return &Handler{mode: mode, data: make(map[string][]int64)}, nil
}

func (h *Handler) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	switch {
	case r.Method == http.MethodGet && r.URL.Path == "/healthz":
		writeJSON(w, http.StatusOK, map[string]bool{"ok": true})
	case r.Method == http.MethodPost && r.URL.Path == "/txn":
		h.serveTxn(w, r)
	default:
		http.NotFound(w, r)
	}
}

func (h *Handler) serveTxn(w http.ResponseWriter, r *http.Request) {
	body, err := io.ReadAll(io.LimitReader(r.Body, 1<<20))
	if err != nil {
		http.Error(w, "read body", http.StatusBadRequest)
		return
	}
	var req txnRequest
	if err := json.Unmarshal(body, &req); err != nil {
		http.Error(w, "invalid json", http.StatusBadRequest)
		return
	}
	parsed, err := parseOps(req.Ops)
	if err != nil {
		http.Error(w, err.Error(), http.StatusBadRequest)
		return
	}
	var (
		out    []wireOp
		status = "ok"
	)
	switch h.mode {
	case ModeNone:
		out = h.runNone(parsed)
	case ModeDirtyRead:
		out, status = h.runDirtyRead(parsed)
	case ModeLostUpdate:
		out = h.runLostUpdate(parsed)
	case ModeWriteSkew:
		out = h.runWriteSkew(parsed)
	case ModeLongFork:
		out = h.runLongFork(parsed)
	}
	writeJSON(w, http.StatusOK, txnResponse{Status: status, Ops: out})
}

type micro struct {
	read   bool
	key    string
	append int64
}

func parseOps(ops []wireOp) ([]micro, error) {
	out := make([]micro, 0, len(ops))
	for i, op := range ops {
		switch op.Op {
		case "r":
			if op.K == "" {
				return nil, fmt.Errorf("ops[%d]: missing key", i)
			}
			out = append(out, micro{read: true, key: op.K})
		case "append":
			if op.K == "" {
				return nil, fmt.Errorf("ops[%d]: missing key", i)
			}
			var v int64
			if len(op.V) == 0 {
				return nil, fmt.Errorf("ops[%d]: missing append value", i)
			}
			if err := json.Unmarshal(op.V, &v); err != nil {
				return nil, fmt.Errorf("ops[%d]: append value: %w", i, err)
			}
			out = append(out, micro{key: op.K, append: v})
		default:
			return nil, fmt.Errorf("ops[%d]: unknown op %q", i, op.Op)
		}
	}
	return out, nil
}

func (h *Handler) runNone(ops []micro) []wireOp {
	h.mu.Lock()
	defer h.mu.Unlock()
	return h.applyLocked(ops, h.data)
}

func (h *Handler) runDirtyRead(ops []micro) ([]wireOp, string) {
	writes := hasAppend(ops)
	abort := false
	if writes {
		n := h.writeTxns.Add(1)
		abort = n%3 == 0
	}
	applied := make([]micro, 0, len(ops))
	out := make([]wireOp, 0, len(ops))
	for _, op := range ops {
		if op.read {
			h.mu.RLock()
			vals := cloneList(h.data[op.key])
			h.mu.RUnlock()
			out = append(out, readOp(op.key, vals))
			continue
		}
		h.mu.Lock()
		h.data[op.key] = append(h.data[op.key], op.append)
		h.mu.Unlock()
		applied = append(applied, op)
		out = append(out, appendOp(op.key, op.append))
	}
	if abort {
		h.mu.Lock()
		for _, op := range applied {
			h.data[op.key] = removeValue(h.data[op.key], op.append)
		}
		h.mu.Unlock()
		return out, "fail"
	}
	return out, "ok"
}

func (h *Handler) runLostUpdate(ops []micro) []wireOp {
	out := make([]wireOp, 0, len(ops))
	for _, op := range ops {
		if op.read {
			h.mu.RLock()
			vals := cloneList(h.data[op.key])
			h.mu.RUnlock()
			out = append(out, readOp(op.key, vals))
			continue
		}
		h.mu.RLock()
		snap := cloneList(h.data[op.key])
		h.mu.RUnlock()
		runtime.Gosched()
		runtime.Gosched()
		h.mu.Lock()
		h.data[op.key] = append(snap, op.append)
		h.mu.Unlock()
		out = append(out, appendOp(op.key, op.append))
	}
	return out
}

func (h *Handler) runWriteSkew(ops []micro) []wireOp {
	h.mu.RLock()
	snap := cloneStore(h.data)
	h.mu.RUnlock()
	local := cloneStore(snap)
	out := make([]wireOp, 0, len(ops))
	var buffered []micro
	for _, op := range ops {
		if op.read {
			out = append(out, readOp(op.key, cloneList(local[op.key])))
			continue
		}
		local[op.key] = append(local[op.key], op.append)
		buffered = append(buffered, op)
		out = append(out, appendOp(op.key, op.append))
	}
	h.mu.Lock()
	for _, op := range buffered {
		h.data[op.key] = append(h.data[op.key], op.append)
	}
	h.mu.Unlock()
	return out
}

func (h *Handler) runLongFork(ops []micro) []wireOp {
	snaps := make(map[string][]int64)
	local := make(map[string][]int64)
	out := make([]wireOp, 0, len(ops))
	var buffered []micro
	load := func(key string) []int64 {
		if vals, ok := local[key]; ok {
			return vals
		}
		h.mu.RLock()
		vals := cloneList(h.data[key])
		h.mu.RUnlock()
		snaps[key] = vals
		local[key] = cloneList(vals)
		return local[key]
	}
	for _, op := range ops {
		if op.read {
			// Yield between per-key snapshots so a concurrent commit can
			// land between the first and second key of one transaction.
			runtime.Gosched()
			out = append(out, readOp(op.key, cloneList(load(op.key))))
			continue
		}
		cur := load(op.key)
		local[op.key] = append(cur, op.append)
		buffered = append(buffered, op)
		out = append(out, appendOp(op.key, op.append))
	}
	h.mu.Lock()
	for _, op := range buffered {
		h.data[op.key] = append(h.data[op.key], op.append)
	}
	h.mu.Unlock()
	return out
}

func (h *Handler) applyLocked(ops []micro, data map[string][]int64) []wireOp {
	out := make([]wireOp, 0, len(ops))
	for _, op := range ops {
		if op.read {
			out = append(out, readOp(op.key, cloneList(data[op.key])))
			continue
		}
		data[op.key] = append(data[op.key], op.append)
		out = append(out, appendOp(op.key, op.append))
	}
	return out
}

func hasAppend(ops []micro) bool {
	for _, op := range ops {
		if !op.read {
			return true
		}
	}
	return false
}

func readOp(key string, vals []int64) wireOp {
	if vals == nil {
		vals = []int64{}
	}
	raw, _ := json.Marshal(vals)
	return wireOp{Op: "r", K: key, V: raw}
}

func appendOp(key string, v int64) wireOp {
	raw, _ := json.Marshal(v)
	return wireOp{Op: "append", K: key, V: raw}
}

func cloneList(in []int64) []int64 {
	if len(in) == 0 {
		return []int64{}
	}
	out := make([]int64, len(in))
	copy(out, in)
	return out
}

func cloneStore(in map[string][]int64) map[string][]int64 {
	out := make(map[string][]int64, len(in))
	for k, v := range in {
		out[k] = cloneList(v)
	}
	return out
}

func removeValue(in []int64, v int64) []int64 {
	out := in[:0]
	removed := false
	for _, x := range in {
		if !removed && x == v {
			removed = true
			continue
		}
		out = append(out, x)
	}
	return out
}

func writeJSON(w http.ResponseWriter, code int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(code)
	_ = json.NewEncoder(w).Encode(v)
}

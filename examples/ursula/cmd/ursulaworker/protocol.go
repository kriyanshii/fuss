package main

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"os"
	"path/filepath"
	"strings"
)

const (
	familyClose  = "close"
	familyDedupe = "dedupe"
	familyCond   = "cond"
)

type protocolState struct {
	n         int
	lastValue string
	lastFound bool
}

type ledgerEvent struct {
	Kind   string `json:"kind"`
	Stream string `json:"stream,omitempty"`
	Token  string `json:"token,omitempty"`
	Detail string `json:"detail,omitempty"`
	PID    int    `json:"pid,omitempty"`
}

func (w *Worker) doProtocolPut(ctx context.Context, req kvRequest) kvResponse {
	timeout := opTimeout(req.TimeoutMS)
	ctx, cancel := withTimeout(ctx, timeout)
	defer cancel()

	w.mu.Lock()
	n := w.proto.n
	w.proto.n++
	w.mu.Unlock()

	pid := os.Getpid()
	family := familyClose
	switch n % 3 {
	case 1:
		family = familyDedupe
	case 2:
		family = familyCond
	}
	stream := fmt.Sprintf("w%d-%s-%d", pid, family, n)
	target := req.Target

	var err error
	switch family {
	case familyClose:
		err = w.runCloseFamily(ctx, target, stream, pid, n)
	case familyDedupe:
		err = w.runDedupeFamily(ctx, target, stream, pid, n)
	default:
		err = w.runCondFamily(ctx, target, stream, pid, n)
	}
	if err != nil {
		return classifyErr(req.ID, err)
	}
	w.mu.Lock()
	w.proto.lastFound = true
	w.proto.lastValue = stream
	w.mu.Unlock()
	return kvResponse{ID: req.ID, Status: "ok"}
}

func (w *Worker) doProtocolGet(ctx context.Context, req kvRequest) kvResponse {
	w.mu.Lock()
	found := w.proto.lastFound
	value := w.proto.lastValue
	w.mu.Unlock()
	if !found {
		f := false
		return kvResponse{ID: req.ID, Status: "ok", Found: &f}
	}
	timeout := opTimeout(req.TimeoutMS)
	ctx, cancel := withTimeout(ctx, timeout)
	defer cancel()
	recs, _, err := w.readStreamAll(ctx, req.Target, value, true, true)
	if err != nil {
		return classifyErr(req.ID, err)
	}
	ok := true
	resp := kvResponse{ID: req.ID, Status: "ok", Found: &ok}
	if len(recs) > 0 {
		resp.Value = recs[len(recs)-1]
	} else {
		resp.Value = value
	}
	return resp
}

func (w *Worker) runCloseFamily(ctx context.Context, target, stream string, pid, n int) error {
	if err := w.createNamedStream(ctx, target, stream); err != nil {
		return err
	}
	token := fmt.Sprintf("CLOSED:%d:%d", pid, n)
	if err := w.appendNamed(ctx, target, stream, token, "", nil); err != nil {
		return err
	}
	res, err := w.call(ctx, target, http.MethodPost, namedPath(stream), nil, map[string]string{
		"Stream-Closed": "true",
	}, true)
	if err != nil {
		return err
	}
	if res.Status != http.StatusNoContent && res.Status != http.StatusOK {
		if res.Status >= 500 || res.Status == http.StatusRequestTimeout {
			return fmt.Errorf("close HTTP %d", res.Status)
		}
		return fmt.Errorf("%w: close HTTP %d", errDefinite, res.Status)
	}
	if !headerTrue(res.Header, "Stream-Closed") {
		w.noteViolation("close %s missing Stream-Closed: true", stream)
	}
	probe, err := w.call(ctx, target, http.MethodPost, namedPath(stream), encodeRecord("POISON_CLOSED:"+stream), map[string]string{
		"Content-Type": contentType,
	}, true)
	if err != nil {
		return err
	}
	if probe.Status != http.StatusConflict || !headerTrue(probe.Header, "Stream-Closed") {
		w.noteViolation("post-close append on %s HTTP %d Stream-Closed=%q", stream, probe.Status, probe.Header.Get("Stream-Closed"))
	}
	return w.appendLedger(ledgerEvent{Kind: "closed_ok", Stream: stream, Token: token, PID: pid})
}

func (w *Worker) runDedupeFamily(ctx context.Context, target, stream string, pid, n int) error {
	if err := w.createNamedStream(ctx, target, stream); err != nil {
		return err
	}
	prod := map[string]string{
		"Content-Type":   contentType,
		"Producer-Id":    fmt.Sprintf("p-%d-%d", pid, n),
		"Producer-Epoch": "0",
		"Producer-Seq":   "0",
	}
	tok0 := fmt.Sprintf("DEDUPE:%d:%d:0", pid, n)
	res, err := w.call(ctx, target, http.MethodPost, namedPath(stream), encodeRecord(tok0), prod, true)
	if err != nil {
		return err
	}
	if res.Status != http.StatusOK && res.Status != http.StatusNoContent {
		if res.Status >= 500 || res.Status == http.StatusRequestTimeout {
			return fmt.Errorf("dedupe seq0 HTTP %d", res.Status)
		}
		return fmt.Errorf("%w: dedupe seq0 HTTP %d", errDefinite, res.Status)
	}
	prod1 := cloneHeaders(prod)
	prod1["Producer-Seq"] = "1"
	tok1 := fmt.Sprintf("DEDUPE:%d:%d:1", pid, n)
	res, err = w.call(ctx, target, http.MethodPost, namedPath(stream), encodeRecord(tok1), prod1, true)
	if err != nil {
		return err
	}
	if res.Status != http.StatusOK && res.Status != http.StatusNoContent {
		if res.Status >= 500 || res.Status == http.StatusRequestTimeout {
			return fmt.Errorf("dedupe seq1 HTTP %d", res.Status)
		}
		return fmt.Errorf("%w: dedupe seq1 HTTP %d", errDefinite, res.Status)
	}
	replay, err := w.call(ctx, target, http.MethodPost, namedPath(stream), encodeRecord(tok0), prod, true)
	if err != nil {
		return err
	}
	if replay.Status != http.StatusNoContent {
		w.noteViolation("dedupe replay on %s HTTP %d want 204", stream, replay.Status)
	}
	if err := w.appendLedger(ledgerEvent{Kind: "dedupe_ok", Stream: stream, Token: tok0, PID: pid}); err != nil {
		return err
	}
	if err := w.appendLedger(ledgerEvent{Kind: "dedupe_ok", Stream: stream, Token: tok1, PID: pid}); err != nil {
		return err
	}
	return w.appendLedger(ledgerEvent{Kind: "dedupe_replay", Stream: stream, PID: pid})
}

func (w *Worker) runCondFamily(ctx context.Context, target, stream string, pid, n int) error {
	if err := w.createNamedStream(ctx, target, stream); err != nil {
		return err
	}
	tok0 := fmt.Sprintf("COND_OK:%s", formatSeq(0))
	if err := w.appendNamed(ctx, target, stream, tok0, formatSeq(0), nil); err != nil {
		return err
	}
	tok1 := fmt.Sprintf("COND_OK:%s", formatSeq(1))
	if err := w.appendNamed(ctx, target, stream, tok1, formatSeq(1), nil); err != nil {
		return err
	}
	probe, err := w.call(ctx, target, http.MethodPost, namedPath(stream), encodeRecord("POISON_CONFLICT:"+stream), map[string]string{
		"Content-Type": contentType,
		"Stream-Seq":   formatSeq(1),
	}, true)
	if err != nil {
		return err
	}
	if probe.Status != http.StatusConflict || !strings.Contains(string(probe.Body), "STREAM_SEQ_CONFLICT") {
		w.noteViolation("conflict probe on %s HTTP %d body=%s", stream, probe.Status, strings.TrimSpace(string(probe.Body)))
	}
	if err := w.appendLedger(ledgerEvent{Kind: "cond_ok", Stream: stream, Token: tok0, PID: pid}); err != nil {
		return err
	}
	if err := w.appendLedger(ledgerEvent{Kind: "cond_ok", Stream: stream, Token: tok1, PID: pid}); err != nil {
		return err
	}
	return w.appendLedger(ledgerEvent{Kind: "conflict_probe", Stream: stream, PID: pid})
}

func (w *Worker) createNamedStream(ctx context.Context, target, stream string) error {
	headers := map[string]string{"Content-Type": contentType}
	res, err := w.call(ctx, target, http.MethodPut, namedPath(stream), nil, headers, true)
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

func (w *Worker) appendNamed(ctx context.Context, target, stream, value, seq string, extra map[string]string) error {
	headers := map[string]string{"Content-Type": contentType}
	if seq != "" {
		headers["Stream-Seq"] = seq
	}
	for k, v := range extra {
		headers[k] = v
	}
	res, err := w.call(ctx, target, http.MethodPost, namedPath(stream), encodeRecord(value), headers, true)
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

func (w *Worker) readStreamAll(ctx context.Context, target, stream string, leader, follow bool) ([]string, bool, error) {
	q := "offset=0"
	if leader {
		q += "&consistency=leader"
	}
	res, err := w.call(ctx, target, http.MethodGet, namedPath(stream)+"?"+q, nil, nil, follow)
	if err != nil {
		return nil, false, err
	}
	switch res.Status {
	case http.StatusOK:
		return parseRecords(res.Body), headerTrue(res.Header, "Stream-Closed"), nil
	case http.StatusNotFound:
		return nil, false, nil
	default:
		if res.Status >= 500 || res.Status == http.StatusRequestTimeout || res.Status == http.StatusServiceUnavailable {
			return nil, false, fmt.Errorf("read HTTP %d", res.Status)
		}
		if res.Status >= 400 {
			return nil, false, fmt.Errorf("%w: read HTTP %d", errDefinite, res.Status)
		}
		return nil, false, fmt.Errorf("read HTTP %d", res.Status)
	}
}

func (w *Worker) appendLedger(ev ledgerEvent) error {
	dir := w.cfg.TrialDir
	if dir == "" {
		dir = os.Getenv("FUSS_TRIAL_DIR")
	}
	if dir == "" {
		return fmt.Errorf("protocol ledger needs -trial-dir")
	}
	path := filepath.Join(dir, fmt.Sprintf("suite3-ledger-%d.jsonl", os.Getpid()))
	f, err := os.OpenFile(path, os.O_CREATE|os.O_WRONLY|os.O_APPEND, 0o644)
	if err != nil {
		return err
	}
	defer f.Close()
	enc, err := json.Marshal(ev)
	if err != nil {
		return err
	}
	if _, err := f.Write(append(enc, '\n')); err != nil {
		return err
	}
	return f.Sync()
}

func (w *Worker) noteViolation(format string, args ...any) {
	msg := fmt.Sprintf(format, args...)
	fmt.Fprintf(os.Stderr, "SUITE3 VIOLATION: %s\n", msg)
	_ = w.appendLedger(ledgerEvent{Kind: "violation", Detail: msg, PID: os.Getpid()})
}

func namedPath(stream string) string {
	return streamPath(stream)
}

func headerTrue(h http.Header, name string) bool {
	return strings.EqualFold(strings.TrimSpace(h.Get(name)), "true")
}

func cloneHeaders(in map[string]string) map[string]string {
	out := make(map[string]string, len(in))
	for k, v := range in {
		out[k] = v
	}
	return out
}

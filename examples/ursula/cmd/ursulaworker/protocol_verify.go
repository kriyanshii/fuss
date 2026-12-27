package main

import (
	"bufio"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"net/http"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"time"
)

type protocolSnapshot struct {
	Closed         []string
	DedupeTokens   []string
	DedupeReplays  int
	CondStreams    []string
	CondTokens     map[string][]string
	Violations     []string
	ConflictProbes int
	tokenStream    map[string]string
}

func VerifyProtocol(trialDir, nodeURL, endpoints string) error {
	results, err := EvaluateProtocol(trialDir, nodeURL, endpoints)
	if err != nil {
		return err
	}
	enc := json.NewEncoder(os.Stdout)
	failed := false
	for _, r := range results {
		if err := enc.Encode(r); err != nil {
			return err
		}
		if r.Kind == "always" && !r.Passed {
			failed = true
		}
	}
	if failed {
		return fmt.Errorf("protocol invariants failed")
	}
	return nil
}

type invariantLine struct {
	Name   string `json:"name"`
	Kind   string `json:"kind"`
	Passed bool   `json:"passed"`
	Detail string `json:"detail,omitempty"`
}

func EvaluateProtocol(trialDir, nodeURL, endpoints string) ([]invariantLine, error) {
	if trialDir == "" {
		trialDir = os.Getenv("FUSS_TRIAL_DIR")
	}
	if trialDir == "" {
		return nil, fmt.Errorf("trial dir is empty")
	}
	snap, err := readProtocolLedgers(trialDir)
	if err != nil {
		return nil, err
	}
	base := nodeURL
	if base == "" {
		base = firstEndpoint(endpoints)
	}
	if base == "" {
		base = firstEndpoint(os.Getenv("FUSS_NODE_URLS"))
	}
	if base == "" {
		return nil, fmt.Errorf("no node URL for protocol verify")
	}
	w, err := NewWorker(Config{Endpoints: []string{base}, TrialDir: trialDir})
	if err != nil {
		return nil, err
	}
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()

	out := []invariantLine{
		{Name: "floors", Kind: "always", Passed: true},
		{Name: "no_live_violations", Kind: "always", Passed: true},
		{Name: "closed_streams", Kind: "always", Passed: true},
		{Name: "dedupe_tokens", Kind: "always", Passed: true},
		{Name: "cond_streams", Kind: "always", Passed: true},
	}

	if len(snap.Closed) < 1 || snap.DedupeReplays < 1 || snap.ConflictProbes < 1 {
		out[0].Passed = false
		out[0].Detail = fmt.Sprintf("closed=%d dedupe_replays=%d conflict_probes=%d", len(snap.Closed), snap.DedupeReplays, snap.ConflictProbes)
	}
	if len(snap.Violations) > 0 {
		out[1].Passed = false
		out[1].Detail = snap.Violations[0]
	}

	for _, stream := range snap.Closed {
		recs, closed, err := w.readStreamAll(ctx, base, stream, true, true)
		if err != nil {
			out[2].Passed = false
			out[2].Detail = err.Error()
			break
		}
		if !closed {
			out[2].Passed = false
			out[2].Detail = stream + " missing Stream-Closed: true"
			break
		}
		if countPrefix(recs, "POISON_CLOSED:") > 0 {
			out[2].Passed = false
			out[2].Detail = stream + " has POISON_CLOSED"
			break
		}
		res, err := w.call(ctx, base, http.MethodPost, namedPath(stream), encodeRecord("POSTHEAL:"+stream), map[string]string{
			"Content-Type": contentType,
		}, true)
		if err != nil {
			out[2].Passed = false
			out[2].Detail = err.Error()
			break
		}
		if res.Status != http.StatusConflict {
			out[2].Passed = false
			out[2].Detail = fmt.Sprintf("%s post-heal append HTTP %d", stream, res.Status)
			break
		}
	}

	for _, tok := range snap.DedupeTokens {
		count := 0
		seenStream := ""
		for _, stream := range uniqueStreamsForToken(snap, tok) {
			recs, _, err := w.readStreamAll(ctx, base, stream, true, true)
			if err != nil {
				out[3].Passed = false
				out[3].Detail = err.Error()
				break
			}
			for _, rec := range recs {
				if rec == tok {
					count++
					seenStream = stream
				}
			}
		}
		if !out[3].Passed {
			break
		}
		if count != 1 {
			out[3].Passed = false
			out[3].Detail = fmt.Sprintf("%s count=%d stream=%s", tok, count, seenStream)
			break
		}
	}

	for _, stream := range snap.CondStreams {
		recs, _, err := w.readStreamAll(ctx, base, stream, true, true)
		if err != nil {
			out[4].Passed = false
			out[4].Detail = err.Error()
			break
		}
		if countPrefix(recs, "POISON_CONFLICT:") > 0 {
			out[4].Passed = false
			out[4].Detail = stream + " has POISON_CONFLICT"
			break
		}
		acked := snap.CondTokens[stream]
		if !strictlyAscending(acked) {
			out[4].Passed = false
			out[4].Detail = stream + " acked COND_OK tokens not strictly ascending"
			break
		}
		var got []string
		for _, rec := range recs {
			if strings.HasPrefix(rec, "COND_OK:") {
				got = append(got, rec)
			}
		}
		if !strictlyAscending(got) {
			out[4].Passed = false
			out[4].Detail = stream + " stored COND_OK tokens not strictly ascending"
			break
		}
	}
	return out, nil
}

func VerifyProtocolConvergence(nodeURL, trialDir string) (string, error) {
	if trialDir == "" {
		trialDir = os.Getenv("FUSS_TRIAL_DIR")
	}
	if trialDir == "" {
		return "", fmt.Errorf("trial dir is empty")
	}
	snap, err := readProtocolLedgers(trialDir)
	if err != nil {
		return "", err
	}
	streams := map[string]struct{}{}
	for _, s := range snap.Closed {
		streams[s] = struct{}{}
	}
	for _, s := range snap.CondStreams {
		streams[s] = struct{}{}
	}
	for _, tok := range snap.DedupeTokens {
		for _, s := range uniqueStreamsForToken(snap, tok) {
			streams[s] = struct{}{}
		}
	}
	if len(streams) == 0 {
		return "", fmt.Errorf("protocol ledgers name 0 streams")
	}
	w, err := NewWorker(Config{Endpoints: []string{nodeURL}})
	if err != nil {
		return "", err
	}
	ctx, cancel := context.WithTimeout(context.Background(), 8*time.Second)
	defer cancel()
	if err := w.Ping(ctx, nodeURL); err != nil {
		return "", fmt.Errorf("node %s not ready: %w", nodeURL, err)
	}
	list := make([]string, 0, len(streams))
	for s := range streams {
		list = append(list, s)
	}
	sort.Strings(list)
	var dump strings.Builder
	for _, stream := range list {
		recs, closed, err := w.readStreamAll(ctx, nodeURL, stream, false, false)
		if err != nil {
			return "", fmt.Errorf("read %s on %s: %w", stream, nodeURL, err)
		}
		fmt.Fprintf(&dump, "%s closed=%v", stream, closed)
		for _, rec := range recs {
			fmt.Fprintf(&dump, "\t%s", rec)
		}
		dump.WriteByte('\n')
	}
	sum := sha256.Sum256([]byte(dump.String()))
	return hex.EncodeToString(sum[:]) + "\n", nil
}

func readProtocolLedgers(trialDir string) (*protocolSnapshot, error) {
	matches, err := filepath.Glob(filepath.Join(trialDir, "suite3-ledger-*.jsonl"))
	if err != nil {
		return nil, err
	}
	snap := &protocolSnapshot{CondTokens: map[string][]string{}}
	tokenStream := map[string]string{}
	for _, path := range matches {
		f, err := os.Open(path)
		if err != nil {
			return nil, err
		}
		sc := bufio.NewScanner(f)
		sc.Buffer(make([]byte, 0, 64*1024), 4*1024*1024)
		for sc.Scan() {
			line := strings.TrimSpace(sc.Text())
			if line == "" {
				continue
			}
			var ev ledgerEvent
			if err := json.Unmarshal([]byte(line), &ev); err != nil {
				f.Close()
				return nil, err
			}
			switch ev.Kind {
			case "closed_ok":
				snap.Closed = append(snap.Closed, ev.Stream)
			case "dedupe_ok":
				snap.DedupeTokens = append(snap.DedupeTokens, ev.Token)
				tokenStream[ev.Token] = ev.Stream
			case "dedupe_replay":
				snap.DedupeReplays++
			case "cond_ok":
				snap.CondStreams = appendUnique(snap.CondStreams, ev.Stream)
				snap.CondTokens[ev.Stream] = append(snap.CondTokens[ev.Stream], ev.Token)
			case "conflict_probe":
				snap.ConflictProbes++
			case "violation":
				snap.Violations = append(snap.Violations, ev.Detail)
			}
		}
		err = sc.Err()
		f.Close()
		if err != nil {
			return nil, err
		}
	}
	snap.tokenStream = tokenStream
	return snap, nil
}

func (s *protocolSnapshot) streamForToken(tok string) string {
	if s.tokenStream == nil {
		return ""
	}
	return s.tokenStream[tok]
}

func uniqueStreamsForToken(snap *protocolSnapshot, tok string) []string {
	if s := snap.streamForToken(tok); s != "" {
		return []string{s}
	}
	return nil
}

func appendUnique(in []string, v string) []string {
	for _, have := range in {
		if have == v {
			return in
		}
	}
	return append(in, v)
}

func countPrefix(recs []string, prefix string) int {
	n := 0
	for _, rec := range recs {
		if strings.HasPrefix(rec, prefix) {
			n++
		}
	}
	return n
}

func strictlyAscending(tokens []string) bool {
	for i := 1; i < len(tokens); i++ {
		if tokens[i] <= tokens[i-1] {
			return false
		}
	}
	return true
}

func firstEndpoint(s string) string {
	s = strings.TrimSpace(s)
	if s == "" {
		return ""
	}
	parts := strings.Split(s, ",")
	return strings.TrimSpace(parts[0])
}

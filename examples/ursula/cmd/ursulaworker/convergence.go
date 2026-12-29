package main

import (
	"bufio"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"os"
	"sort"
	"strings"
	"time"
)

type historyOp struct {
	Op     string `json:"op"`
	Key    string `json:"key"`
	Value  string `json:"value"`
	Status string `json:"status"`
}

func VerifyConvergence(nodeURL, historyPath, trialDir string) (string, error) {
	if historyPath == "" {
		historyPath = os.Getenv("FUSS_HISTORY_PATH")
	}
	if historyPath == "" {
		return "", fmt.Errorf("FUSS_HISTORY_PATH is empty")
	}
	writes, err := readOKWrites(historyPath)
	if err != nil {
		return "", err
	}
	if len(writes) == 0 {
		return "", fmt.Errorf("history %s has 0 StatusOK writes", historyPath)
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

	keys := map[string]struct{}{}
	for _, wr := range writes {
		keys[wr.Key] = struct{}{}
	}
	keyList := make([]string, 0, len(keys))
	for k := range keys {
		keyList = append(keyList, k)
	}
	sort.Strings(keyList)

	var dump strings.Builder
	for _, key := range keyList {
		recs, err := w.readRecords(ctx, nodeURL, key, false, false)
		if err != nil {
			return "", fmt.Errorf("read %s on %s: %w", key, nodeURL, err)
		}
		have := map[string]int{}
		for _, rec := range recs {
			have[rec]++
		}
		for _, wr := range writes {
			if wr.Key != key {
				continue
			}
			if have[wr.Value] == 0 {
				return "", fmt.Errorf("node %s stream %s missing StatusOK write %q", nodeURL, key, wr.Value)
			}
		}
		fmt.Fprintf(&dump, "%s", key)
		for _, rec := range recs {
			fmt.Fprintf(&dump, "\t%s", rec)
		}
		dump.WriteByte('\n')
	}
	sum := sha256.Sum256([]byte(dump.String()))
	return hex.EncodeToString(sum[:]) + "\n", nil
}

func readOKWrites(path string) ([]historyOp, error) {
	f, err := os.Open(path)
	if err != nil {
		return nil, err
	}
	defer f.Close()
	var out []historyOp
	sc := bufio.NewScanner(f)
	sc.Buffer(make([]byte, 0, 64*1024), 4*1024*1024)
	for sc.Scan() {
		line := strings.TrimSpace(sc.Text())
		if line == "" {
			continue
		}
		var op historyOp
		if err := json.Unmarshal([]byte(line), &op); err != nil {
			return nil, err
		}
		if op.Status != "ok" {
			continue
		}
		if op.Op != "put" && op.Op != "cas" {
			continue
		}
		out = append(out, op)
	}
	return out, sc.Err()
}

func appendVerifyError(trialDir, msg string) {
	if trialDir == "" {
		return
	}
	f, err := os.OpenFile(trialDir+"/verify-errors.log", os.O_CREATE|os.O_WRONLY|os.O_APPEND, 0o644)
	if err != nil {
		return
	}
	defer f.Close()
	_, _ = fmt.Fprintf(f, "%s\n", msg)
}

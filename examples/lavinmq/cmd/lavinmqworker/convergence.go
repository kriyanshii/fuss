package main

import (
	"bufio"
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

type confirmedWrite struct {
	Key   string
	Value string
}

func VerifyConvergence(cfg Config, historyPath string, allowEmpty bool) (string, error) {
	want, err := readOKWrites(historyPath)
	if err != nil {
		if os.IsNotExist(err) && allowEmpty {
			return "OK acks=0 keys=0\n", nil
		}
		return "", err
	}
	if len(want) == 0 {
		if allowEmpty {
			return "OK acks=0 keys=0\n", nil
		}
		return "", fmt.Errorf("history %s has 0 acknowledged writes", historyPath)
	}

	w, err := NewWorker(cfg)
	if err != nil {
		return "", err
	}
	defer w.Close()
	if err := w.ensureConn("", cfg.DialTimeout); err != nil {
		return "", err
	}
	got, scanned, err := w.scanMessages(cfg.DialTimeout)
	if err != nil {
		return "", err
	}
	present := map[confirmedWrite]struct{}{}
	for _, entry := range got {
		present[confirmedWrite{Key: entry.Key, Value: entry.Value}] = struct{}{}
	}
	var missing []string
	for _, write := range want {
		if _, ok := present[write]; !ok {
			missing = append(missing, fmt.Sprintf("(%s, %s)", write.Key, write.Value))
		}
	}
	if len(missing) > 0 {
		sort.Strings(missing)
		return "", fmt.Errorf("missing confirmed writes: %s scanned=%d", strings.Join(missing, ","), scanned)
	}

	probeKey := "fuss-liveness"
	probeVal := fmt.Sprintf("probe-%d", time.Now().UnixNano())
	resp := w.doPut(kvRequest{ID: 1, Key: probeKey, Value: probeVal, TimeoutMS: cfg.DialTimeout.Milliseconds()})
	if resp.Status != "ok" {
		return "", fmt.Errorf("fresh confirmed publish failed: %s %s", resp.Status, resp.Error)
	}

	digest := snapshotDigest(want)
	return fmt.Sprintf("OK acks=%d keys=%d sha256=%s\n", len(want), uniqueKeys(want), digest), nil
}

func readOKWrites(path string) ([]confirmedWrite, error) {
	if strings.TrimSpace(path) == "" {
		return nil, fmt.Errorf("FUSS_HISTORY_PATH is required")
	}
	f, err := os.Open(path)
	if err != nil {
		return nil, err
	}
	defer f.Close()
	seen := map[confirmedWrite]struct{}{}
	var out []confirmedWrite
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
		if op.Key == "" {
			continue
		}
		write := confirmedWrite{Key: op.Key, Value: op.Value}
		if _, dup := seen[write]; dup {
			continue
		}
		seen[write] = struct{}{}
		out = append(out, write)
	}
	return out, sc.Err()
}

func uniqueKeys(want []confirmedWrite) int {
	keys := map[string]struct{}{}
	for _, write := range want {
		keys[write.Key] = struct{}{}
	}
	return len(keys)
}

func snapshotDigest(want []confirmedWrite) string {
	pairs := make([]string, 0, len(want))
	for _, write := range want {
		pairs = append(pairs, write.Key+" "+write.Value)
	}
	sort.Strings(pairs)
	h := sha256.New()
	for _, pair := range pairs {
		fmt.Fprintf(h, "%s\n", pair)
	}
	return hex.EncodeToString(h.Sum(nil))
}

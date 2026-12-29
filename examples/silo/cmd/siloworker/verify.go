package main

import (
	"bufio"
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"os"
	"path/filepath"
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

type objectStore interface {
	getObject(ctx context.Context, key string) (int, []byte, error)
	listKeys(ctx context.Context) (map[string]struct{}, error)
}

func verifyConvergence(store objectStore, historyPath, trialDir string) (string, error) {
	if historyPath == "" {
		return "", failVerify(trialDir, "FUSS_HISTORY_PATH is empty")
	}
	ops, err := readHistory(historyPath)
	if err != nil {
		return "", failVerify(trialDir, err.Error())
	}

	lastOK := make(map[string]string)
	okWrites := 0
	inlineOK := 0
	shardOK := 0
	for _, op := range ops {
		if op.Status != "ok" || (op.Op != "put" && op.Op != "cas") {
			continue
		}
		okWrites++
		lastOK[op.Key] = op.Value
		class, _, classErr := classForKey(op.Key)
		if classErr != nil {
			return "", failVerify(trialDir, classErr.Error())
		}
		if class == classInline {
			inlineOK++
		} else {
			shardOK++
		}
	}
	if okWrites == 0 {
		return "", failVerify(trialDir, "history "+historyPath+" has 0 StatusOK writes")
	}
	if inlineOK == 0 {
		return "", failVerify(trialDir, "history has 0 StatusOK inline writes")
	}
	if shardOK == 0 {
		return "", failVerify(trialDir, "history has 0 StatusOK sharded writes")
	}

	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	listed, err := store.listKeys(ctx)
	if err != nil {
		return "", failVerify(trialDir, "LIST failed: "+err.Error())
	}

	keys := make([]string, 0, len(lastOK))
	for key := range lastOK {
		keys = append(keys, key)
	}
	sort.Strings(keys)

	var digest strings.Builder
	for _, key := range keys {
		want := lastOK[key]
		if _, ok := listed[key]; !ok {
			return "", failVerify(trialDir, "LIST missing StatusOK key "+key)
		}
		code, body, err := store.getObject(ctx, key)
		if err != nil {
			return "", failVerify(trialDir, "GET "+key+": "+err.Error())
		}
		if code == http.StatusNotFound {
			return "", failVerify(trialDir, "GET missing StatusOK key "+key)
		}
		if code != http.StatusOK {
			return "", failVerify(trialDir, fmt.Sprintf("GET %s: HTTP %d", key, code))
		}
		got, class, err := decodePayload(body)
		if err != nil {
			return "", failVerify(trialDir, "GET "+key+": "+err.Error())
		}
		wantClass, _, _ := classForKey(key)
		if class != wantClass {
			return "", failVerify(trialDir, fmt.Sprintf("GET %s class %s want %s", key, class, wantClass))
		}
		if got != want {
			return "", failVerify(trialDir, fmt.Sprintf("GET %s value %q want %q", key, got, want))
		}
		fmt.Fprintf(&digest, "%s %s %s\n", key, class, got)
	}
	return digest.String(), nil
}

func readHistory(path string) ([]historyOp, error) {
	f, err := os.Open(path)
	if err != nil {
		return nil, err
	}
	defer f.Close()
	var ops []historyOp
	sc := bufio.NewScanner(f)
	sc.Buffer(make([]byte, 0, 64*1024), 4*1024*1024)
	for sc.Scan() {
		line := strings.TrimSpace(sc.Text())
		if line == "" {
			continue
		}
		var op historyOp
		if err := json.Unmarshal([]byte(line), &op); err != nil {
			return nil, fmt.Errorf("bad history line: %w", err)
		}
		ops = append(ops, op)
	}
	return ops, sc.Err()
}

func failVerify(trialDir, reason string) error {
	if trialDir != "" {
		_ = os.MkdirAll(trialDir, 0o755)
		path := filepath.Join(trialDir, "verify-errors.log")
		f, err := os.OpenFile(path, os.O_CREATE|os.O_APPEND|os.O_WRONLY, 0o644)
		if err == nil {
			_, _ = fmt.Fprintf(f, "%s\n", reason)
			_ = f.Close()
		}
	}
	return fmt.Errorf("%s", reason)
}

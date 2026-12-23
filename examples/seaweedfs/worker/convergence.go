package main

import (
	"bufio"
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"io"
	"net/http"
	"os"
	"sort"
	"strings"
	"time"
)

// VerifyConvergence reads every acknowledged key from all filer HTTP endpoints.
// It fails when the ack log is empty, a key is missing, or payloads differ.
func VerifyConvergence(ackPath, filersCSV string, allowEmpty bool) (string, error) {
	filers := splitFilers(filersCSV)
	if len(filers) != 3 {
		return "", fmt.Errorf("want 3 filer addresses, got %d", len(filers))
	}
	want, err := readAckLog(ackPath)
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
		return "", fmt.Errorf("ack log %s has 0 acknowledged keys", ackPath)
	}

	client := &http.Client{Timeout: 2 * time.Second}
	var b strings.Builder
	var firstDigest string
	for i, filer := range filers {
		got, err := readFilerKeys(client, filer, want)
		if err != nil {
			return "", fmt.Errorf("filer%d %s: %w", i, filer, err)
		}
		digest := snapshotDigest(got)
		fmt.Fprintf(&b, "filer%d keys=%d sha256=%s\n", i, len(got), digest)
		if i == 0 {
			firstDigest = digest
			continue
		}
		if digest != firstDigest {
			return "", fmt.Errorf("filer%d digest %s != filer0 digest %s", i, digest, firstDigest)
		}
		if err := compareSnapshots(want, got); err != nil {
			return "", fmt.Errorf("filer%d: %w", i, err)
		}
	}
	fmt.Fprintf(&b, "acks=%d\n", len(want))
	return b.String(), nil
}

func splitFilers(csv string) []string {
	var out []string
	for _, part := range strings.Split(csv, ",") {
		part = strings.TrimSpace(part)
		if part != "" {
			out = append(out, part)
		}
	}
	return out
}

func readAckLog(path string) (map[string]string, error) {
	f, err := os.Open(path)
	if err != nil {
		return nil, err
	}
	defer f.Close()
	want := map[string]string{}
	sc := bufio.NewScanner(f)
	for sc.Scan() {
		line := strings.TrimSpace(sc.Text())
		if line == "" {
			continue
		}
		key, value, ok := strings.Cut(line, " ")
		if !ok || key == "" {
			return nil, fmt.Errorf("malformed ack line %q", line)
		}
		want[key] = value
	}
	if err := sc.Err(); err != nil {
		return nil, err
	}
	return want, nil
}

func readFilerKeys(client *http.Client, filer string, want map[string]string) (map[string]string, error) {
	got := make(map[string]string, len(want))
	keys := make([]string, 0, len(want))
	for key := range want {
		keys = append(keys, key)
	}
	sort.Strings(keys)
	for _, key := range keys {
		value, found, err := httpGet(client, filer, key)
		if err != nil {
			return nil, err
		}
		if !found {
			return nil, fmt.Errorf("missing key %s", key)
		}
		if value != want[key] {
			return nil, fmt.Errorf("key %s value %q want %q", key, value, want[key])
		}
		got[key] = value
	}
	return got, nil
}

func httpGet(client *http.Client, filer, key string) (string, bool, error) {
	resp, err := client.Get(filerURL(filer, key))
	if err != nil {
		return "", false, err
	}
	defer resp.Body.Close()
	body, err := io.ReadAll(io.LimitReader(resp.Body, 1<<20))
	if err != nil {
		return "", false, err
	}
	if resp.StatusCode == http.StatusNotFound {
		return "", false, nil
	}
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		return "", false, fmt.Errorf("http %d", resp.StatusCode)
	}
	return string(body), true, nil
}

func snapshotDigest(got map[string]string) string {
	keys := make([]string, 0, len(got))
	for key := range got {
		keys = append(keys, key)
	}
	sort.Strings(keys)
	h := sha256.New()
	for _, key := range keys {
		fmt.Fprintf(h, "%s %s\n", key, got[key])
	}
	return hex.EncodeToString(h.Sum(nil))
}

func compareSnapshots(want, got map[string]string) error {
	if len(got) != len(want) {
		return fmt.Errorf("got %d keys want %d", len(got), len(want))
	}
	for key, value := range want {
		if got[key] != value {
			return fmt.Errorf("key %s value %q want %q", key, got[key], value)
		}
	}
	return nil
}

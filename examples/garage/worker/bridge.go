package main

import (
	"context"
	"fmt"
	"io"
	"net"
	"net/http"
	"os"
	"strings"
	"time"
)

// serveReadBridge exposes unsigned GET /kv/<key> for Fuss pipe_kv read-back.
// The body is the decoded fuss value, not the padded S3 object.
func serveReadBridge(listen, endpoint, bucket, credsPath string) error {
	mux := http.NewServeMux()
	mux.HandleFunc("/kv/", func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodGet {
			http.Error(w, "method", http.StatusMethodNotAllowed)
			return
		}
		key := strings.TrimPrefix(r.URL.Path, "/kv/")
		if key == "" || strings.Contains(key, "/") {
			http.Error(w, "bad key", http.StatusBadRequest)
			return
		}
		access, secret, err := waitCredentials(credsPath, 20*time.Second)
		if err != nil {
			http.Error(w, err.Error(), http.StatusServiceUnavailable)
			return
		}
		client := newS3Client(endpoint, bucket, access, secret, 20*time.Second)
		ctx, cancel := context.WithTimeout(r.Context(), 20*time.Second)
		defer cancel()
		code, body, err := client.getObject(ctx, key)
		if err != nil {
			http.Error(w, err.Error(), http.StatusServiceUnavailable)
			return
		}
		if code == http.StatusNotFound {
			w.WriteHeader(http.StatusNotFound)
			return
		}
		if code != http.StatusOK {
			http.Error(w, fmt.Sprintf("garage HTTP %d", code), http.StatusServiceUnavailable)
			return
		}
		value, err := decodePayload(body)
		if err != nil {
			http.Error(w, err.Error(), http.StatusBadGateway)
			return
		}
		w.Header().Set("Content-Type", "text/plain")
		_, _ = io.WriteString(w, value)
	})
	ln, err := net.Listen("tcp", listen)
	if err != nil {
		return err
	}
	fmt.Fprintf(os.Stderr, "garageworker http bridge on %s -> %s\n", listen, endpoint)
	return http.Serve(ln, mux)
}

func waitCredentials(path string, timeout time.Duration) (string, string, error) {
	deadline := time.Now().Add(timeout)
	var last error
	for time.Now().Before(deadline) {
		access, secret, err := readCredentialFile(path)
		if err == nil {
			return access, secret, nil
		}
		last = err
		time.Sleep(100 * time.Millisecond)
	}
	if last == nil {
		last = fmt.Errorf("credentials file %s is missing", path)
	}
	return "", "", last
}

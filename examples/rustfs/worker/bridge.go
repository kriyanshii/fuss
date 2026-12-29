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
func serveReadBridge(listen, endpoint, bucket, access, secret string) error {
	client := newS3Client(endpoint, bucket, access, secret, 20*time.Second)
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
			http.Error(w, fmt.Sprintf("rustfs HTTP %d", code), http.StatusServiceUnavailable)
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
	fmt.Fprintf(os.Stderr, "rustfsworker http bridge on %s -> %s\n", listen, endpoint)
	return http.Serve(ln, mux)
}

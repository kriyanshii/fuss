package main

import (
	"context"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/url"
	"os"
	"strings"
	"time"
)

// serveReadBridge exposes unsigned GET /kv/<key> for Fuss pipe_kv read-back
// and reverse-proxies every other path to Silo's S3 API. The client proxy
// fronts this listener, so isolate_client cuts live S3 traffic as well as
// the unsigned read-back path. The /kv body is the decoded fuss value, not
// the padded S3 object.
func serveReadBridge(listen, silo, bucket, access, secret string) error {
	client := newS3Client(silo, bucket, access, secret, 8*time.Second)
	upstream := silo
	if upstream != "" && !strings.Contains(upstream, "://") {
		upstream = "http://" + upstream
	}
	target, err := url.Parse(strings.TrimRight(upstream, "/"))
	if err != nil {
		return fmt.Errorf("silo endpoint: %w", err)
	}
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
		ctx, cancel := context.WithTimeout(r.Context(), 8*time.Second)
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
			http.Error(w, fmt.Sprintf("silo HTTP %d", code), http.StatusServiceUnavailable)
			return
		}
		value, _, err := decodePayload(body)
		if err != nil {
			http.Error(w, err.Error(), http.StatusBadGateway)
			return
		}
		w.Header().Set("Content-Type", "text/plain")
		_, _ = io.WriteString(w, value)
	})
	mux.HandleFunc("/", func(w http.ResponseWriter, r *http.Request) {
		proxyS3(w, r, target)
	})
	ln, err := net.Listen("tcp", listen)
	if err != nil {
		return err
	}
	fmt.Fprintf(os.Stderr, "siloworker http bridge on %s -> %s\n", listen, silo)
	return http.Serve(ln, mux)
}

// proxyS3 forwards a signed S3 request to Silo and keeps the original Host
// header so the signature still matches.
func proxyS3(w http.ResponseWriter, r *http.Request, target *url.URL) {
	outURL := *target
	outURL.Path = r.URL.Path
	outURL.RawQuery = r.URL.RawQuery
	out, err := http.NewRequestWithContext(r.Context(), r.Method, outURL.String(), r.Body)
	if err != nil {
		http.Error(w, err.Error(), http.StatusBadGateway)
		return
	}
	out.Header = r.Header.Clone()
	out.Host = r.Host
	out.ContentLength = r.ContentLength
	resp, err := http.DefaultTransport.RoundTrip(out)
	if err != nil {
		http.Error(w, err.Error(), http.StatusBadGateway)
		return
	}
	defer resp.Body.Close()
	for k, vs := range resp.Header {
		for _, v := range vs {
			w.Header().Add(k, v)
		}
	}
	w.WriteHeader(resp.StatusCode)
	_, _ = io.Copy(w, resp.Body)
}

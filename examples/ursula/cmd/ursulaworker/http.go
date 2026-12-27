package main

import (
	"bytes"
	"context"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strings"
	"time"
)

type httpResult struct {
	Status   int
	Header   http.Header
	Body     []byte
	Location string
}

func newHTTPClient() *http.Client {
	return &http.Client{
		CheckRedirect: func(req *http.Request, via []*http.Request) error {
			return http.ErrUseLastResponse
		},
	}
}

func normalizeBase(addr string) string {
	addr = strings.TrimSpace(addr)
	if addr == "" {
		return ""
	}
	if !strings.Contains(addr, "://") {
		addr = "http://" + addr
	}
	return strings.TrimRight(addr, "/")
}

func doHTTP(ctx context.Context, client *http.Client, method, rawURL string, body []byte, headers map[string]string) (httpResult, error) {
	var rdr io.Reader
	if body != nil {
		rdr = bytes.NewReader(body)
	}
	req, err := http.NewRequestWithContext(ctx, method, rawURL, rdr)
	if err != nil {
		return httpResult{}, err
	}
	for k, v := range headers {
		req.Header.Set(k, v)
	}
	resp, err := client.Do(req)
	if err != nil {
		return httpResult{}, err
	}
	defer resp.Body.Close()
	b, err := io.ReadAll(io.LimitReader(resp.Body, 8<<20))
	if err != nil {
		return httpResult{}, err
	}
	return httpResult{
		Status:   resp.StatusCode,
		Header:   resp.Header,
		Body:     b,
		Location: resp.Header.Get("Location"),
	}, nil
}

func resolveRedirect(current, location string) (string, error) {
	if location == "" {
		return "", fmt.Errorf("307 without Location")
	}
	base, err := url.Parse(current)
	if err != nil {
		return "", err
	}
	ref, err := url.Parse(location)
	if err != nil {
		return "", err
	}
	return base.ResolveReference(ref).String(), nil
}

func withTimeout(parent context.Context, timeout time.Duration) (context.Context, context.CancelFunc) {
	if timeout <= 0 {
		timeout = 2 * time.Second
	}
	if deadline, ok := parent.Deadline(); ok {
		remain := time.Until(deadline)
		if remain < timeout {
			timeout = remain
		}
	}
	return context.WithTimeout(parent, timeout)
}

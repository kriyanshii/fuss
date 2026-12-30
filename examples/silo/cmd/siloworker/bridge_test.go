package main

import (
	"io"
	"net/http"
	"net/http/httptest"
	"net/url"
	"testing"
)

func TestProxyS3PreservesHostAndPath(t *testing.T) {
	var gotHost, gotPath, gotQuery, gotAuth string
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		gotHost = r.Host
		gotPath = r.URL.Path
		gotQuery = r.URL.RawQuery
		gotAuth = r.Header.Get("Authorization")
		w.Header().Set("X-Silo", "ok")
		w.WriteHeader(http.StatusOK)
		_, _ = io.WriteString(w, "proxied")
	}))
	defer upstream.Close()

	target, err := url.Parse(upstream.URL)
	if err != nil {
		t.Fatal(err)
	}
	req := httptest.NewRequest(http.MethodPut, "http://127.0.0.1:19000/fuss/k0?x=1", nil)
	req.Host = "127.0.0.1:19000"
	req.Header.Set("Authorization", "AWS4-HMAC-SHA256 test")
	rec := httptest.NewRecorder()
	proxyS3(rec, req, target)
	if rec.Code != http.StatusOK {
		t.Fatalf("status %d body %s", rec.Code, rec.Body.String())
	}
	if rec.Body.String() != "proxied" {
		t.Fatalf("body %q", rec.Body.String())
	}
	if rec.Header().Get("X-Silo") != "ok" {
		t.Fatalf("missing upstream header")
	}
	if gotHost != "127.0.0.1:19000" {
		t.Fatalf("Host %q, want original signed host", gotHost)
	}
	if gotPath != "/fuss/k0" || gotQuery != "x=1" {
		t.Fatalf("path %q query %q", gotPath, gotQuery)
	}
	if gotAuth != "AWS4-HMAC-SHA256 test" {
		t.Fatalf("Authorization %q", gotAuth)
	}
}

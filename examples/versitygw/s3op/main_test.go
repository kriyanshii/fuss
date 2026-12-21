package main

import (
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func TestParseKeyNum(t *testing.T) {
	if got, err := parseKeyNum("k0"); err != nil || got != "0" {
		t.Fatalf("k0 -> %q %v", got, err)
	}
	if got, err := parseKeyNum("k117"); err != nil || got != "117" {
		t.Fatalf("k117 -> %q %v", got, err)
	}
	for _, bad := range []string{"", "k", "k-1", "bucket", "117"} {
		if _, err := parseKeyNum(bad); err == nil {
			t.Fatalf("non k<n> key %q was accepted", bad)
		}
	}
}

func TestPutAndGetNewExitCodes(t *testing.T) {
	t.Setenv("FUSS_INFO_EXIT_CODE", "120")
	payload := "v2-6"
	bucket := "/bucket-new-117"
	object := "/bucket-new-117/obj-117"

	t.Run("create and put 200 then get 200", func(t *testing.T) {
		srv := routeServer(t, func(w http.ResponseWriter, r *http.Request) {
			switch {
			case r.Method == http.MethodPut && r.URL.Path == bucket:
				w.WriteHeader(http.StatusOK)
			case r.Method == http.MethodPut && r.URL.Path == object:
				w.WriteHeader(http.StatusOK)
			case r.Method == http.MethodHead && r.URL.Path == bucket:
				w.WriteHeader(http.StatusOK)
			case r.Method == http.MethodGet && r.URL.Path == object:
				_, _ = io.WriteString(w, payload)
			default:
				http.NotFound(w, r)
			}
		})
		if got := run([]string{"put-new", srv.URL, "k117", payload, "ak", "sk"}); got != 0 {
			t.Fatalf("put-new exit %d", got)
		}
		var stdout strings.Builder
		code := captureStdout(&stdout, func() int {
			return run([]string{"get-new", srv.URL, "k117", "ignored", "ak", "sk"})
		})
		if code != 0 || stdout.String() != payload {
			t.Fatalf("get-new exit %d stdout %q", code, stdout.String())
		}
	})

	t.Run("create 200 put reset returns info exit", func(t *testing.T) {
		srv := routeServer(t, func(w http.ResponseWriter, r *http.Request) {
			if r.Method == http.MethodPut && r.URL.Path == bucket {
				w.WriteHeader(http.StatusOK)
				return
			}
			hj, ok := w.(http.Hijacker)
			if !ok {
				t.Fatal("no hijacker")
			}
			conn, _, err := hj.Hijack()
			if err != nil {
				t.Fatal(err)
			}
			conn.Close()
		})
		if got := run([]string{"put-new", srv.URL, "k117", payload, "ak", "sk"}); got != 120 {
			t.Fatalf("put-new exit %d, want 120", got)
		}
	})

	t.Run("bucket already exists then put 200", func(t *testing.T) {
		srv := routeServer(t, func(w http.ResponseWriter, r *http.Request) {
			if r.URL.Path == bucket {
				w.WriteHeader(http.StatusConflict)
				_, _ = io.WriteString(w, "<Code>BucketAlreadyOwnedByYou</Code>")
				return
			}
			w.WriteHeader(http.StatusOK)
		})
		if got := run([]string{"put-new", srv.URL, "k117", payload, "ak", "sk"}); got != 0 {
			t.Fatalf("put-new exit %d, want 0", got)
		}
	})

	t.Run("missing bucket is definitive absence", func(t *testing.T) {
		srv := routeServer(t, func(w http.ResponseWriter, r *http.Request) {
			w.WriteHeader(http.StatusNotFound)
			_, _ = io.WriteString(w, "NoSuchBucket")
		})
		var stdout strings.Builder
		code := captureStdout(&stdout, func() int {
			return run([]string{"get-new", srv.URL, "k117", "ignored", "ak", "sk"})
		})
		if code != 0 || stdout.String() != "" {
			t.Fatalf("get-new exit %d stdout %q", code, stdout.String())
		}
	})

	t.Run("missing object is definitive absence", func(t *testing.T) {
		srv := routeServer(t, func(w http.ResponseWriter, r *http.Request) {
			if r.Method == http.MethodHead {
				w.WriteHeader(http.StatusOK)
				return
			}
			w.WriteHeader(http.StatusNotFound)
			_, _ = io.WriteString(w, "NoSuchKey")
		})
		var stdout strings.Builder
		code := captureStdout(&stdout, func() int {
			return run([]string{"get-new", srv.URL, "k117", "ignored", "ak", "sk"})
		})
		if code != 0 || stdout.String() != "" {
			t.Fatalf("get-new exit %d stdout %q", code, stdout.String())
		}
	})
}

func TestPreexistingOps(t *testing.T) {
	dataDir := t.TempDir()
	payload := "v1-0"
	bucket := "/" + preexistingBucket
	object := "/" + preexistingBucket + "/obj-7"

	srv := routeServer(t, func(w http.ResponseWriter, r *http.Request) {
		switch {
		case r.Method == http.MethodPut && r.URL.Path == bucket:
			if err := os.MkdirAll(filepath.Join(dataDir, preexistingBucket), 0o755); err != nil {
				http.Error(w, err.Error(), http.StatusInternalServerError)
				return
			}
			w.WriteHeader(http.StatusOK)
		case r.Method == http.MethodPut && r.URL.Path == object:
			w.WriteHeader(http.StatusOK)
		case r.Method == http.MethodHead && r.URL.Path == bucket:
			w.WriteHeader(http.StatusOK)
		case r.Method == http.MethodGet && r.URL.Path == object:
			_, _ = io.WriteString(w, payload)
		default:
			http.NotFound(w, r)
		}
	})

	if got := run([]string{"init-preexisting", srv.URL, dataDir, "ak", "sk"}); got != 0 {
		t.Fatalf("init-preexisting exit %d", got)
	}
	if got := run([]string{"put-preexisting", srv.URL, "k7", payload, "ak", "sk"}); got != 0 {
		t.Fatalf("put-preexisting exit %d", got)
	}
	var stdout strings.Builder
	code := captureStdout(&stdout, func() int {
		return run([]string{"get-preexisting", srv.URL, "k7", "ignored", "ak", "sk"})
	})
	if code != 0 || stdout.String() != payload {
		t.Fatalf("get-preexisting exit %d stdout %q", code, stdout.String())
	}
}

func routeServer(t *testing.T, h http.HandlerFunc) *httptest.Server {
	t.Helper()
	srv := httptest.NewServer(h)
	t.Cleanup(srv.Close)
	return srv
}

func captureStdout(dst *strings.Builder, fn func() int) int {
	old := os.Stdout
	r, w, err := os.Pipe()
	if err != nil {
		panic(err)
	}
	os.Stdout = w
	code := fn()
	w.Close()
	os.Stdout = old
	_, _ = io.Copy(dst, r)
	r.Close()
	return code
}

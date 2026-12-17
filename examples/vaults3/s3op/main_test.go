package main

import (
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"strings"
	"testing"
)

func TestMapKey(t *testing.T) {
	bucket, objectKey, err := mapKey("k0")
	if err != nil || bucket != "b-0" || objectKey != "dir1/dir2/dir3/k-0" {
		t.Fatalf("k0 -> %s %s %v", bucket, objectKey, err)
	}
	bucket, objectKey, err = mapKey("k12")
	if err != nil || bucket != "b-12" || objectKey != "dir1/dir2/dir3/k-12" {
		t.Fatalf("k12 -> %s %s %v", bucket, objectKey, err)
	}
	if _, _, err := mapKey("bucket"); err == nil {
		t.Fatal("non k<n> key was accepted")
	}
}

func TestPutAndGetExitCodes(t *testing.T) {
	t.Setenv("FUSS_INFO_EXIT_CODE", "120")
	payload := "v1-0"
	object := "/b-0/dir1/dir2/dir3/k-0"

	t.Run("both 200", func(t *testing.T) {
		srv := routeServer(t, func(w http.ResponseWriter, r *http.Request) {
			switch {
			case r.Method == http.MethodPut && r.URL.Path == "/b-0":
				w.WriteHeader(200)
			case r.Method == http.MethodPut && r.URL.Path == object:
				w.WriteHeader(200)
			case r.Method == http.MethodHead && r.URL.Path == "/b-0":
				w.WriteHeader(200)
			case r.Method == http.MethodGet && r.URL.Path == object:
				_, _ = io.WriteString(w, payload)
			default:
				http.NotFound(w, r)
			}
		})
		if got := run([]string{"put", srv.URL, "k0", payload, "ak", "sk"}); got != 0 {
			t.Fatalf("put exit %d", got)
		}
		var stdout strings.Builder
		code := captureStdout(&stdout, func() int {
			return run([]string{"get", srv.URL, "k0", "", "ak", "sk"})
		})
		if code != 0 || stdout.String() != payload {
			t.Fatalf("get exit %d stdout %q", code, stdout.String())
		}
	})

	t.Run("create 200 put reset", func(t *testing.T) {
		srv := routeServer(t, func(w http.ResponseWriter, r *http.Request) {
			if r.Method == http.MethodPut && r.URL.Path == "/b-0" {
				w.WriteHeader(200)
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
		if got := run([]string{"put", srv.URL, "k0", payload, "ak", "sk"}); got != 120 {
			t.Fatalf("put exit %d, want 120", got)
		}
	})

	t.Run("create 400", func(t *testing.T) {
		srv := routeServer(t, func(w http.ResponseWriter, r *http.Request) {
			w.WriteHeader(400)
			_, _ = io.WriteString(w, "InvalidBucketName")
		})
		if got := run([]string{"put", srv.URL, "k0", payload, "ak", "sk"}); got != 1 {
			t.Fatalf("put exit %d, want 1", got)
		}
	})

	t.Run("create 500", func(t *testing.T) {
		srv := routeServer(t, func(w http.ResponseWriter, r *http.Request) {
			w.WriteHeader(500)
		})
		if got := run([]string{"put", srv.URL, "k0", payload, "ak", "sk"}); got != 120 {
			t.Fatalf("put exit %d, want 120", got)
		}
	})

	t.Run("bucket exists then put 200", func(t *testing.T) {
		srv := routeServer(t, func(w http.ResponseWriter, r *http.Request) {
			if r.URL.Path == "/b-0" {
				w.WriteHeader(409)
				_, _ = io.WriteString(w, "<Code>BucketAlreadyExists</Code>")
				return
			}
			w.WriteHeader(200)
		})
		if got := run([]string{"put", srv.URL, "k0", payload, "ak", "sk"}); got != 0 {
			t.Fatalf("put exit %d, want 0", got)
		}
	})

	t.Run("missing bucket is absence", func(t *testing.T) {
		srv := routeServer(t, func(w http.ResponseWriter, r *http.Request) {
			w.WriteHeader(404)
			_, _ = io.WriteString(w, "NoSuchBucket")
		})
		var stdout strings.Builder
		code := captureStdout(&stdout, func() int {
			return run([]string{"get", srv.URL, "k0", "", "ak", "sk"})
		})
		if code != 0 || stdout.String() != "" {
			t.Fatalf("get exit %d stdout %q", code, stdout.String())
		}
	})

	t.Run("missing object is absence", func(t *testing.T) {
		srv := routeServer(t, func(w http.ResponseWriter, r *http.Request) {
			if r.Method == http.MethodHead {
				w.WriteHeader(200)
				return
			}
			w.WriteHeader(404)
			_, _ = io.WriteString(w, "NoSuchKey")
		})
		var stdout strings.Builder
		code := captureStdout(&stdout, func() int {
			return run([]string{"get", srv.URL, "k0", "", "ak", "sk"})
		})
		if code != 0 || stdout.String() != "" {
			t.Fatalf("get exit %d stdout %q", code, stdout.String())
		}
	})

	t.Run("get transport error", func(t *testing.T) {
		srv := routeServer(t, func(w http.ResponseWriter, r *http.Request) {
			hj, _ := w.(http.Hijacker)
			conn, _, _ := hj.Hijack()
			conn.Close()
		})
		if got := run([]string{"get", srv.URL, "k0", "", "ak", "sk"}); got != 1 {
			t.Fatalf("get exit %d, want 1", got)
		}
	})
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

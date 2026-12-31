package s3client

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"
)

func TestAWSSigV4GetObjectVector(t *testing.T) {
	req, err := http.NewRequest(http.MethodGet, "https://examplebucket.s3.amazonaws.com/test.txt", nil)
	if err != nil {
		t.Fatal(err)
	}
	req.Header.Set("Range", "bytes=0-9")
	req.Host = "examplebucket.s3.amazonaws.com"
	now := time.Date(2013, 5, 24, 0, 0, 0, 0, time.UTC)
	signRequest(req, nil, "AKIAIOSFODNN7EXAMPLE", "wJalrXUtnFEMI/K7MDENG/bPxRfiCYEXAMPLEKEY", "us-east-1", now)
	got := req.Header.Get("Authorization")
	wantSig := "f0e8bdb87c964420e857bd35b5d6ed310bd44f0170aba48dd91039c6036bdb41"
	if !strings.Contains(got, "Signature="+wantSig) {
		t.Fatalf("Authorization = %q, want signature %s", got, wantSig)
	}
	if req.Header.Get("X-Amz-Content-Sha256") != emptyPayloadHash {
		t.Fatalf("payload hash %q", req.Header.Get("X-Amz-Content-Sha256"))
	}
}

func TestEncodeDecodePayload(t *testing.T) {
	enc, err := EncodePayload("c1-s2", 128)
	if err != nil {
		t.Fatal(err)
	}
	if len(enc.Body) != 128 {
		t.Fatalf("len %d", len(enc.Body))
	}
	tok, err := DecodePayload(enc.Body)
	if err != nil || tok != "c1-s2" {
		t.Fatalf("decode %q %v", tok, err)
	}
	enc.Body[len(enc.Body)-1] ^= 0xff
	if _, err := DecodePayload(enc.Body); err == nil {
		t.Fatal("expected crc mismatch")
	}
}

func TestClassifyTable(t *testing.T) {
	cases := []struct {
		kind   OpKind
		status int
		code   string
		want   OutcomeClass
	}{
		{OpPut, 200, "", OutcomeOK},
		{OpDelete, 204, "", OutcomeOK},
		{OpGet, 404, "NoSuchKey", OutcomeNotFound},
		{OpGet, 404, "NoSuchBucket", OutcomeProtocolError},
		{OpPutIfAbsent, 412, "PreconditionFailed", OutcomePrecondFailed},
		{OpPutIfMatch, 404, "NoSuchKey", OutcomePrecondFailed},
		{OpPutIfMatch, 404, "NoSuchBucket", OutcomeProtocolError},
		{OpPutIfAbsent, 404, "NoSuchKey", OutcomeProtocolError},
		{OpPut, 404, "NoSuchKey", OutcomeProtocolError},
		{OpPut, 503, "SlowDown", OutcomeIndeterminate},
		{OpPut, 409, "OperationAborted", OutcomeIndeterminate},
		{OpPut, 409, "ConditionalRequestConflict", OutcomeIndeterminate},
		{OpPut, 409, "", OutcomeIndeterminate},
		{OpPut, 400, "BadDigest", OutcomeProtocolError},
		{OpGet, 403, "SignatureDoesNotMatch", OutcomeProtocolError},
	}
	for _, tc := range cases {
		got := classifyResponse(tc.kind, tc.status, tc.code, nil)
		if got.Class != tc.want {
			t.Errorf("%s %d %s: got %s want %s", tc.kind, tc.status, tc.code, got.Class, tc.want)
		}
	}
}

func TestExecutePutGetAndNoRetry(t *testing.T) {
	var hits atomic.Int32
	store := map[string][]byte{}
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		hits.Add(1)
		if r.Header.Get("Authorization") == "" || r.Header.Get("X-Amz-Content-Sha256") == "" {
			http.Error(w, "unsigned", http.StatusForbidden)
			return
		}
		body, _ := io.ReadAll(r.Body)
		sum := sha256.Sum256(body)
		if r.Header.Get("X-Amz-Content-Sha256") != hex.EncodeToString(sum[:]) && !(len(body) == 0 && r.Header.Get("X-Amz-Content-Sha256") == emptyPayloadHash) {
			w.WriteHeader(http.StatusBadRequest)
			_, _ = w.Write([]byte(`<Error><Code>XAmzContentSHA256Mismatch</Code></Error>`))
			return
		}
		switch {
		case r.Method == http.MethodPut && strings.Count(strings.TrimPrefix(r.URL.Path, "/"), "/") == 0:
			w.WriteHeader(http.StatusOK)
		case r.Method == http.MethodPut:
			if r.URL.Query().Get("fail") == "1" {
				w.WriteHeader(http.StatusServiceUnavailable)
				return
			}
			store[r.URL.Path] = append([]byte(nil), body...)
			w.Header().Set("ETag", `"abc"`)
			w.WriteHeader(http.StatusOK)
		case r.Method == http.MethodGet:
			obj, ok := store[r.URL.Path]
			if !ok {
				w.WriteHeader(http.StatusNotFound)
				_, _ = w.Write([]byte(`<Error><Code>NoSuchKey</Code></Error>`))
				return
			}
			w.Header().Set("ETag", `"abc"`)
			w.WriteHeader(http.StatusOK)
			_, _ = w.Write(obj)
		default:
			w.WriteHeader(http.StatusMethodNotAllowed)
		}
	}))
	defer srv.Close()

	cli, err := NewClient(Config{
		Bucket: "b", Region: "us-east-1", AccessKey: "ak", SecretKey: "sk",
		RequestTimeout: 2 * time.Second, PayloadBytes: 128,
	})
	if err != nil {
		t.Fatal(err)
	}
	defer cli.CloseIdleConnections()
	if err := cli.EnsureBucket(context.Background(), srv.URL); err != nil {
		t.Fatal(err)
	}
	put := cli.Execute(context.Background(), srv.URL, OpInput{Kind: OpPut, Key: "k0", ValueToken: "c0-s1"})
	if put.Class != OutcomeOK {
		t.Fatalf("put %+v", put)
	}
	get := cli.Execute(context.Background(), srv.URL, OpInput{Kind: OpGet, Key: "k0"})
	if get.Class != OutcomeOK || get.ValueToken != "c0-s1" {
		t.Fatalf("get %+v", get)
	}
	miss := cli.Execute(context.Background(), srv.URL, OpInput{Kind: OpGet, Key: "missing"})
	if miss.Class != OutcomeNotFound {
		t.Fatalf("miss %+v", miss)
	}

	before := hits.Load()
	failSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		hits.Add(1)
		w.WriteHeader(http.StatusServiceUnavailable)
	}))
	defer failSrv.Close()
	out := cli.Execute(context.Background(), failSrv.URL, OpInput{Kind: OpPut, Key: "k0", ValueToken: "c0-s2"})
	if out.Class != OutcomeIndeterminate {
		t.Fatalf("503 classified %+v", out)
	}
	if hits.Load()-before != 1 {
		t.Fatalf("client retried: hits delta %d", hits.Load()-before)
	}

	for _, kind := range []OpKind{OpGet, OpPut} {
		var resetHits atomic.Int32
		resetSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			resetHits.Add(1)
			hj, ok := w.(http.Hijacker)
			if !ok {
				t.Fatal("hijack unsupported")
			}
			conn, _, err := hj.Hijack()
			if err != nil {
				t.Fatal(err)
			}
			_ = conn.Close()
		}))
		out := cli.Execute(context.Background(), resetSrv.URL, OpInput{Kind: kind, Key: "k0", ValueToken: "c0-s3"})
		resetSrv.Close()
		if out.Class != OutcomeIndeterminate {
			t.Fatalf("%s reset classified %+v", kind, out)
		}
		if resetHits.Load() != 1 {
			t.Fatalf("%s reset retried: hits %d", kind, resetHits.Load())
		}
	}
}

func TestExecuteCancelledContext(t *testing.T) {
	cli, err := NewClient(Config{Bucket: "b", AccessKey: "ak", SecretKey: "sk", PayloadBytes: 128})
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	out := cli.Execute(ctx, "http://127.0.0.1:1", OpInput{Kind: OpGet, Key: "k0"})
	if out.Class != OutcomeIndeterminate {
		t.Fatalf("cancelled ctx %+v", out)
	}

	var hits atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		hits.Add(1)
		w.WriteHeader(http.StatusOK)
	}))
	defer srv.Close()
	put := cli.Execute(ctx, srv.URL, OpInput{Kind: OpPut, Key: "k0", ValueToken: "c0-s1"})
	if put.Class != OutcomeIndeterminate {
		t.Fatalf("cancelled put %+v", put)
	}
	if hits.Load() != 0 {
		t.Fatalf("cancelled put dialed: hits %d", hits.Load())
	}
}

func TestListTruncatedIsProtocolError(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte(`<ListBucketResult><IsTruncated>true</IsTruncated><Contents><Key>k0</Key></Contents></ListBucketResult>`))
	}))
	defer srv.Close()
	cli, err := NewClient(Config{Bucket: "b", AccessKey: "ak", SecretKey: "sk"})
	if err != nil {
		t.Fatal(err)
	}
	out := cli.Execute(context.Background(), srv.URL, OpInput{Kind: OpListV2})
	if out.Class != OutcomeProtocolError {
		t.Fatalf("truncated list %+v", out)
	}
}

func TestGetCorruptBody(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("ETag", `"x"`)
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte("not-an-envelope"))
	}))
	defer srv.Close()
	cli, err := NewClient(Config{Bucket: "b", AccessKey: "ak", SecretKey: "sk"})
	if err != nil {
		t.Fatal(err)
	}
	out := cli.Execute(context.Background(), srv.URL, OpInput{Kind: OpGet, Key: "k0"})
	if out.Class != OutcomeCorruptBody {
		t.Fatalf("got %+v", out)
	}
}

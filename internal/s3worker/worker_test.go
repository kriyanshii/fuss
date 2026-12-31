package s3worker

import (
	"context"
	"crypto/md5"
	"crypto/sha256"
	"encoding/hex"
	"encoding/xml"
	"io"
	"math"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/kriyanshii/fuss/history"
	"github.com/kriyanshii/fuss/internal/s3check"
	"github.com/kriyanshii/fuss/internal/s3client"
)

type memObj struct {
	body []byte
	etag string
}

type memS3Server struct {
	mu      sync.Mutex
	buckets map[string]map[string]memObj
}

func newMemS3Server() *memS3Server {
	return &memS3Server{buckets: make(map[string]map[string]memObj)}
}

func (s *memS3Server) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	if r.Header.Get("Authorization") == "" || !strings.HasPrefix(r.Header.Get("Authorization"), "AWS4-HMAC-SHA256 ") {
		w.WriteHeader(http.StatusForbidden)
		_, _ = w.Write([]byte(`<Error><Code>SignatureDoesNotMatch</Code></Error>`))
		return
	}
	body, _ := io.ReadAll(r.Body)
	sum := sha256.Sum256(body)
	wantHash := hex.EncodeToString(sum[:])
	if len(body) == 0 {
		wantHash = "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855"
	}
	if r.Header.Get("X-Amz-Content-Sha256") != wantHash {
		w.WriteHeader(http.StatusBadRequest)
		_, _ = w.Write([]byte(`<Error><Code>XAmzContentSHA256Mismatch</Code></Error>`))
		return
	}

	trimmed := strings.TrimPrefix(r.URL.Path, "/")
	bucket, key, hasKey := strings.Cut(trimmed, "/")

	s.mu.Lock()
	defer s.mu.Unlock()

	if !hasKey || key == "" {
		switch r.Method {
		case http.MethodPut:
			if _, ok := s.buckets[bucket]; !ok {
				s.buckets[bucket] = make(map[string]memObj)
			}
			w.WriteHeader(http.StatusOK)
			return
		case http.MethodGet:
			objs, ok := s.buckets[bucket]
			if !ok {
				w.WriteHeader(http.StatusNotFound)
				_, _ = w.Write([]byte(`<Error><Code>NoSuchBucket</Code></Error>`))
				return
			}
			prefix := r.URL.Query().Get("prefix")
			type item struct {
				Key  string `xml:"Key"`
				ETag string `xml:"ETag"`
			}
			type resp struct {
				XMLName     xml.Name `xml:"ListBucketResult"`
				IsTruncated bool     `xml:"IsTruncated"`
				Contents    []item   `xml:"Contents"`
			}
			var keys []string
			for k := range objs {
				if prefix == "" || strings.HasPrefix(k, prefix) {
					keys = append(keys, k)
				}
			}
			sort.Strings(keys)
			out := resp{IsTruncated: false}
			for _, k := range keys {
				out.Contents = append(out.Contents, item{Key: k, ETag: `"` + objs[k].etag + `"`})
			}
			b, _ := xml.Marshal(out)
			w.WriteHeader(http.StatusOK)
			_, _ = w.Write(b)
			return
		}
	}

	objs, ok := s.buckets[bucket]
	if !ok {
		w.WriteHeader(http.StatusNotFound)
		_, _ = w.Write([]byte(`<Error><Code>NoSuchBucket</Code></Error>`))
		return
	}

	switch r.Method {
	case http.MethodPut:
		cur, exists := objs[key]
		if r.Header.Get("If-None-Match") == "*" && exists {
			w.WriteHeader(http.StatusPreconditionFailed)
			_, _ = w.Write([]byte(`<Error><Code>PreconditionFailed</Code></Error>`))
			return
		}
		if ifMatch := strings.Trim(r.Header.Get("If-Match"), `"`); ifMatch != "" {
			if !exists || cur.etag != ifMatch {
				w.WriteHeader(http.StatusPreconditionFailed)
				_, _ = w.Write([]byte(`<Error><Code>PreconditionFailed</Code></Error>`))
				return
			}
		}
		digest := md5.Sum(body)
		etag := hex.EncodeToString(digest[:])
		objs[key] = memObj{body: append([]byte(nil), body...), etag: etag}
		w.Header().Set("ETag", `"`+etag+`"`)
		w.WriteHeader(http.StatusOK)
	case http.MethodGet:
		cur, exists := objs[key]
		if !exists {
			w.WriteHeader(http.StatusNotFound)
			_, _ = w.Write([]byte(`<Error><Code>NoSuchKey</Code></Error>`))
			return
		}
		w.Header().Set("ETag", `"`+cur.etag+`"`)
		w.Header().Set("Content-Length", itoa(len(cur.body)))
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write(cur.body)
	case http.MethodDelete:
		delete(objs, key)
		w.WriteHeader(http.StatusNoContent)
	}
}

func itoa(n int) string {
	if n == 0 {
		return "0"
	}
	var buf [20]byte
	i := len(buf)
	for n > 0 {
		i--
		buf[i] = byte('0' + n%10)
		n /= 10
	}
	return string(buf[i:])
}

func TestEndpointRotatorNodeFileHotReload(t *testing.T) {
	dir := t.TempDir()
	nodeFile := filepath.Join(dir, "nodes.txt")
	if err := os.WriteFile(nodeFile, []byte("node_0=http://127.0.0.1:9001\n# comment\nhttp://127.0.0.1:9002/\n"), 0o600); err != nil {
		t.Fatalf("WriteFile: %v", err)
	}
	rot := NewEndpointRotator([]string{"http://127.0.0.1:9999"}, nodeFile)
	snap := rot.Snapshot()
	if len(snap) != 2 || snap[0] != "http://127.0.0.1:9001" || snap[1] != "http://127.0.0.1:9002" {
		t.Fatalf("unexpected node_file snapshot: %v", snap)
	}
}

func TestRunnerEndToEndLinearizable(t *testing.T) {
	srv := httptest.NewServer(newMemS3Server())
	defer srv.Close()

	log := history.NewLog(time.Now())
	runner, err := NewRunner(Config{
		Client: s3client.Config{
			Bucket: "fuss-test", Region: "us-east-1", AccessKey: "test-ak", SecretKey: "test-sk",
			RequestTimeout: 2 * time.Second, PayloadBytes: 128,
		},
		Endpoints:         []string{srv.URL},
		KeyPrefix:         "t/",
		KeyCount:          3,
		Concurrency:       2,
		Seed:              101,
		OpInterval:        5 * time.Millisecond,
		EnableConditional: true,
		EnableListCheck:   true,
	}, log)
	if err != nil {
		t.Fatalf("NewRunner: %v", err)
	}
	defer runner.Close()

	if err := runner.Bootstrap(context.Background()); err != nil {
		t.Fatalf("Bootstrap: %v", err)
	}

	runCtx, cancel := context.WithTimeout(context.Background(), 180*time.Millisecond)
	defer cancel()
	runner.Run(runCtx)

	if err := runner.RunDurabilitySweep(context.Background()); err != nil {
		t.Fatalf("RunDurabilitySweep: %v", err)
	}

	ops := runner.Recorder().Snapshot()
	if len(ops) < 10 {
		t.Fatalf("expected at least 10 ops, got %d", len(ops))
	}
	if runner.Recorder().Inflight() != 0 {
		t.Fatalf("expected 0 inflight after Run, got %d", runner.Recorder().Inflight())
	}
	if len(log.Snapshot()) != len(ops) {
		t.Fatalf("history records %d, s3 ops %d", len(log.Snapshot()), len(ops))
	}

	res := s3check.CheckAll(ops, s3check.CheckConfig{StrictETagMatch: true}, verifyLinearizableSlice)
	if !res.Pass {
		t.Fatalf("CheckAll failed: %+v", res)
	}
}

func TestRunnerSkipsCancelledUnsentOps(t *testing.T) {
	srv := httptest.NewServer(newMemS3Server())
	defer srv.Close()

	log := history.NewLog(time.Now())
	runner, err := NewRunner(Config{
		Client: s3client.Config{
			Bucket: "fuss-test", Region: "us-east-1", AccessKey: "test-ak", SecretKey: "test-sk",
			RequestTimeout: 2 * time.Second, PayloadBytes: 128,
		},
		Endpoints:   []string{srv.URL},
		KeyPrefix:   "t/",
		KeyCount:    2,
		Concurrency: 1,
		Seed:        7,
	}, log)
	if err != nil {
		t.Fatal(err)
	}
	defer runner.Close()
	if err := runner.Bootstrap(context.Background()); err != nil {
		t.Fatal(err)
	}
	before := len(runner.Recorder().Snapshot())
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	runner.Run(ctx)
	if got := len(runner.Recorder().Snapshot()); got != before {
		t.Fatalf("cancelled run recorded %d ops, want %d", got, before)
	}
	if err := runner.RunDurabilitySweep(ctx); err == nil {
		t.Fatal("cancelled sweep succeeded")
	}
	if got := len(runner.Recorder().Snapshot()); got != before {
		t.Fatalf("cancelled sweep recorded %d ops, want %d", got, before)
	}
}

func verifyLinearizableSlice(model *s3check.S3ObjectModel, ops []s3check.TimedOp) bool {
	if len(ops) == 0 {
		return true
	}
	n := len(ops)
	if n > 63 {
		return false
	}
	type memoKey struct {
		mask  uint64
		state s3check.S3ObjectState
	}
	failed := make(map[memoKey]struct{})
	var dfs func(uint64, s3check.S3ObjectState) bool
	dfs = func(mask uint64, state s3check.S3ObjectState) bool {
		if mask == (uint64(1)<<n)-1 {
			return true
		}
		mk := memoKey{mask: mask, state: state}
		if _, bad := failed[mk]; bad {
			return false
		}
		minRet := int64(math.MaxInt64)
		for i := 0; i < n; i++ {
			if (mask&(uint64(1)<<i)) == 0 && ops[i].Return < minRet {
				minRet = ops[i].Return
			}
		}
		for i := 0; i < n; i++ {
			if (mask&(uint64(1)<<i)) != 0 || ops[i].Call > minRet {
				continue
			}
			ok, next := model.Step(state, ops[i].Input, ops[i].Output)
			if ok && dfs(mask|(uint64(1)<<i), next) {
				return true
			}
		}
		failed[mk] = struct{}{}
		return false
	}
	return dfs(0, model.Init())
}

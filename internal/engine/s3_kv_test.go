package engine

import (
	"context"
	"crypto/md5"
	"crypto/sha256"
	"encoding/hex"
	"encoding/xml"
	"io"
	"math/rand"
	"net/http"
	"net/http/httptest"
	"sort"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/kriyanshii/fuss/history"
	"github.com/kriyanshii/fuss/internal/s3check"
	"github.com/kriyanshii/fuss/internal/s3client"
)

const s3KVScenario = `name: s3-fixture
topology: {nodes: 1}
nemesis: {duration: 1s, interval: 1s, actions: [{type: heal_all}]}
workload:
  driver: s3_kv
  workers: 2
  rate: 40
  timeout: 1s
  targets: TARGET
  s3:
    bucket: fuss
    access_key: test
    secret_key: secret
    key_count: 2
    payload_bytes: 128
    enable_conditional: true
    enable_list_check: true
check:
  porcupine: {timeout: 2s}
`

func TestS3KVLoadsAndRejectsUnsupportedChecks(t *testing.T) {
	y, err := LoadYAMLTarget(writeYAML(t, strings.Replace(s3KVScenario, "TARGET", "127.0.0.1:9", 1)))
	if err != nil {
		t.Fatal(err)
	}
	if y.cfg.Workload.Driver != "s3_kv" || y.cfg.Workload.S3.Bucket != "fuss" {
		t.Fatalf("loaded s3_kv: %+v", y.cfg.Workload)
	}
	if !y.cfg.Workload.S3.strictETag() {
		t.Fatal("strict_etag_match should default true")
	}

	for _, tc := range []struct{ name, body, want string }{
		{"missing bucket", strings.Replace(s3KVScenario, "    bucket: fuss\n", "", 1), "s3_kv requires workload.s3.bucket"},
		{"verify_acks", s3KVScenario + "  verify_acks: true\n", "check.verify_acks is not supported for s3_kv"},
		{"check set", s3KVScenario + "  set: {}\n", "check.set is not supported for s3_kv"},
		{"missing checker", strings.Replace(s3KVScenario, "check:\n  porcupine: {timeout: 2s}\n", "", 1), "s3_kv requires check.porcupine or properties.always porcupine"},
		{"property set", s3KVScenario + "properties:\n  always:\n    - set: {}\n", "check.set is not supported for s3_kv"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			body := strings.Replace(tc.body, "TARGET", "127.0.0.1:9", 1)
			if _, err := LoadYAMLTarget(writeYAML(t, body)); err == nil || !strings.Contains(err.Error(), tc.want) {
				t.Fatalf("LoadYAMLTarget error = %v, want %q", err, tc.want)
			}
		})
	}
}

func TestS3CoreChecksVerdicts(t *testing.T) {
	ok := history.OpRecord{
		Process: 1, Op: history.OpPutIfAbsent, Key: "k0", Value: "c1-s1",
		CallNS: 10, ReturnNS: 30, Status: history.StatusOK,
		S3: &history.S3OpMeta{OutcomeClass: string(s3client.OutcomeOK), ExpectedWriteETag: "etag1", ReturnedETag: "etag1"},
	}
	fail := history.OpRecord{
		Process: 2, Op: history.OpPutIfAbsent, Key: "k0", Value: "c2-s1",
		CallNS: 15, ReturnNS: 35, Status: history.StatusFail,
		S3: &history.S3OpMeta{OutcomeClass: string(s3client.OutcomePrecondFailed), ExpectedWriteETag: "etag2"},
	}
	get := history.OpRecord{
		Process: 1, Op: history.OpGet, Key: "k0", Value: "c1-s1", Found: true,
		CallNS: 40, ReturnNS: 50, Status: history.StatusOK,
		S3: &history.S3OpMeta{OutcomeClass: string(s3client.OutcomeOK), ReturnedETag: "etag1"},
	}
	cr, _ := runCoreChecks(coreSpec{ops: []history.OpRecord{ok, fail, get}, s3: true, porcupine: true, porcupineTimeout: time.Second, s3StrictETag: true})
	if cr.Verdict != "PASS" {
		t.Fatalf("clean s3 history: %+v", cr)
	}

	dup := fail
	dup.Status = history.StatusOK
	dup.S3 = &history.S3OpMeta{OutcomeClass: string(s3client.OutcomeOK), ExpectedWriteETag: "etag2", ReturnedETag: "etag2"}
	cr, _ = runCoreChecks(coreSpec{
		ops: []history.OpRecord{ok, dup}, s3: true, porcupine: true, porcupineTimeout: time.Second, s3StrictETag: true,
		eventually: &yamlEventuallyCheck{N: 1},
	})
	if cr.Verdict != "NONLINEARIZABLE" || cr.Reason != s3check.ReasonLinearizability {
		t.Fatalf("split brain should outrank liveness: %+v", cr)
	}

	cr, _ = runCoreChecks(coreSpec{ops: nil, s3: true, porcupine: true, porcupineTimeout: time.Second})
	if cr.Verdict != "UNKNOWN" || cr.Reason != "empty_history" {
		t.Fatalf("vacuous empty s3 history: %+v", cr)
	}

	getOnly := history.OpRecord{
		Process: 1, Op: history.OpGet, Key: "k0", CallNS: 10, ReturnNS: 20, Status: history.StatusOK,
		S3: &history.S3OpMeta{OutcomeClass: string(s3client.OutcomeNotFound)},
	}
	cr, _ = runCoreChecks(coreSpec{ops: []history.OpRecord{getOnly}, s3: true, porcupine: true, porcupineTimeout: time.Second, s3StrictETag: true})
	if cr.Verdict != "UNKNOWN" || cr.Reason != "no_acknowledged_writes" {
		t.Fatalf("GET-only s3 history: %+v", cr)
	}

	failedPut := history.OpRecord{
		Process: 1, Op: history.OpPut, Key: "k0", Value: "c1-s1",
		CallNS: 10, ReturnNS: 20, Status: history.StatusInfo,
		S3: &history.S3OpMeta{OutcomeClass: string(s3client.OutcomeIndeterminate)},
	}
	cr, _ = runCoreChecks(coreSpec{ops: []history.OpRecord{failedPut, getOnly}, s3: true, porcupine: true, porcupineTimeout: time.Second, s3StrictETag: true})
	if cr.Verdict == "PASS" {
		t.Fatalf("all-writes-failed s3 history passed: %+v", cr)
	}

	list := history.OpRecord{
		Process: 1, Op: history.OpListV2, CallNS: 60, ReturnNS: 70, Status: history.StatusOK,
		S3: &history.S3OpMeta{OutcomeClass: string(s3client.OutcomeOK), ListedKeys: []string{"ghost"}},
	}
	cr, _ = runCoreChecks(coreSpec{ops: []history.OpRecord{ok, list}, s3: true, porcupine: true, porcupineTimeout: time.Second, s3StrictETag: true})
	if cr.Verdict != "FAIL" || cr.Reason != s3check.ReasonListPhantomKey {
		t.Fatalf("phantom list key: %+v", cr)
	}

	corrupt := get
	corrupt.S3 = &history.S3OpMeta{OutcomeClass: string(s3client.OutcomeCorruptBody)}
	corrupt.Status = history.StatusFail
	cr, _ = runCoreChecks(coreSpec{ops: []history.OpRecord{ok, corrupt}, s3: true, porcupine: true, porcupineTimeout: time.Second, s3StrictETag: true})
	if cr.Verdict != "FAIL" || cr.Reason != s3check.ReasonCorruptBody {
		t.Fatalf("corrupt body: %+v", cr)
	}
}

func TestS3KVWorkloadRecordsAndSweeps(t *testing.T) {
	srv := httptest.NewServer(newEngineMemS3())
	t.Cleanup(srv.Close)

	body := strings.Replace(s3KVScenario, "TARGET", strings.TrimPrefix(srv.URL, "http://"), 1)
	y, err := LoadYAMLTarget(writeYAML(t, body))
	if err != nil {
		t.Fatal(err)
	}
	bt := NewBaseTrial(7, t.TempDir(), "", "s3")
	stop, err := y.startWorkload(bt, nil, rand.New(rand.NewSource(7)), time.Now())
	if err != nil {
		t.Fatal(err)
	}
	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		if inflight, ok := bt.Data()["s3_inflight"].(func() int64); ok && inflight() >= 0 {
			break
		}
		time.Sleep(10 * time.Millisecond)
	}
	time.Sleep(800 * time.Millisecond)
	stop()

	log, _ := bt.Data()["history"].(*history.Log)
	if log == nil {
		t.Fatal("missing history")
	}
	ops := log.Snapshot()
	if len(ops) == 0 {
		t.Fatal("expected s3_kv operations")
	}
	var sawS3, sawList, sawCond bool
	for _, op := range ops {
		if op.S3 == nil {
			t.Fatalf("s3_kv record missing s3 meta: %+v", op)
		}
		sawS3 = true
		if op.Op == history.OpListV2 {
			sawList = true
		}
		if op.Op == history.OpPutIfAbsent || op.Op == history.OpPutIfMatch {
			sawCond = true
		}
	}
	if !sawS3 || !sawList || !sawCond {
		t.Fatalf("history missing list/conditional ops: list=%v cond=%v n=%d", sawList, sawCond, len(ops))
	}
	if errText, _ := bt.Data()["s3_sweep_error"].(string); errText != "" {
		t.Fatalf("durability sweep: %s", errText)
	}
	cr := y.checkHistory(bt)
	if cr.Verdict != "PASS" {
		t.Fatalf("checkHistory %+v", cr)
	}
}

func TestS3KVCancelledBootstrap(t *testing.T) {
	y, err := LoadYAMLTarget(writeYAML(t, strings.Replace(s3KVScenario, "TARGET", "127.0.0.1:9", 1)))
	if err != nil {
		t.Fatal(err)
	}
	bt := NewBaseTrial(3, t.TempDir(), "", "s3")
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	bt.ctx = ctx
	start := time.Now()
	_, err = y.startWorkload(bt, nil, rand.New(rand.NewSource(3)), time.Now())
	if err == nil {
		t.Fatal("cancelled bootstrap succeeded")
	}
	if time.Since(start) > 2*time.Second {
		t.Fatalf("cancelled bootstrap took %v", time.Since(start))
	}
}

func TestS3KVSkipsKVReadBack(t *testing.T) {
	y := &YAMLAdapter{cfg: yamlTarget{
		Workload:   yamlWorkload{Driver: "s3_kv"},
		Properties: yamlProperties{Always: []yamlProperty{{yamlCheck: yamlCheck{Porcupine: &yamlPorcupineCheck{}}}}},
	}}
	bt := NewBaseTrial(1, t.TempDir(), "", "s3")
	log := history.NewLog(time.Now())
	log.Append(history.OpRecord{Process: 1, Op: history.OpPut, Key: "kk0", Value: "tok", Status: history.StatusOK, CallNS: 1, ReturnNS: 2, S3: &history.S3OpMeta{OutcomeClass: "ok"}})
	bt.Data()["history"] = log
	bt.Data()["workload_targets"] = []string{"127.0.0.1:9"}
	y.maybeReadBack(bt)
	if _, done := bt.Data()["read_back_done"]; !done {
		t.Fatal("s3_kv maybeReadBack did not mark done")
	}
	if n := len(log.Snapshot()); n != 1 {
		t.Fatalf("s3_kv read-back appended KV gets: %d", n)
	}
}

func TestS3KVSweepErrorFailsCheck(t *testing.T) {
	bt := NewBaseTrial(1, t.TempDir(), "", "s3")
	bt.Data()["history"] = history.NewLog(time.Now())
	bt.Data()["s3_sweep_error"] = "no endpoints"
	y := &YAMLAdapter{cfg: yamlTarget{Workload: yamlWorkload{Driver: "s3_kv"}}}
	cr := y.checkHistory(bt)
	if cr.Verdict != "FAIL" || cr.Reason != "s3_durability_sweep" {
		t.Fatalf("sweep error: %+v", cr)
	}
}

func TestS3KVSweepDoesNotHideSafety(t *testing.T) {
	ok := history.OpRecord{
		Process: 1, Op: history.OpPutIfAbsent, Key: "k0", Value: "c1-s1",
		CallNS: 10, ReturnNS: 30, Status: history.StatusOK,
		S3: &history.S3OpMeta{OutcomeClass: string(s3client.OutcomeOK), ExpectedWriteETag: "etag1", ReturnedETag: "etag1"},
	}
	dup := history.OpRecord{
		Process: 2, Op: history.OpPutIfAbsent, Key: "k0", Value: "c2-s1",
		CallNS: 15, ReturnNS: 35, Status: history.StatusOK,
		S3: &history.S3OpMeta{OutcomeClass: string(s3client.OutcomeOK), ExpectedWriteETag: "etag2", ReturnedETag: "etag2"},
	}
	log := history.NewLog(time.Now())
	log.Append(ok)
	log.Append(dup)
	bt := NewBaseTrial(1, t.TempDir(), "", "s3")
	bt.Data()["history"] = log
	bt.Data()["s3_sweep_error"] = "no endpoints"
	y := &YAMLAdapter{cfg: yamlTarget{
		Workload: yamlWorkload{Driver: "s3_kv"},
		Check:    yamlCheck{Porcupine: &yamlPorcupineCheck{}},
	}}
	cr := y.checkHistory(bt)
	if cr.Verdict != "NONLINEARIZABLE" || cr.Reason != s3check.ReasonLinearizability {
		t.Fatalf("safety should outrank sweep: %+v", cr)
	}
}

func TestS3KVEvalDeclaredSweepError(t *testing.T) {
	ok := history.OpRecord{
		Process: 1, Op: history.OpPut, Key: "k0", Value: "c1-s1",
		CallNS: 10, ReturnNS: 20, Status: history.StatusOK,
		S3: &history.S3OpMeta{OutcomeClass: string(s3client.OutcomeOK), ReturnedETag: "etag1"},
	}
	bt := NewBaseTrial(1, t.TempDir(), "", "s3")
	log := history.NewLog(time.Now())
	log.Append(ok)
	bt.Data()["history"] = log
	bt.Data()["s3_sweep_error"] = "sweep timed out"
	prop := yamlProperty{yamlCheck: yamlCheck{Porcupine: &yamlPorcupineCheck{}}}
	y := &YAMLAdapter{cfg: yamlTarget{
		Workload:   yamlWorkload{Driver: "s3_kv"},
		Properties: yamlProperties{Always: []yamlProperty{prop}},
	}}
	hit, _, cr := y.evalDeclared(bt, prop, log.Snapshot())
	if hit || cr.Verdict != "FAIL" || cr.Reason != "s3_durability_sweep" {
		t.Fatalf("properties-only sweep: hit=%v %+v", hit, cr)
	}
}

func TestS3KVKeyCountDefaults(t *testing.T) {
	base := strings.Replace(s3KVScenario, "TARGET", "127.0.0.1:9", 1)
	omitted := strings.Replace(base, "    key_count: 2\n", "", 1)
	y, err := LoadYAMLTarget(writeYAML(t, omitted))
	if err != nil {
		t.Fatal(err)
	}
	if y.cfg.Workload.S3.KeyCount != 6 {
		t.Fatalf("omitted key_count = %d, want 6", y.cfg.Workload.S3.KeyCount)
	}

	withKeyspace := strings.Replace(omitted, "  driver: s3_kv\n", "  driver: s3_kv\n  keyspace: 4\n", 1)
	y, err = LoadYAMLTarget(writeYAML(t, withKeyspace))
	if err != nil {
		t.Fatal(err)
	}
	if y.cfg.Workload.S3.KeyCount != 4 {
		t.Fatalf("explicit keyspace key_count = %d, want 4", y.cfg.Workload.S3.KeyCount)
	}

	y, err = LoadYAMLTarget(writeYAML(t, base))
	if err != nil {
		t.Fatal(err)
	}
	if y.cfg.Workload.S3.KeyCount != 2 {
		t.Fatalf("explicit key_count = %d, want 2", y.cfg.Workload.S3.KeyCount)
	}

	propsOnly := strings.Replace(base, "check:\n  porcupine: {timeout: 2s}\n", "properties:\n  always:\n    - porcupine: {timeout: 2s}\n", 1)
	if _, err := LoadYAMLTarget(writeYAML(t, propsOnly)); err != nil {
		t.Fatalf("properties.always porcupine should load: %v", err)
	}
}

func TestS3SweepTimeoutBounds(t *testing.T) {
	if got := s3SweepTimeout(2, time.Second); got != 15*time.Second {
		t.Fatalf("min timeout %v", got)
	}
	if got := s3SweepTimeout(32, 3*time.Second); got != 60*time.Second {
		t.Fatalf("cap timeout %v", got)
	}
	if got := s3SweepTimeout(6, 3*time.Second); got != 21*time.Second {
		t.Fatalf("scaled timeout %v", got)
	}
}

type engineMemObj struct {
	body []byte
	etag string
}

type engineMemS3 struct {
	mu      sync.Mutex
	buckets map[string]map[string]engineMemObj
}

func newEngineMemS3() *engineMemS3 {
	return &engineMemS3{buckets: make(map[string]map[string]engineMemObj)}
}

func (s *engineMemS3) ServeHTTP(w http.ResponseWriter, r *http.Request) {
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
				s.buckets[bucket] = make(map[string]engineMemObj)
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
			out := resp{}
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
		objs[key] = engineMemObj{body: append([]byte(nil), body...), etag: etag}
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
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write(cur.body)
	case http.MethodDelete:
		delete(objs, key)
		w.WriteHeader(http.StatusNoContent)
	}
}

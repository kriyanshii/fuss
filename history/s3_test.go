package history

import (
	"bytes"
	"encoding/json"
	"testing"
	"time"

	"github.com/kriyanshii/fuss/internal/s3check"
	"github.com/kriyanshii/fuss/internal/s3client"
)

func TestCheckS3SplitBrainAndPorcupine(t *testing.T) {
	ok := OpRecord{
		Process: 1, Op: string(s3client.OpPutIfAbsent), Key: "k0", Value: "c1-s1",
		CallNS: 10, ReturnNS: 30, Status: StatusOK,
		S3: &S3OpMeta{OutcomeClass: string(s3client.OutcomeOK), ExpectedWriteETag: "etag1", ReturnedETag: "etag1"},
	}
	fail := OpRecord{
		Process: 2, Op: string(s3client.OpPutIfAbsent), Key: "k0", Value: "c2-s1",
		CallNS: 15, ReturnNS: 35, Status: StatusFail,
		S3: &S3OpMeta{OutcomeClass: string(s3client.OutcomePrecondFailed), ExpectedWriteETag: "etag2"},
	}
	get := OpRecord{
		Process: 1, Op: string(s3client.OpGet), Key: "k0", Value: "c1-s1", Found: true,
		CallNS: 40, ReturnNS: 50, Status: StatusOK,
		S3: &S3OpMeta{OutcomeClass: string(s3client.OutcomeOK), ReturnedETag: "etag1"},
	}
	res := CheckS3([]OpRecord{ok, fail, get}, s3check.CheckConfig{StrictETagMatch: true, Timeout: time.Second})
	if !res.Pass {
		t.Fatalf("clean CAS: %+v", res)
	}

	dup := fail
	dup.Status = StatusOK
	dup.S3 = &S3OpMeta{OutcomeClass: string(s3client.OutcomeOK), ExpectedWriteETag: "etag2", ReturnedETag: "etag2"}
	res = CheckS3([]OpRecord{ok, dup}, s3check.CheckConfig{StrictETagMatch: true, Timeout: time.Second})
	if res.Pass || res.Reason != s3check.ReasonLinearizability {
		t.Fatalf("split brain: %+v", res)
	}
}

func TestCheckS3IgnoresNonS3Records(t *testing.T) {
	res := CheckS3([]OpRecord{{Op: OpPut, Status: StatusOK, Key: "k0", Value: "v"}}, s3check.CheckConfig{Timeout: time.Second})
	if res.Pass || res.Reason != s3check.ReasonEmptyHistory {
		t.Fatalf("non-S3 history: %+v", res)
	}
}

func TestOpRecordOmitsNilS3(t *testing.T) {
	body, err := json.Marshal(OpRecord{Process: 1, Op: OpPut, Key: "k", Value: "v", Status: StatusOK, CallNS: 1, ReturnNS: 2})
	if err != nil {
		t.Fatal(err)
	}
	if bytes.Contains(body, []byte(`"s3"`)) {
		t.Fatalf("non-S3 record included s3: %s", body)
	}
}

func TestHistoryOpsFromRecordsGETUsesOutputToken(t *testing.T) {
	ops := HistoryOpsFromRecords([]OpRecord{{
		Process: 1, Op: string(s3client.OpGet), Key: "k0", Value: "tok", Found: true,
		CallNS: 1, ReturnNS: 2, Status: StatusOK,
		S3: &S3OpMeta{OutcomeClass: string(s3client.OutcomeOK), ReturnedETag: "etag"},
	}})
	if len(ops) != 1 || ops[0].Input.ValueToken != "" || ops[0].Output.ValueToken != "tok" {
		t.Fatalf("GET projection: %+v", ops)
	}
}

func TestOpRecordCloneCopiesS3(t *testing.T) {
	rec := OpRecord{S3: &S3OpMeta{ListedKeys: []string{"a"}}}
	cloned := rec.clone()
	cloned.S3.ListedKeys[0] = "b"
	if rec.S3.ListedKeys[0] != "a" {
		t.Fatal("clone shared ListedKeys")
	}
}

package s3check

import (
	"math"
	"testing"

	"github.com/kriyanshii/fuss/internal/s3client"
)

func verifyLinearizablePureGo(model *S3ObjectModel, ops []TimedOp) bool {
	n := len(ops)
	if n == 0 {
		return true
	}
	if n > 63 {
		return false
	}

	type memoKey struct {
		mask  uint64
		state S3ObjectState
	}
	failed := make(map[memoKey]struct{})

	var dfs func(mask uint64, state S3ObjectState) bool
	dfs = func(mask uint64, state S3ObjectState) bool {
		if mask == (uint64(1)<<n)-1 {
			return true
		}
		mk := memoKey{mask: mask, state: state}
		if _, bad := failed[mk]; bad {
			return false
		}

		minReturn := int64(math.MaxInt64)
		for i := 0; i < n; i++ {
			if (mask&(uint64(1)<<i)) == 0 && ops[i].Return < minReturn {
				minReturn = ops[i].Return
			}
		}

		for i := 0; i < n; i++ {
			if (mask & (uint64(1) << i)) != 0 {
				continue
			}
			if ops[i].Call > minReturn {
				continue
			}
			ok, nextState := model.Step(state, ops[i].Input, ops[i].Output)
			if !ok {
				continue
			}
			if dfs(mask|(uint64(1)<<i), nextState) {
				return true
			}
		}

		failed[mk] = struct{}{}
		return false
	}

	return dfs(0, model.Init())
}

func TestConditionalCASAndSplitBrainDetection(t *testing.T) {
	cleanOps := []HistoryOp{
		{
			ClientID: 1, OpIndex: 0, CallNs: 10, ReturnNs: 30,
			Input:             s3client.OpInput{Kind: s3client.OpPutIfAbsent, Key: "k0", ValueToken: "c1-s1"},
			Output:            s3client.OpOutput{Class: s3client.OutcomeOK, ETag: "etag1"},
			ExpectedWriteETag: "etag1",
		},
		{
			ClientID: 2, OpIndex: 1, CallNs: 15, ReturnNs: 35,
			Input:             s3client.OpInput{Kind: s3client.OpPutIfAbsent, Key: "k0", ValueToken: "c2-s1"},
			Output:            s3client.OpOutput{Class: s3client.OutcomePrecondFailed},
			ExpectedWriteETag: "etag2",
		},
		{
			ClientID: 1, OpIndex: 2, CallNs: 40, ReturnNs: 50,
			Input:  s3client.OpInput{Kind: s3client.OpGet, Key: "k0"},
			Output: s3client.OpOutput{Class: s3client.OutcomeOK, ValueToken: "c1-s1", ETag: "etag1"},
		},
	}

	res := CheckLinearizability(cleanOps, CheckConfig{StrictETagMatch: true}, verifyLinearizablePureGo)
	if !res.Pass {
		t.Fatalf("expected clean conditional CAS to pass, got %+v", res)
	}

	bugOps := []HistoryOp{
		cleanOps[0],
		{
			ClientID: 2, OpIndex: 1, CallNs: 15, ReturnNs: 35,
			Input:             s3client.OpInput{Kind: s3client.OpPutIfAbsent, Key: "k0", ValueToken: "c2-s1"},
			Output:            s3client.OpOutput{Class: s3client.OutcomeOK, ETag: "etag2"},
			ExpectedWriteETag: "etag2",
		},
	}

	bugRes := CheckLinearizability(bugOps, CheckConfig{StrictETagMatch: true}, verifyLinearizablePureGo)
	if bugRes.Pass || bugRes.Reason != ReasonLinearizability {
		t.Fatalf("expected linearizability failure on double PutIfAbsent 200, got %+v", bugRes)
	}
}

func TestIndeterminateWriteObservedAndUnobservedBranches(t *testing.T) {
	observedOps := []HistoryOp{
		{
			ClientID: 1, OpIndex: 0, CallNs: 10, ReturnNs: 50,
			Input:             s3client.OpInput{Kind: s3client.OpPut, Key: "k0", ValueToken: "c1-s1"},
			Output:            s3client.OpOutput{Class: s3client.OutcomeIndeterminate, Err: "EOF"},
			ExpectedWriteETag: "etag1",
		},
		{
			ClientID: 2, OpIndex: 1, CallNs: 60, ReturnNs: 70,
			Input:  s3client.OpInput{Kind: s3client.OpGet, Key: "k0"},
			Output: s3client.OpOutput{Class: s3client.OutcomeOK, ValueToken: "c1-s1", ETag: "etag1"},
		},
	}
	if res := CheckLinearizability(observedOps, CheckConfig{StrictETagMatch: true}, verifyLinearizablePureGo); !res.Pass {
		t.Fatalf("expected observed indeterminate write to pass, got %+v", res)
	}

	caused412Ops := []HistoryOp{
		observedOps[0],
		{
			ClientID: 2, OpIndex: 1, CallNs: 60, ReturnNs: 70,
			Input:             s3client.OpInput{Kind: s3client.OpPutIfAbsent, Key: "k0", ValueToken: "c2-s1"},
			Output:            s3client.OpOutput{Class: s3client.OutcomePrecondFailed},
			ExpectedWriteETag: "etag2",
		},
	}
	if res := CheckLinearizability(caused412Ops, CheckConfig{StrictETagMatch: true}, verifyLinearizablePureGo); !res.Pass {
		t.Fatalf("expected indeterminate write explaining 412 to pass, got %+v", res)
	}
}

func TestFailFastOnCorruptBody(t *testing.T) {
	ops := []HistoryOp{
		{
			ClientID: 1, OpIndex: 0, CallNs: 10, ReturnNs: 20,
			Input:  s3client.OpInput{Kind: s3client.OpGet, Key: "k0"},
			Output: s3client.OpOutput{Class: s3client.OutcomeCorruptBody, Err: "crc mismatch"},
		},
	}
	res := CheckLinearizability(ops, CheckConfig{StrictETagMatch: true}, verifyLinearizablePureGo)
	if res.Pass || res.Reason != ReasonCorruptBody {
		t.Fatalf("expected %s, got %+v", ReasonCorruptBody, res)
	}
}

func TestVacuousEmptyHistory(t *testing.T) {
	res := CheckLinearizability(nil, CheckConfig{StrictETagMatch: true}, verifyLinearizablePureGo)
	if res.Pass || res.Reason != ReasonEmptyHistory {
		t.Fatalf("expected empty history failure, got %+v", res)
	}
	onlyInfo := []HistoryOp{{
		ClientID: 1, OpIndex: 0, CallNs: 10, ReturnNs: 20,
		Input:  s3client.OpInput{Kind: s3client.OpPut, Key: "k0", ValueToken: "c1-s1"},
		Output: s3client.OpOutput{Class: s3client.OutcomeIndeterminate, Err: "timeout"},
	}}
	res = CheckLinearizability(onlyInfo, CheckConfig{StrictETagMatch: true}, verifyLinearizablePureGo)
	if res.Pass || res.Reason != ReasonEmptyHistory {
		t.Fatalf("expected indeterminate-only history to be vacuous, got %+v", res)
	}
}

func TestListConsistencyInvariants(t *testing.T) {
	missingOps := []HistoryOp{
		{
			OpIndex: 0, CallNs: 10, ReturnNs: 20,
			Input:  s3client.OpInput{Kind: s3client.OpPut, Key: "k0", ValueToken: "c1-s1"},
			Output: s3client.OpOutput{Class: s3client.OutcomeOK, ETag: "e1"},
		},
		{
			OpIndex: 1, CallNs: 30, ReturnNs: 40,
			Input:  s3client.OpInput{Kind: s3client.OpListV2},
			Output: s3client.OpOutput{Class: s3client.OutcomeOK, ListedKeys: []string{}},
		},
	}
	if res := CheckListConsistency(missingOps); res.Pass || res.Reason != ReasonListMissingKey {
		t.Fatalf("expected %s, got %+v", ReasonListMissingKey, res)
	}

	concurrentDeleteOps := append(missingOps[:1:1],
		HistoryOp{
			OpIndex: 1, CallNs: 25, ReturnNs: 45,
			Input:  s3client.OpInput{Kind: s3client.OpDelete, Key: "k0"},
			Output: s3client.OpOutput{Class: s3client.OutcomeIndeterminate, Err: "timeout"},
		},
		missingOps[1],
	)
	if res := CheckListConsistency(concurrentDeleteOps); !res.Pass {
		t.Fatalf("expected concurrent indeterminate delete to avoid false positive, got %+v", res)
	}

	ghostOps := []HistoryOp{
		{
			OpIndex: 0, CallNs: 10, ReturnNs: 20,
			Input:  s3client.OpInput{Kind: s3client.OpPut, Key: "k0", ValueToken: "c1-s1"},
			Output: s3client.OpOutput{Class: s3client.OutcomeOK, ETag: "e1"},
		},
		{
			OpIndex: 1, CallNs: 25, ReturnNs: 35,
			Input:  s3client.OpInput{Kind: s3client.OpDelete, Key: "k0"},
			Output: s3client.OpOutput{Class: s3client.OutcomeOK},
		},
		{
			OpIndex: 2, CallNs: 40, ReturnNs: 50,
			Input:  s3client.OpInput{Kind: s3client.OpListV2},
			Output: s3client.OpOutput{Class: s3client.OutcomeOK, ListedKeys: []string{"k0"}},
		},
	}
	if res := CheckListConsistency(ghostOps); res.Pass || res.Reason != ReasonListGhostDeletedKey {
		t.Fatalf("expected %s, got %+v", ReasonListGhostDeletedKey, res)
	}

	phantomOps := []HistoryOp{
		{
			OpIndex: 0, CallNs: 10, ReturnNs: 20,
			Input:  s3client.OpInput{Kind: s3client.OpListV2, Prefix: "p/"},
			Output: s3client.OpOutput{Class: s3client.OutcomeOK, ListedKeys: []string{"p/ghost"}},
		},
	}
	if res := CheckListConsistency(phantomOps); res.Pass || res.Reason != ReasonListPhantomKey {
		t.Fatalf("expected %s, got %+v", ReasonListPhantomKey, res)
	}

	getProven := []HistoryOp{
		{
			OpIndex: 0, CallNs: 10, ReturnNs: 40,
			Input:  s3client.OpInput{Kind: s3client.OpPut, Key: "k0", ValueToken: "c1-s1"},
			Output: s3client.OpOutput{Class: s3client.OutcomeIndeterminate, Err: "timeout"},
		},
		{
			OpIndex: 1, CallNs: 20, ReturnNs: 25,
			Input:  s3client.OpInput{Kind: s3client.OpGet, Key: "k0"},
			Output: s3client.OpOutput{Class: s3client.OutcomeOK, ValueToken: "c1-s1"},
		},
		{
			OpIndex: 2, CallNs: 50, ReturnNs: 60,
			Input:  s3client.OpInput{Kind: s3client.OpListV2},
			Output: s3client.OpOutput{Class: s3client.OutcomeOK, ListedKeys: []string{}},
		},
	}
	if res := CheckListConsistency(getProven); res.Pass || res.Reason != ReasonListMissingKey {
		t.Fatalf("GET-proven indeterminate write: %+v", res)
	}

	matchProven := []HistoryOp{
		{
			OpIndex: 0, CallNs: 10, ReturnNs: 40,
			Input:             s3client.OpInput{Kind: s3client.OpPut, Key: "k0", ValueToken: "c1-s1"},
			Output:            s3client.OpOutput{Class: s3client.OutcomeIndeterminate, Err: "timeout"},
			ExpectedWriteETag: "etag1",
		},
		{
			OpIndex: 1, CallNs: 20, ReturnNs: 25,
			Input:  s3client.OpInput{Kind: s3client.OpPutIfMatch, Key: "k0", ValueToken: "c2-s1", ExpectedETag: "etag1"},
			Output: s3client.OpOutput{Class: s3client.OutcomeOK, ETag: "etag2"},
		},
		{
			OpIndex: 2, CallNs: 50, ReturnNs: 60,
			Input:  s3client.OpInput{Kind: s3client.OpListV2},
			Output: s3client.OpOutput{Class: s3client.OutcomeOK, ListedKeys: []string{}},
		},
	}
	if res := CheckListConsistency(matchProven); res.Pass || res.Reason != ReasonListMissingKey {
		t.Fatalf("PutIfMatch-proven indeterminate write: %+v", res)
	}
}

func TestVerifierRejectsOversizeHistory(t *testing.T) {
	ops := make([]TimedOp, 64)
	if verifyLinearizablePureGo(NewS3ObjectModel(true), ops) {
		t.Fatal("64-op test verifier must not vacuous-pass")
	}
}

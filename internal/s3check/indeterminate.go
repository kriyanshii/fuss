package s3check

import (
	"fmt"
	"math"
	"sort"

	"github.com/kriyanshii/fuss/internal/s3client"
)

// CheckLinearizability validates payload integrity, protocol cleanliness, and
// per-key S3 linearizability across all non-ListObjectsV2 operations.
func CheckLinearizability(ops []HistoryOp, cfg CheckConfig, verifyFn KeyVerifyFunc) CheckResult {
	cfg = cfg.normalized()
	if verifyFn == nil {
		return CheckResult{Pass: false, Reason: ReasonProtocolError, Detail: "s3check: missing KeyVerifyFunc"}
	}

	for _, op := range ops {
		switch op.Output.Class {
		case s3client.OutcomeCorruptBody:
			return CheckResult{
				Pass: false, Reason: ReasonCorruptBody, Key: op.Input.Key, OpIndex: op.OpIndex,
				Detail: fmt.Sprintf("corrupt response on %s(%s): %s", op.Input.Kind, op.Input.Key, op.Output.Err),
			}
		case s3client.OutcomeProtocolError:
			return CheckResult{
				Pass: false, Reason: ReasonProtocolError, Key: op.Input.Key, OpIndex: op.OpIndex,
				Detail: fmt.Sprintf("protocol error on %s(%s): %s", op.Input.Kind, op.Input.Key, op.Output.Err),
			}
		}
	}

	byKey := make(map[string][]HistoryOp)
	keys := make([]string, 0)
	definite := 0
	for _, op := range ops {
		if op.Input.Kind == s3client.OpListV2 {
			if op.Output.Class == s3client.OutcomeOK {
				definite++
			}
			continue
		}
		if op.Output.Class != s3client.OutcomeIndeterminate {
			definite++
		}
		k := op.Input.Key
		if _, seen := byKey[k]; !seen {
			keys = append(keys, k)
		}
		byKey[k] = append(byKey[k], op)
	}
	if definite == 0 {
		return CheckResult{Pass: false, Reason: ReasonEmptyHistory, Detail: "s3check: no completed operations"}
	}
	sort.Strings(keys)

	model := NewS3ObjectModel(cfg.StrictETagMatch)
	for _, key := range keys {
		res := checkKeyPartition(key, byKey[key], model, cfg, verifyFn)
		if !res.Pass {
			return res
		}
	}
	return CheckResult{Pass: true, Reason: ReasonOK}
}

func checkKeyPartition(key string, keyOps []HistoryOp, model *S3ObjectModel, cfg CheckConfig, verifyFn KeyVerifyFunc) CheckResult {
	observedTokenETag := make(map[string]string)
	matchedETags := make(map[string]bool)

	for _, op := range keyOps {
		if op.Input.Kind == s3client.OpGet && op.Output.Class == s3client.OutcomeOK {
			observedTokenETag[op.Output.ValueToken] = op.Output.ETag
		}
		if op.Input.Kind == s3client.OpPutIfMatch && op.Output.Class == s3client.OutcomeOK {
			matchedETags[op.Input.ExpectedETag] = true
		}
	}

	baseOps := make([]TimedOp, 0, len(keyOps))
	ambiguous := make([]HistoryOp, 0)

	for _, op := range keyOps {
		if op.Output.Class != s3client.OutcomeIndeterminate {
			baseOps = append(baseOps, toDefiniteTimedOp(op))
			continue
		}
		if !isMutatingOp(op.Input.Kind) {
			continue
		}
		if isWriteOp(op.Input.Kind) {
			if obsETag, seen := observedTokenETag[op.Input.ValueToken]; seen {
				baseOps = append(baseOps, toCommittedIndeterminateTimedOp(op, obsETag))
				continue
			}
			if op.ExpectedWriteETag != "" && matchedETags[op.ExpectedWriteETag] {
				baseOps = append(baseOps, toCommittedIndeterminateTimedOp(op, op.ExpectedWriteETag))
				continue
			}
		}
		ambiguous = append(ambiguous, op)
	}

	if len(baseOps) == 0 && len(ambiguous) == 0 {
		return CheckResult{Pass: true, Reason: ReasonOK}
	}

	if len(ambiguous) == 0 {
		if verifyFn(model, baseOps) {
			return CheckResult{Pass: true, Reason: ReasonOK}
		}
		return CheckResult{
			Pass: false, Reason: ReasonLinearizability, Key: key,
			Detail: fmt.Sprintf("key %q failed linearizability check (%d definite ops)", key, len(baseOps)),
		}
	}

	if len(ambiguous) > cfg.MaxIndeterminatePerKey {
		return CheckResult{
			Pass: false, Reason: ReasonIndeterminateOverflow, Key: key,
			Detail: fmt.Sprintf("key %q has %d unresolved indeterminate mutations (limit %d)", key, len(ambiguous), cfg.MaxIndeterminatePerKey),
		}
	}

	totalMasks := 1 << len(ambiguous)
	candidate := make([]TimedOp, 0, len(baseOps)+len(ambiguous))
	for mask := 0; mask < totalMasks; mask++ {
		candidate = candidate[:0]
		candidate = append(candidate, baseOps...)
		for i, op := range ambiguous {
			if (mask & (1 << i)) != 0 {
				candidate = append(candidate, toCommittedIndeterminateTimedOp(op, op.ExpectedWriteETag))
			}
		}
		if verifyFn(model, candidate) {
			return CheckResult{Pass: true, Reason: ReasonOK}
		}
	}

	return CheckResult{
		Pass: false, Reason: ReasonLinearizability, Key: key,
		Detail: fmt.Sprintf("key %q failed linearizability across all %d indeterminate commit assignments (%d definite ops, %d ambiguous)", key, totalMasks, len(baseOps), len(ambiguous)),
	}
}

func toDefiniteTimedOp(op HistoryOp) TimedOp {
	return TimedOp{
		ClientID: op.ClientID,
		Input: ModelInput{
			Kind:              op.Input.Kind,
			Key:               op.Input.Key,
			ValueToken:        op.Input.ValueToken,
			ExpectedMatchETag: op.Input.ExpectedETag,
			ExpectedWriteETag: op.ExpectedWriteETag,
		},
		Call: op.CallNs,
		Output: ModelOutput{
			Class:      op.Output.Class,
			ValueToken: op.Output.ValueToken,
			ETag:       op.Output.ETag,
		},
		Return: op.ReturnNs,
	}
}

func toCommittedIndeterminateTimedOp(op HistoryOp, resolvedETag string) TimedOp {
	etag := resolvedETag
	if etag == "" {
		etag = op.ExpectedWriteETag
	}
	return TimedOp{
		ClientID: op.ClientID,
		Input: ModelInput{
			Kind:              op.Input.Kind,
			Key:               op.Input.Key,
			ValueToken:        op.Input.ValueToken,
			ExpectedMatchETag: op.Input.ExpectedETag,
			ExpectedWriteETag: op.ExpectedWriteETag,
		},
		Call: op.CallNs,
		Output: ModelOutput{
			Class:      s3client.OutcomeOK,
			ValueToken: op.Input.ValueToken,
			ETag:       etag,
		},
		Return: math.MaxInt64,
	}
}

package s3check

import (
	"fmt"
	"sort"
	"strings"

	"github.com/kriyanshii/fuss/internal/s3client"
)

// CheckListConsistency verifies cross-key ListObjectsV2 visibility invariants.
func CheckListConsistency(ops []HistoryOp) CheckResult {
	writesByKey := make(map[string][]HistoryOp)
	deletesByKey := make(map[string][]HistoryOp)
	observersByKey := make(map[string][]HistoryOp)
	listOps := make([]HistoryOp, 0)
	allKeysSet := make(map[string]struct{})

	for _, op := range ops {
		switch op.Input.Kind {
		case s3client.OpListV2:
			if op.Output.Class == s3client.OutcomeOK {
				listOps = append(listOps, op)
			}
		case s3client.OpDelete:
			if op.Output.Class == s3client.OutcomeOK || op.Output.Class == s3client.OutcomeIndeterminate {
				deletesByKey[op.Input.Key] = append(deletesByKey[op.Input.Key], op)
				allKeysSet[op.Input.Key] = struct{}{}
			}
		case s3client.OpGet:
			if op.Output.Class == s3client.OutcomeOK {
				observersByKey[op.Input.Key] = append(observersByKey[op.Input.Key], op)
			}
		default:
			if isWriteOp(op.Input.Kind) &&
				(op.Output.Class == s3client.OutcomeOK || op.Output.Class == s3client.OutcomeIndeterminate) {
				writesByKey[op.Input.Key] = append(writesByKey[op.Input.Key], op)
				allKeysSet[op.Input.Key] = struct{}{}
			}
			if op.Input.Kind == s3client.OpPutIfMatch && op.Output.Class == s3client.OutcomeOK {
				observersByKey[op.Input.Key] = append(observersByKey[op.Input.Key], op)
			}
		}
	}

	allKeys := make([]string, 0, len(allKeysSet))
	for k := range allKeysSet {
		allKeys = append(allKeys, k)
	}
	sort.Strings(allKeys)

	for _, listOp := range listOps {
		prefix := listOp.Input.Prefix
		listed := make(map[string]struct{}, len(listOp.Output.ListedKeys))

		for _, k := range listOp.Output.ListedKeys {
			if _, dup := listed[k]; dup {
				return CheckResult{
					Pass: false, Reason: ReasonListDuplicateKey, Key: k, OpIndex: listOp.OpIndex,
					Detail: fmt.Sprintf("ListObjectsV2 (op %d) returned duplicate key %q", listOp.OpIndex, k),
				}
			}
			listed[k] = struct{}{}

			if prefix != "" && !strings.HasPrefix(k, prefix) {
				return CheckResult{
					Pass: false, Reason: ReasonListPrefixMismatch, Key: k, OpIndex: listOp.OpIndex,
					Detail: fmt.Sprintf("ListObjectsV2 (op %d, prefix %q) returned non-matching key %q", listOp.OpIndex, prefix, k),
				}
			}

			if !hasWriteStartedBefore(writesByKey[k], listOp.ReturnNs) {
				return CheckResult{
					Pass: false, Reason: ReasonListPhantomKey, Key: k, OpIndex: listOp.OpIndex,
					Detail: fmt.Sprintf("ListObjectsV2 (op %d) returned key %q with no write invoked before return", listOp.OpIndex, k),
				}
			}
		}

		for _, k := range allKeys {
			if prefix != "" && !strings.HasPrefix(k, prefix) {
				continue
			}
			_, isListed := listed[k]
			if !isListed {
				if witness, found := findUnintervenedWrite(writesByKey[k], deletesByKey[k], observersByKey[k], listOp); found {
					return CheckResult{
						Pass: false, Reason: ReasonListMissingKey, Key: k, OpIndex: listOp.OpIndex,
						Detail: fmt.Sprintf(
							"ListObjectsV2 (op %d, [%d,%d]) omitted key %q after acknowledged %s (op %d, [%d,%d]) with no intervening delete",
							listOp.OpIndex, listOp.CallNs, listOp.ReturnNs,
							k, witness.Input.Kind, witness.OpIndex, witness.CallNs, witness.ReturnNs,
						),
					}
				}
			} else if witness, found := findUnintervenedDelete(deletesByKey[k], writesByKey[k], listOp); found {
				return CheckResult{
					Pass: false, Reason: ReasonListGhostDeletedKey, Key: k, OpIndex: listOp.OpIndex,
					Detail: fmt.Sprintf(
						"ListObjectsV2 (op %d, [%d,%d]) listed ghost key %q after acknowledged delete (op %d, [%d,%d]) with no intervening write",
						listOp.OpIndex, listOp.CallNs, listOp.ReturnNs,
						k, witness.OpIndex, witness.CallNs, witness.ReturnNs,
					),
				}
			}
		}
	}

	return CheckResult{Pass: true, Reason: ReasonOK}
}

// CheckAll runs per-key linearizability and cross-key ListObjectsV2 consistency.
func CheckAll(ops []HistoryOp, cfg CheckConfig, verifyFn KeyVerifyFunc) CheckResult {
	if res := CheckLinearizability(ops, cfg, verifyFn); !res.Pass {
		return res
	}
	return CheckListConsistency(ops)
}

func hasWriteStartedBefore(writes []HistoryOp, deadlineNs int64) bool {
	for _, w := range writes {
		if w.CallNs <= deadlineNs {
			return true
		}
	}
	return false
}

func findUnintervenedWrite(writes, deletes, observers []HistoryOp, listOp HistoryOp) (HistoryOp, bool) {
	for _, w := range writes {
		provenReturn, ok := writeProvenReturnNs(w, observers)
		if !ok {
			continue
		}
		if provenReturn >= listOp.CallNs {
			continue
		}
		if !hasInterveningOp(deletes, w.CallNs, listOp.ReturnNs) {
			return w, true
		}
	}
	return HistoryOp{}, false
}

func writeProvenReturnNs(write HistoryOp, observers []HistoryOp) (int64, bool) {
	if write.Output.Class == s3client.OutcomeOK {
		return write.ReturnNs, true
	}
	if write.Output.Class != s3client.OutcomeIndeterminate {
		return 0, false
	}
	for _, obs := range observers {
		if obs.ReturnNs < write.CallNs {
			continue
		}
		switch obs.Input.Kind {
		case s3client.OpGet:
			if obs.Output.Class == s3client.OutcomeOK && obs.Output.ValueToken == write.Input.ValueToken {
				return obs.ReturnNs, true
			}
		case s3client.OpPutIfMatch:
			if obs.Output.Class == s3client.OutcomeOK && write.ExpectedWriteETag != "" &&
				obs.Input.ExpectedETag == write.ExpectedWriteETag {
				return obs.ReturnNs, true
			}
		}
	}
	return 0, false
}

func findUnintervenedDelete(deletes, writes []HistoryOp, listOp HistoryOp) (HistoryOp, bool) {
	for _, d := range deletes {
		if d.Output.Class != s3client.OutcomeOK {
			continue
		}
		if d.ReturnNs >= listOp.CallNs {
			continue
		}
		if !hasInterveningOp(writes, d.CallNs, listOp.ReturnNs) {
			return d, true
		}
	}
	return HistoryOp{}, false
}

func hasInterveningOp(candidates []HistoryOp, witnessCallNs, listReturnNs int64) bool {
	for _, c := range candidates {
		if c.CallNs <= listReturnNs && c.EffectiveReturnNs() >= witnessCallNs {
			return true
		}
	}
	return false
}

package engine

import (
	"fmt"

	"github.com/kriyanshii/fuss/history"
)

func (y *YAMLAdapter) verifyAcksEnabled() bool {
	return y != nil && y.cfg.Check.VerifyAcks.enabled()
}

func (y *YAMLAdapter) finishWithVerifyAcks(t *BaseTrial, primary CheckResult) CheckResult {
	if !y.verifyAcksEnabled() {
		return primary
	}
	acks := y.checkVerifyAcks(t)
	if acks.Verdict == "" || acks.Verdict == "PASS" {
		return primary
	}
	if verdictRank(acks.Verdict) > verdictRank(primary.Verdict) {
		if primary.Verdict != "" && primary.Verdict != "PASS" {
			acks.Problems = append(acks.Problems, primary.Problems...)
		}
		return acks
	}
	return primary
}

func (y *YAMLAdapter) checkVerifyAcks(t *BaseTrial) CheckResult {
	if err := verifyAcksKVReady(&y.cfg); err != nil {
		return CheckResult{
			Verdict:  "FAIL",
			Reason:   "verify_acks",
			Evidence: 1,
			Problems: []error{fmt.Errorf("check.verify_acks: %w", err)},
		}
	}
	log, _ := t.Data()["history"].(*history.Log)
	if log == nil {
		return CheckResult{
			Verdict:  "UNKNOWN",
			Reason:   "no_history",
			Evidence: 1,
			Problems: []error{fmt.Errorf("check.verify_acks: workload history was not recorded")},
		}
	}
	ops := log.Snapshot()
	if len(history.LatestOK(ops)) == 0 {
		return CheckResult{
			Verdict:  "FAIL",
			Reason:   "no_acknowledged_writes",
			Evidence: 1,
			Problems: []error{fmt.Errorf("check.verify_acks: no write succeeded")},
		}
	}
	targets, _ := t.Data()["workload_targets"].([]string)
	if len(targets) == 0 {
		return CheckResult{
			Verdict:  "FAIL",
			Reason:   "verify_acks",
			Evidence: 1,
			Problems: []error{fmt.Errorf("check.verify_acks: KV reader has no targets")},
		}
	}
	obs := y.readBack(t, log, targets)
	if obs == nil {
		return CheckResult{
			Verdict:  "FAIL",
			Reason:   "verify_acks",
			Evidence: 1,
			Problems: []error{fmt.Errorf("check.verify_acks: KV reader returned no observations")},
		}
	}
	kind, reason := history.CheckFinalValues(ops, obs)
	switch kind {
	case "fail":
		return CheckResult{
			Verdict:  "LOST WRITE",
			Reason:   "lost_write",
			Evidence: 1,
			Summary:  fmt.Sprintf("LOST WRITE: %s\n", reason),
			Problems: []error{fmt.Errorf("verify_acks: %s", reason)},
		}
	case "unknown":
		return CheckResult{
			Verdict:  "UNKNOWN",
			Reason:   "read_back",
			Evidence: 1,
			Problems: []error{fmt.Errorf("verify_acks: %s", reason)},
		}
	default:
		return CheckResult{Verdict: "PASS", Evidence: 1}
	}
}

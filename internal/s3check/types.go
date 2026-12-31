// Package s3check verifies per-key S3 linearizability and ListObjectsV2
// consistency. It does not import Porcupine; callers supply KeyVerifyFunc.
package s3check

import (
	"math"
	"time"

	"github.com/kriyanshii/fuss/internal/s3client"
)

const (
	ReasonOK                    = ""
	ReasonCorruptBody           = "s3_corrupt_body"
	ReasonProtocolError         = "s3_protocol_error"
	ReasonLinearizability       = "s3_linearizability_violation"
	ReasonIndeterminateOverflow = "s3_indeterminate_branch_limit"
	ReasonListMissingKey        = "s3_list_missing_key"
	ReasonListGhostDeletedKey   = "s3_list_ghost_deleted_key"
	ReasonListPhantomKey        = "s3_list_phantom_key"
	ReasonListDuplicateKey      = "s3_list_duplicate_key"
	ReasonListPrefixMismatch    = "s3_list_prefix_mismatch"
	ReasonEmptyHistory          = "empty_history"
	ReasonTimeout               = "porcupine_timeout"
)

// HistoryOp is a single recorded S3 invocation.
type HistoryOp struct {
	ClientID          int
	OpIndex           int
	CallNs            int64
	ReturnNs          int64
	Input             s3client.OpInput
	Output            s3client.OpOutput
	ExpectedWriteETag string
}

// EffectiveReturnNs returns math.MaxInt64 for indeterminate operations whose
// server-side completion point is unknown.
func (op HistoryOp) EffectiveReturnNs() int64 {
	if op.Output.Class == s3client.OutcomeIndeterminate || op.ReturnNs <= 0 {
		return math.MaxInt64
	}
	return op.ReturnNs
}

func isWriteOp(kind s3client.OpKind) bool {
	switch kind {
	case s3client.OpPut, s3client.OpPutIfAbsent, s3client.OpPutIfMatch:
		return true
	default:
		return false
	}
}

func isMutatingOp(kind s3client.OpKind) bool {
	return isWriteOp(kind) || kind == s3client.OpDelete
}

// CheckConfig controls ETag matching and indeterminate branching.
type CheckConfig struct {
	StrictETagMatch        bool
	MaxIndeterminatePerKey int
	Timeout                time.Duration
}

func (c CheckConfig) normalized() CheckConfig {
	if c.MaxIndeterminatePerKey <= 0 {
		c.MaxIndeterminatePerKey = 10
	}
	if c.Timeout <= 0 {
		c.Timeout = 5 * time.Second
	}
	return c
}

// CheckResult is one checker verdict.
type CheckResult struct {
	Pass    bool
	Reason  string
	Key     string
	OpIndex int
	Detail  string
	Timeout bool
}

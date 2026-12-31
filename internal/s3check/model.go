package s3check

import (
	"fmt"

	"github.com/kriyanshii/fuss/internal/s3client"
)

// S3ObjectState is the linearizable per-key register state.
type S3ObjectState struct {
	Exists bool
	Token  string
	ETag   string
}

// ModelInput is the Porcupine input for one S3 operation.
type ModelInput struct {
	Kind              s3client.OpKind
	Key               string
	ValueToken        string
	ExpectedMatchETag string
	ExpectedWriteETag string
}

// ModelOutput is the Porcupine output for one S3 operation.
type ModelOutput struct {
	Class      s3client.OutcomeClass
	ValueToken string
	ETag       string
}

// TimedOp is one definite operation for a linearizability checker.
type TimedOp struct {
	ClientID int
	Input    ModelInput
	Call     int64
	Output   ModelOutput
	Return   int64
}

// KeyVerifyFunc runs a linearizability check on a single key's definite TimedOps.
type KeyVerifyFunc func(model *S3ObjectModel, ops []TimedOp) bool

// S3ObjectModel is the per-key register model.
type S3ObjectModel struct {
	StrictETagMatch bool
}

// NewS3ObjectModel returns a model with the given ETag policy.
func NewS3ObjectModel(strictETag bool) *S3ObjectModel {
	return &S3ObjectModel{StrictETagMatch: strictETag}
}

// Init is the empty-key state.
func (m *S3ObjectModel) Init() S3ObjectState {
	return S3ObjectState{}
}

// Equal compares two register states.
func (m *S3ObjectModel) Equal(a, b S3ObjectState) bool {
	return a == b
}

// Partition groups timed operations by object key.
func (m *S3ObjectModel) Partition(ops []TimedOp) map[string][]TimedOp {
	parts := make(map[string][]TimedOp)
	for _, op := range ops {
		parts[op.Input.Key] = append(parts[op.Input.Key], op)
	}
	return parts
}

// Step evaluates a single definite state transition.
func (m *S3ObjectModel) Step(state S3ObjectState, in ModelInput, out ModelOutput) (bool, S3ObjectState) {
	switch in.Kind {
	case s3client.OpGet:
		if !state.Exists {
			return out.Class == s3client.OutcomeNotFound, state
		}
		if out.Class != s3client.OutcomeOK {
			return false, state
		}
		if out.ValueToken != state.Token {
			return false, state
		}
		if !m.getETagMatches(state.ETag, out.ETag) {
			return false, state
		}
		return true, state

	case s3client.OpPut:
		if out.Class != s3client.OutcomeOK {
			return false, state
		}
		nextETag, ok := m.resolveWrittenETag(in.ExpectedWriteETag, out.ETag)
		if !ok {
			return false, state
		}
		return true, S3ObjectState{Exists: true, Token: in.ValueToken, ETag: nextETag}

	case s3client.OpPutIfAbsent:
		if state.Exists {
			return out.Class == s3client.OutcomePrecondFailed, state
		}
		if out.Class != s3client.OutcomeOK {
			return false, state
		}
		nextETag, ok := m.resolveWrittenETag(in.ExpectedWriteETag, out.ETag)
		if !ok {
			return false, state
		}
		return true, S3ObjectState{Exists: true, Token: in.ValueToken, ETag: nextETag}

	case s3client.OpPutIfMatch:
		if !state.Exists || state.ETag != in.ExpectedMatchETag {
			return out.Class == s3client.OutcomePrecondFailed, state
		}
		if out.Class != s3client.OutcomeOK {
			return false, state
		}
		nextETag, ok := m.resolveWrittenETag(in.ExpectedWriteETag, out.ETag)
		if !ok {
			return false, state
		}
		return true, S3ObjectState{Exists: true, Token: in.ValueToken, ETag: nextETag}

	case s3client.OpDelete:
		if out.Class != s3client.OutcomeOK {
			return false, state
		}
		return true, S3ObjectState{}

	default:
		return false, state
	}
}

func (m *S3ObjectModel) resolveWrittenETag(expected, returned string) (string, bool) {
	if m.StrictETagMatch {
		if expected == "" {
			return returned, true
		}
		if returned != "" && returned != expected {
			return "", false
		}
		return expected, true
	}
	if returned != "" {
		return returned, true
	}
	return expected, true
}

func (m *S3ObjectModel) getETagMatches(stateETag, gotETag string) bool {
	if m.StrictETagMatch {
		if stateETag == "" {
			return true
		}
		return gotETag == stateETag
	}
	if stateETag != "" && gotETag != "" {
		return gotETag == stateETag
	}
	return true
}

// DescribeOperation formats one operation for a Porcupine trace.
func (m *S3ObjectModel) DescribeOperation(in ModelInput, out ModelOutput) string {
	switch in.Kind {
	case s3client.OpGet:
		return fmt.Sprintf("GET(%s) -> %s(tok=%s,etag=%s)", in.Key, out.Class, out.ValueToken, out.ETag)
	case s3client.OpPut:
		return fmt.Sprintf("PUT(%s,tok=%s) -> %s(etag=%s)", in.Key, in.ValueToken, out.Class, out.ETag)
	case s3client.OpPutIfAbsent:
		return fmt.Sprintf("PUT_IF_ABSENT(%s,tok=%s) -> %s(etag=%s)", in.Key, in.ValueToken, out.Class, out.ETag)
	case s3client.OpPutIfMatch:
		return fmt.Sprintf("PUT_IF_MATCH(%s,if=%s,tok=%s) -> %s(etag=%s)", in.Key, in.ExpectedMatchETag, in.ValueToken, out.Class, out.ETag)
	case s3client.OpDelete:
		return fmt.Sprintf("DELETE(%s) -> %s", in.Key, out.Class)
	default:
		return fmt.Sprintf("%s(%s) -> %s", in.Kind, in.Key, out.Class)
	}
}

// DescribeState formats one register state for a Porcupine trace.
func (m *S3ObjectModel) DescribeState(state S3ObjectState) string {
	if !state.Exists {
		return "<absent>"
	}
	return fmt.Sprintf("{tok=%s,etag=%s}", state.Token, state.ETag)
}

package history

import (
	"time"

	"github.com/anishathalye/porcupine"
	"github.com/kriyanshii/fuss/internal/s3check"
	"github.com/kriyanshii/fuss/internal/s3client"
)

// HistoryOpsFromRecords projects S3 OpRecords into s3check history ops.
func HistoryOpsFromRecords(ops []OpRecord) []s3check.HistoryOp {
	out := make([]s3check.HistoryOp, 0, len(ops))
	for i, rec := range ops {
		if rec.S3 == nil {
			continue
		}
		inToken, outToken := rec.Value, rec.Value
		switch rec.Op {
		case string(s3client.OpGet):
			inToken = ""
		case string(s3client.OpDelete), string(s3client.OpListV2):
			inToken, outToken = "", ""
		}
		out = append(out, s3check.HistoryOp{
			ClientID: rec.Process,
			OpIndex:  i,
			CallNs:   rec.CallNS,
			ReturnNs: rec.ReturnNS,
			Input: s3client.OpInput{
				Kind:         s3client.OpKind(rec.Op),
				Key:          rec.Key,
				ValueToken:   inToken,
				ExpectedETag: rec.S3.ExpectedMatchETag,
				Prefix:       rec.S3.Prefix,
			},
			Output: s3client.OpOutput{
				Class:      s3client.OutcomeClass(rec.S3.OutcomeClass),
				HTTPStatus: rec.S3.HTTPStatus,
				S3Code:     rec.S3.S3Code,
				ValueToken: outToken,
				ETag:       rec.S3.ReturnedETag,
				ListedKeys: append([]string(nil), rec.S3.ListedKeys...),
				Endpoint:   rec.S3.Endpoint,
				Err:        rec.Error,
			},
			ExpectedWriteETag: rec.S3.ExpectedWriteETag,
		})
	}
	return out
}

// CheckS3 runs s3check.CheckAll with a Porcupine verifier.
func CheckS3(ops []OpRecord, cfg s3check.CheckConfig) s3check.CheckResult {
	cfgTimeout := cfg.Timeout
	if cfgTimeout <= 0 {
		cfgTimeout = 5 * time.Second
	}
	var timedOut bool
	verify := func(model *s3check.S3ObjectModel, timed []s3check.TimedOp) bool {
		if len(timed) == 0 {
			return true
		}
		pModel := porcupine.Model{
			Init: func() interface{} { return model.Init() },
			Step: func(state, input, output interface{}) (bool, interface{}) {
				ok, next := model.Step(state.(s3check.S3ObjectState), input.(s3check.ModelInput), output.(s3check.ModelOutput))
				return ok, next
			},
			Equal: func(a, b interface{}) bool {
				return model.Equal(a.(s3check.S3ObjectState), b.(s3check.S3ObjectState))
			},
			DescribeOperation: func(input, output interface{}) string {
				return model.DescribeOperation(input.(s3check.ModelInput), output.(s3check.ModelOutput))
			},
			DescribeState: func(state interface{}) string {
				return model.DescribeState(state.(s3check.S3ObjectState))
			},
		}
		pOps := make([]porcupine.Operation, len(timed))
		for i, op := range timed {
			pOps[i] = porcupine.Operation{
				ClientId: op.ClientID,
				Input:    op.Input,
				Call:     op.Call,
				Output:   op.Output,
				Return:   op.Return,
			}
		}
		res, _ := porcupine.CheckOperationsVerbose(pModel, pOps, cfgTimeout)
		if res == porcupine.Unknown {
			timedOut = true
			return false
		}
		return res == porcupine.Ok
	}
	result := s3check.CheckAll(HistoryOpsFromRecords(ops), cfg, verify)
	if timedOut {
		result.Pass = false
		result.Timeout = true
		result.Reason = s3check.ReasonTimeout
	}
	return result
}

package s3worker

import (
	"sync"
	"sync/atomic"

	"github.com/kriyanshii/fuss/history"
	"github.com/kriyanshii/fuss/internal/s3check"
	"github.com/kriyanshii/fuss/internal/s3client"
)

// Stats counts classified outcomes.
type Stats struct {
	TotalOps      int64
	Acks          int64
	NotFound      int64
	PrecondFailed int64
	Indeterminate int64
	ProtocolErrs  int64
	CorruptBodies int64
}

// Recorder writes one OpRecord per completed S3 call.
type Recorder struct {
	log *history.Log

	mu       sync.Mutex
	nextIdx  int
	ops      []s3check.HistoryOp
	inflight atomic.Int64
	stats    Stats
}

// NewRecorder records against log. A nil log keeps an in-memory snapshot only.
func NewRecorder(log *history.Log) *Recorder {
	return &Recorder{log: log}
}

func (r *Recorder) nowNs() int64 {
	if r.log != nil {
		return r.log.Now()
	}
	return 0
}

// Inflight returns the current number of active S3 requests.
func (r *Recorder) Inflight() int64 {
	return r.inflight.Load()
}

// BeginInvoke reserves an OpIndex and increments inflight.
func (r *Recorder) BeginInvoke() (int, int64) {
	r.inflight.Add(1)
	r.mu.Lock()
	opIdx := r.nextIdx
	r.nextIdx++
	callNs := r.nowNs()
	r.mu.Unlock()
	return opIdx, callNs
}

// EndInvoke records the completed HistoryOp and one history.OpRecord.
func (r *Recorder) EndInvoke(clientID int, opIdx int, callNs int64, in s3client.OpInput, out s3client.OpOutput, expectedWriteETag string) s3check.HistoryOp {
	returnNs := r.nowNs()
	if r.log == nil {
		returnNs = callNs
	}
	if returnNs < callNs {
		returnNs = callNs
	}
	r.inflight.Add(-1)

	rec := s3check.HistoryOp{
		ClientID:          clientID,
		OpIndex:           opIdx,
		CallNs:            callNs,
		ReturnNs:          returnNs,
		Input:             in,
		Output:            out,
		ExpectedWriteETag: expectedWriteETag,
	}

	r.mu.Lock()
	r.ops = append(r.ops, rec)
	r.stats.TotalOps++
	switch out.Class {
	case s3client.OutcomeOK:
		r.stats.Acks++
	case s3client.OutcomeNotFound:
		r.stats.NotFound++
	case s3client.OutcomePrecondFailed:
		r.stats.PrecondFailed++
	case s3client.OutcomeIndeterminate:
		r.stats.Indeterminate++
	case s3client.OutcomeProtocolError:
		r.stats.ProtocolErrs++
	case s3client.OutcomeCorruptBody:
		r.stats.CorruptBodies++
	}
	r.mu.Unlock()

	if r.log != nil {
		r.log.Append(opRecordFromHistory(rec))
	}
	return rec
}

// Snapshot returns a copy of recorded S3 operations.
func (r *Recorder) Snapshot() []s3check.HistoryOp {
	r.mu.Lock()
	defer r.mu.Unlock()
	out := make([]s3check.HistoryOp, len(r.ops))
	copy(out, r.ops)
	return out
}

// Stats returns a copy of the outcome counters.
func (r *Recorder) Stats() Stats {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.stats
}

func opRecordFromHistory(op s3check.HistoryOp) history.OpRecord {
	status := history.StatusFail
	found := false
	value := op.Input.ValueToken
	switch op.Output.Class {
	case s3client.OutcomeOK:
		status = history.StatusOK
		if op.Input.Kind == s3client.OpGet {
			found = true
			value = op.Output.ValueToken
		}
		if op.Input.Kind == s3client.OpDelete || op.Input.Kind == s3client.OpListV2 {
			value = ""
		}
	case s3client.OutcomeNotFound:
		status = history.StatusOK
		value = ""
	case s3client.OutcomePrecondFailed:
		status = history.StatusFail
	case s3client.OutcomeIndeterminate:
		status = history.StatusInfo
	default:
		status = history.StatusFail
	}
	rec := history.OpRecord{
		Process:  op.ClientID,
		Op:       string(op.Input.Kind),
		Key:      op.Input.Key,
		Value:    value,
		Found:    found,
		Target:   op.Output.Endpoint,
		CallNS:   op.CallNs,
		ReturnNS: op.ReturnNs,
		Status:   status,
		Error:    op.Output.Err,
		S3: &history.S3OpMeta{
			OutcomeClass:      string(op.Output.Class),
			ExpectedMatchETag: op.Input.ExpectedETag,
			ExpectedWriteETag: op.ExpectedWriteETag,
			ReturnedETag:      op.Output.ETag,
			Prefix:            op.Input.Prefix,
			ListedKeys:        append([]string(nil), op.Output.ListedKeys...),
			HTTPStatus:        op.Output.HTTPStatus,
			S3Code:            op.Output.S3Code,
			Endpoint:          op.Output.Endpoint,
		},
	}
	return rec
}

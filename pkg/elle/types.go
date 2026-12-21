// Package elle is a standalone Adya/Elle list-append transactional
// isolation checker. It infers ww/wr/rw dependencies from committed
// reads and unique appends, then searches the resulting graph for
// cycles that rule out standard consistency models.
package elle

import "time"

// OpType is the Jepsen history event type.
type OpType string

const (
	OpInvoke OpType = "invoke"
	OpOk     OpType = "ok"
	OpFail   OpType = "fail"
	OpInfo   OpType = "info"
)

// MicroOpKind is a list-append micro-operation.
type MicroOpKind string

const (
	MicroRead   MicroOpKind = "r"
	MicroAppend MicroOpKind = "append"
)

// MicroOp is one read or append inside a transaction.
// Append is set for MicroAppend. Read is set for MicroRead; a nil
// or empty Read is the empty list.
type MicroOp struct {
	Kind   MicroOpKind `json:"kind"`
	Key    string      `json:"key"`
	Append int64       `json:"append,omitempty"`
	Read   []int64     `json:"read,omitempty"`
}

// Op is one history event. Index is the history position used for
// pairing, process order, and real-time order. Time is optional.
type Op struct {
	Type    OpType    `json:"type"`
	Process int       `json:"process"`
	Index   int       `json:"index"`
	Time    int64     `json:"time,omitempty"`
	Value   []MicroOp `json:"value"`
}

// Model is an Adya/Elle consistency model name.
type Model string

const (
	ModelReadUncommitted          Model = "read-uncommitted"
	ModelReadCommitted            Model = "read-committed"
	ModelRepeatableRead           Model = "repeatable-read"
	ModelSnapshotIsolation        Model = "snapshot-isolation"
	ModelStrongSessionSnapshotIso Model = "strong-session-snapshot-isolation"
	ModelStrongSnapshotIsolation  Model = "strong-snapshot-isolation"
	ModelSerializable             Model = "serializable"
	ModelStrictSerializable       Model = "strict-serializable"
)

// AnomalyKind is a directly detected isolation anomaly.
type AnomalyKind string

const (
	AnomalyInternal             AnomalyKind = "internal"
	AnomalyDuplicateElements    AnomalyKind = "duplicate-elements"
	AnomalyIncompatibleOrder    AnomalyKind = "incompatible-order"
	AnomalyG1a                  AnomalyKind = "G1a"
	AnomalyG1b                  AnomalyKind = "G1b"
	AnomalyLostUpdate           AnomalyKind = "lost-update"
	AnomalyG0                   AnomalyKind = "G0"
	AnomalyG0Process            AnomalyKind = "G0-process"
	AnomalyG0Realtime           AnomalyKind = "G0-realtime"
	AnomalyG1c                  AnomalyKind = "G1c"
	AnomalyG1cProcess           AnomalyKind = "G1c-process"
	AnomalyG1cRealtime          AnomalyKind = "G1c-realtime"
	AnomalyGSingle              AnomalyKind = "G-single"
	AnomalyGSingleProcess       AnomalyKind = "G-single-process"
	AnomalyGSingleRealtime      AnomalyKind = "G-single-realtime"
	AnomalyGNonadjacent         AnomalyKind = "G-nonadjacent"
	AnomalyGNonadjacentProcess  AnomalyKind = "G-nonadjacent-process"
	AnomalyGNonadjacentRealtime AnomalyKind = "G-nonadjacent-realtime"
	AnomalyG2Item               AnomalyKind = "G2-item"
	AnomalyG2ItemProcess        AnomalyKind = "G2-item-process"
	AnomalyG2ItemRealtime       AnomalyKind = "G2-item-realtime"
)

// Rel is a bitmask of dependency relations on one graph edge.
type Rel uint8

const (
	RelWW   Rel = 1 << iota // write-write
	RelWR                   // write-read
	RelRW                   // read-write anti-dependency
	RelProc                 // same-process order
	RelRT                   // real-time order
)

const (
	// RelData is the Adya DSG relation set.
	RelData Rel = RelWW | RelWR | RelRW
	// RelNonAnti is the non-anti-dependency data relations.
	RelNonAnti Rel = RelWW | RelWR
)

// Has reports whether r includes every bit in want.
func (r Rel) Has(want Rel) bool { return r&want == want }

// Options controls Check.
type Options struct {
	// ConsistencyModels defaults to [ModelStrictSerializable].
	ConsistencyModels []Model
	// Anomalies, if set, is an explicit override: Valid requires that
	// none of these kinds were found.
	Anomalies []AnomalyKind
	// CycleSearchTimeout is the per-SCC search budget. <= 0 uses 1000ms.
	CycleSearchTimeout time.Duration
	// MaxCyclesPerKind caps returned cycles of each kind, shortest first.
	// <= 0 uses 4.
	MaxCyclesPerKind int
}

// EdgeExplain is one reconstructed step of a cycle witness.
type EdgeExplain struct {
	FromTxn int
	ToTxn   int
	Rel     Rel
	Key     string
	Reason  string
}

// Anomaly is one detected isolation violation.
type Anomaly struct {
	Kind    AnomalyKind
	Cycle   []EdgeExplain
	OpIndex int64
	Key     string
	Detail  string
}

// CheckStats records checker work.
type CheckStats struct {
	Txns         int
	Keys         int
	Edges        int
	SCCs         int
	TimedOutSCCs int
	CyclesFound  int
	Elapsed      time.Duration
}

// Result is the checker verdict.
type Result struct {
	Valid         bool
	Unknown       bool
	UnknownReason string
	Anomalies     map[AnomalyKind][]Anomaly
	NotModels     []Model
	ModelsPassed  []Model
	Stats         CheckStats
}

// allModels is the lattice projection order, weakest first.
var allModels = []Model{
	ModelReadUncommitted,
	ModelReadCommitted,
	ModelRepeatableRead,
	ModelSnapshotIsolation,
	ModelStrongSessionSnapshotIso,
	ModelStrongSnapshotIsolation,
	ModelSerializable,
	ModelStrictSerializable,
}

func (o Options) withDefaults() Options {
	if len(o.ConsistencyModels) == 0 {
		o.ConsistencyModels = []Model{ModelStrictSerializable}
	}
	if o.CycleSearchTimeout <= 0 {
		o.CycleSearchTimeout = 1000 * time.Millisecond
	}
	if o.MaxCyclesPerKind <= 0 {
		o.MaxCyclesPerKind = 4
	}
	return o
}

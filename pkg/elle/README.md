# `elle` — Black-Box Transactional Isolation Checker for Go

[![Go Reference](https://pkg.go.dev/badge/github.com/kriyanshii/fuss/pkg/elle.svg)](https://pkg.go.dev/github.com/kriyanshii/fuss/pkg/elle)

`pkg/elle` is a zero-dependency, standard-library-only Go implementation of Adya/Elle transactional isolation checking for `list-append` histories. Given a concurrent history of read (`r`) and list-append (`append`) transactions, it reconstructs version order, builds a bitmask Direct Serialization Graph (DSG) with minimal real-time (`rt`) and process (`proc`) edges, detects direct and cyclic isolation anomalies, produces human-readable cycle witnesses, and projects results onto Adya's consistency model lattice.

## Install

```bash
go get github.com/kriyanshii/fuss/pkg/elle
```

`pkg/elle` and `pkg/elle/gen` import only the Go standard library.

## Quickstart

```go
package main

import (
	"fmt"
	"time"

	"github.com/kriyanshii/fuss/pkg/elle"
)

func main() {
	// Classic write skew (G2-item): T1 and T2 both read empty lists on k0 and k1,
	// then each appends to a different key.
	history := []elle.Op{
		{Index: 0, Type: elle.OpInvoke, Process: 0, Value: []elle.MicroOp{
			{Kind: elle.MicroRead, Key: "k0"}, {Kind: elle.MicroRead, Key: "k1"}, {Kind: elle.MicroAppend, Key: "k0", Append: 1},
		}},
		{Index: 1, Type: elle.OpInvoke, Process: 1, Value: []elle.MicroOp{
			{Kind: elle.MicroRead, Key: "k0"}, {Kind: elle.MicroRead, Key: "k1"}, {Kind: elle.MicroAppend, Key: "k1", Append: 2},
		}},
		{Index: 2, Type: elle.OpOk, Process: 0, Value: []elle.MicroOp{
			{Kind: elle.MicroRead, Key: "k0", Read: []int64{}}, {Kind: elle.MicroRead, Key: "k1", Read: []int64{}}, {Kind: elle.MicroAppend, Key: "k0", Append: 1},
		}},
		{Index: 3, Type: elle.OpOk, Process: 1, Value: []elle.MicroOp{
			{Kind: elle.MicroRead, Key: "k0", Read: []int64{}}, {Kind: elle.MicroRead, Key: "k1", Read: []int64{}}, {Kind: elle.MicroAppend, Key: "k1", Append: 2},
		}},
	}

	res := elle.Check(history, elle.Options{
		ConsistencyModels:  []elle.Model{elle.ModelStrictSerializable},
		CycleSearchTimeout: time.Second,
	})

	fmt.Printf("valid=%v unknown=%v anomalies=%v not_models=%v\n",
		res.Valid, res.Unknown, res.Anomalies, res.NotModels)
	fmt.Print(elle.Explain(res))
}
```

### Parsing Jepsen / `elle-cli` Histories

`elle.ParseJSONHistory` reads an `io.Reader` and accepts native Go-marshaled histories, Jepsen/`elle-cli` JSON arrays, and JSONL streams. Jepsen micro-ops use `[f k v]` triples. Keys may be strings or numbers. A `null` read becomes an empty list. Operation types are `invoke`, `ok`, `fail`, and `info`.

```go
package main

import (
	"fmt"
	"strings"

	"github.com/kriyanshii/fuss/pkg/elle"
)

func main() {
	raw := `[{"type":"ok","f":"txn","process":0,"index":0,"value":[["append","k0",1]]},{"type":"ok","f":"txn","process":1,"index":1,"value":[["r","k0",[1]]]}]`
	history, err := elle.ParseJSONHistory(strings.NewReader(raw))
	if err != nil {
		panic(err)
	}
	res := elle.Check(history, elle.Options{})
	fmt.Print(elle.Explain(res))
}
```

### Generating Workloads (`pkg/elle/gen`)

`pkg/elle/gen` generates seeded `list-append` histories with exponential hot-key skew and sliding-window key rotation (`MaxWritesPerKey`, default `32`) so read list lengths and memory remain bounded at scale. `History` takes the seed as its first argument. Unset `Config` fields use `KeyCount: 8`, `MaxWritesPerKey: 32`, `Txns: 1`, `Processes: 4`, and `MinOps`/`MaxOps` of `1`.

```go
package main

import (
	"fmt"

	"github.com/kriyanshii/fuss/pkg/elle"
	"github.com/kriyanshii/fuss/pkg/elle/gen"
)

func main() {
	h := gen.History(42, gen.Config{
		Txns:            10_000,
		Processes:       8,
		MinOps:          2,
		MaxOps:          4,
		KeyCount:        8,
		MaxWritesPerKey: 32,
	})
	res := elle.Check(h, elle.Options{})
	fmt.Printf("ops=%d valid=%v\n", len(h), res.Valid)
}
```

## Supported Anomalies

### Direct & Version-Order Anomalies

| Anomaly | Description |
|---|---|
| `internal` | Transaction fails to observe its own prior append, regresses on a later read, or reads a future value from itself. |
| `duplicate-elements` | An observed list contains duplicate elements despite unique-append semantics. |
| `G1a` | Aborted read: a transaction observes an append from an `OpFail` transaction. |
| `G1b` | Intermediate read: a transaction observes a non-final append of a multi-append transaction. |
| `incompatible-order` | Two observed reads on the same key disagree on prefix ordering. |
| `lost-update` (`P4`) | Two committed writers read the same prefix on a key and concurrently append, losing an update. |

### Cycle Anomalies (`ww`, `wr`, `rw`, `proc`, `rt`)

Each cycle family is checked over data dependencies alone and with session (`-process`) and real-time (`-realtime`) precedence edges:

| Family | Variants | Cycle Condition |
|---|---|---|
| `G0` | `G0`, `G0-process`, `G0-realtime` | Write cycle (`ww` + optional `proc`/`rt`). |
| `G1c` | `G1c`, `G1c-process`, `G1c-realtime` | Circular information flow (`ww` / `wr` with at least one `wr` and zero `rw`). |
| `G-single` | `G-single`, `G-single-process`, `G-single-realtime` | Cycle with **exact** count of `1` `rw` anti-dependency edge. |
| `G-nonadjacent` | `G-nonadjacent`, `G-nonadjacent-process`, `G-nonadjacent-realtime` | Cycle with `>= 2` `rw` anti-dependency edges where no two `rw` edges are adjacent (including wrap-around across the start node). |
| `G2-item` | `G2-item`, `G2-item-process`, `G2-item-realtime` | Anti-dependency cycle with `>= 1` `rw` edge (e.g., write skew). |

> **Indeterminate (`OpInfo`) & Timeout Semantics:** Unobserved `OpInfo` appends never emit `rw` anti-dependencies (avoiding false positives on timed-out aborts), while observed `OpInfo` appends are promoted into the graph. If cycle search on a strongly connected component exceeds `CycleSearchTimeout` before ruling out `ConsistencyModels`, `Check` returns `Valid: false, Unknown: true` (`UnknownReason: "cycle search timeout"`) rather than passing silently.

## Supported Consistency Models

`Result.NotModels` and `Result.ModelsPassed` project detected anomalies onto Adya's consistency lattice. These are the eight models in `pkg/elle/types.go`:

- `read-uncommitted` (`elle.ModelReadUncommitted`)
- `read-committed` (`elle.ModelReadCommitted`)
- `repeatable-read` (`elle.ModelRepeatableRead`)
- `snapshot-isolation` (`elle.ModelSnapshotIsolation`)
- `strong-session-snapshot-isolation` (`elle.ModelStrongSessionSnapshotIso`)
- `strong-snapshot-isolation` (`elle.ModelStrongSnapshotIsolation`)
- `serializable` (`elle.ModelSerializable`)
- `strict-serializable` (`elle.ModelStrictSerializable`)

## Benchmarks

Measured with `go test -bench=BenchmarkCheck -benchmem -benchtime=1x ./pkg/elle` on `darwin/arm64` (Apple M4). The checked-in benchmarks generate a clean history with `gen.History(1, gen.Config{KeyCount: 32, MaxWritesPerKey: 32, Txns: n, Processes: 8, MinOps: 2, MaxOps: 4})` and then time `elle.Check` only:

| Transactions | `elle.Check` | Heap / Allocs |
|---:|---:|---:|
| `1,000` | `2333042 ns/op` | `3123624 B/op` (`13149` allocs/op) |
| `10,000` | `26213125 ns/op` | `37621064 B/op` (`130362` allocs/op) |
| `100,000` | `271207958 ns/op` | `408771280 B/op` (`1311718` allocs/op) |

## Attribution & References

`pkg/elle` is based on the formalisms and design of Jepsen's [`elle`](https://github.com/jepsen-io/elle) checker:

- Kyle Kingsbury and Peter Alvaro, *"Elle: Inferring Isolation Anomalies from Experimental Observations,"* Proceedings of the VLDB Endowment, Vol. 14, No. 3, pp. 268–280, 2020 ([arXiv:2003.10554](https://arxiv.org/abs/2003.10554)).
- Atul Adya, *"Weak Consistency: A Generalized Theory and Optimistic Implementations for Distributed Transactions,"* PhD Thesis, MIT, 1999.

# dolt (`pipe_op` + `check.list_append`)

Zero-dependency MySQL v10 wire-protocol `pipe_op` worker and `pkg/elle` (`check.list_append`) scenarios for testing [`dolt sql-server`](https://github.com/dolthub/dolt) (target: Dolt v2.8.6) under `SERIALIZABLE`, process faults (`pause_node` + `kill_node`), and Linux `/dev/fuse` `crashfs` storage faults (`power_cut` + `torn_writes`).

## Components

- [`worker/`](worker/): Pure Go standard-library `pipe_op` `protocol: 1` worker speaking MySQL v10 wire protocol directly over TCP (`HandshakeV10`, `HandshakeResponse41` with `mysql_native_password` via `crypto/sha1` and `AuthSwitchRequest`, `COM_QUERY` `OK_Packet` / `ERR_Packet` / text `Resultset`, and `COM_QUIT`).
  - Dedicated single TCP connection per worker slot so `BEGIN`, every `SELECT`/`INSERT` micro-op, and `COMMIT` share one Dolt SQL session.
  - On connection setup, runs `CREATE DATABASE IF NOT EXISTS fuss_dolt`, `USE fuss_dolt`, creates `list_ops (k INT NOT NULL, seq BIGINT NOT NULL AUTO_INCREMENT, v INT NOT NULL, PRIMARY KEY (seq), INDEX idx_list_ops_k_seq (k, seq))`, sets `SET SESSION TRANSACTION ISOLATION LEVEL <isolation>`, and logs `SELECT @@transaction_isolation` to `stderr`.
  - Outcome mapping for `pkg/elle`:
    - Committed empty `SELECT`: returns `[]` (non-nil JSON array) with `"status": "ok"`.
    - Serialization / deadlock / lock-wait abort (MySQL error `1213` / SQLSTATE `40001`, `1205`, or message containing `deadlock`, `serialization`, or `conflict`): sends `ROLLBACK` and immediately returns `"status": "fail"` without retrying.
    - Ambiguous network, timeout, or non-conflict `COMMIT` error: closes and reconnects the socket (re-applying session isolation), and returns `"status": "info"` with `null` read values so `pkg/elle` treats the transaction as unobserved.
- Scenarios:
  - [`scenario_dolt_serializable.yaml`](scenario_dolt_serializable.yaml): Runs 8 concurrent workers over 4 hot keys (`k0..k3`) under `SERIALIZABLE` with `check.list_append` (`models: [serializable]`) to test whether Dolt silently accepts `SERIALIZABLE` while committing `G2-item` / write-skew anomalies.
  - [`scenario_dolt_faults.yaml`](scenario_dolt_faults.yaml): Cross-platform (macOS & Linux) scenario combining `SERIALIZABLE` `check.list_append` with `pause_node` (`SIGSTOP`/`SIGCONT`) and `kill_node` (`SIGKILL` + restart).
  - [`scenario_dolt_crashfs.yaml`](scenario_dolt_crashfs.yaml): Linux `/dev/fuse` `crashfs` (`write_through`) durability scenario combining `power_cut` (unsynced rollback + `torn_writes: true`, `sector_size: 4096`), `kill_node` restarts, mid-run `run_command` (`expect_exit: [0]`), and post-heal `check.convergence` verifying every acknowledged append survives in `list_ops`.
- Lifecycle & verification scripts:
  - [`scripts/start-dolt.sh`](scripts/start-dolt.sh): Initializes a Dolt repo only when `${data_dir}/.dolt` is absent (preserving state across restarts) and `exec`s `dolt sql-server --host 127.0.0.1 --port <port>` (Dolt v2.x defaults to user `root` with empty password).
  - [`scripts/ready-dolt.sh`](scripts/ready-dolt.sh): Zero-dependency readiness probe via `doltworker -ping`.
  - [`scripts/verify-dolt-acks.sh`](scripts/verify-dolt-acks.sh): Post-heal durability verifier via `doltworker -verify-acks`.

## Verified Live Results (Dolt v2.8.6)

Recorded directly from Fuss `-json` output on macOS (`darwin/arm64`) against unmodified `dolt version 2.8.6` (`/usr/local/bin/dolt`). On connection setup, Dolt v2.8.6 accepts `SET SESSION TRANSACTION ISOLATION LEVEL SERIALIZABLE` and reports `@@transaction_isolation=SERIALIZABLE`, yet commits concurrent overlapping read-then-append transactions with zero serialization aborts:

| Target | Scenario | Mode / Isolation | Seeds | Verdict (`-json`) | Total Acks (per seed) | Exit | Notes |
| --- | --- | --- | ---: | --- | --- | ---: | --- |
| Dolt `2.8.6` | [`scenario_dolt_serializable.yaml`](scenario_dolt_serializable.yaml) | `SERIALIZABLE` (`@@transaction_isolation=SERIALIZABLE`) | 3 | `3/3 ISOLATION VIOLATION` | `1,200` (`400 / 400 / 400`) | `1` | `incompatible-order` across keys on all 3 seeds (seed 1: `k0: [1 4 5 3] vs [1 2 4 5 3 ...]`, seed 2: `k7: [1..9] vs [1..8 10 9 ...]`, seed 3: `k0: [5] vs [2 5 6 4 1 3 ...]`; rules out `read-committed` through `strict-serializable`). `-replay-bundle /tmp/dolt-serializable-failed/seed-1` exited `0`; `fuss shrink` minimized `3 faults -> 0 faults` (`3/3` reproduced, witness `k13: [1] vs [2 1 3 ...]`). |
| Dolt `2.8.6` | [`scenario_dolt_faults.yaml`](scenario_dolt_faults.yaml) | `SERIALIZABLE` (`pause_node` + `kill_node`) | 2 | `2/2 ISOLATION VIOLATION` | `3,868` (`1,867 / 2,001`) | `1` | `all_nodes_ready: 2/2`, `pause_node: 2/2`, `kill_node: 1/2`; `incompatible-order` on both seeds (seed 1: `k45`, seed 2: `k48`). |

## Prerequisites

Install an unmodified `dolt` binary (target: Dolt v2.8.6) on `PATH` or pass `-target /path/to/dolt`.

Build the zero-dependency worker from the repository root:

```sh
go build -o examples/dolt/bin/doltworker ./examples/dolt/worker
```

Remove the compiled binary after local runs to keep the working tree clean:

```sh
rm -rf examples/dolt/bin
```

## Running the Scenarios

### 1. `SERIALIZABLE` Isolation Hunt (`scenario_dolt_serializable.yaml`)

```sh
export DOLT_BIN=$(command -v dolt)

go run . \
  -target "$DOLT_BIN" \
  -target-config examples/dolt/scenario_dolt_serializable.yaml \
  -seed 1 -n 3 -strict-exit -json \
  -save-failed-bundle /tmp/dolt-serializable-failed
```

If any seed reports `ISOLATION VIOLATION`, inspect the cycle witness and replay the bundle:

```sh
go run . explain /tmp/dolt-serializable-failed/seed-1
go run . -replay-bundle /tmp/dolt-serializable-failed/seed-1 -target "$DOLT_BIN"
```

### 2. Cross-Platform Process Faults (`scenario_dolt_faults.yaml`)

```sh
go run . \
  -target "$DOLT_BIN" \
  -target-config examples/dolt/scenario_dolt_faults.yaml \
  -seed 1 -n 5 -strict-exit -json \
  -save-failed-bundle /tmp/dolt-faults-failed
```

### 3. Linux `/dev/fuse` `crashfs` Storage Faults (`scenario_dolt_crashfs.yaml`)

Requires Linux with `/dev/fuse` and `fusermount3` (or Docker with `--device /dev/fuse --cap-add SYS_ADMIN`) and Linux builds of `dolt` and `examples/dolt/bin/doltworker`:

```sh
go run . \
  -target /usr/local/bin/dolt \
  -target-config examples/dolt/scenario_dolt_crashfs.yaml \
  -seed 1 -n 5 -strict-exit -json \
  -save-failed-bundle /tmp/dolt-crashfs-failed
```

Replay a failing bundle:

```sh
go run . -replay-bundle /tmp/dolt-crashfs-failed/seed-1 -target /usr/local/bin/dolt
```

## Hermetic Tests

MySQL v10 `HandshakeV10` / `HandshakeResponse41` (`mysql_native_password` with empty and non-empty passwords, plus `AuthSwitchRequest`), `COM_QUERY` `OK_Packet` / `ERR_Packet` / text `Resultset` framing, `[]` vs `null` (`info`) encoding, `ERR 1213` / `1205` no-retry aborts, socket-drop & stall recovery, `-ack-log` / `-verify-acks` durability checks, and `LoadYAMLTarget` validation of all three scenario YAML files are tested hermetically with zero external databases required:

```sh
go test -race -count=1 ./examples/dolt/...
```

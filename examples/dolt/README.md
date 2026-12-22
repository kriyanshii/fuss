# dolt (`pipe_op` + `check.list_append`)

Zero-dependency MySQL v10 wire-protocol `pipe_op` worker and `pkg/elle` (`check.list_append`) scenarios for testing [`dolt sql-server`](https://github.com/dolthub/dolt) (target: Dolt v2.8.6) under `SERIALIZABLE`, process faults (`pause_node` + `kill_node`), and Linux `/dev/fuse` `crashfs` storage faults (`power_cut` + `torn_writes`).

## Components

- [`worker/`](worker/): Pure Go standard-library `pipe_op` `protocol: 1` worker speaking MySQL v10 wire protocol directly over TCP (`HandshakeV10`, `HandshakeResponse41` with `mysql_native_password` via `crypto/sha1` and `AuthSwitchRequest`, `COM_QUERY` `OK_Packet` / `ERR_Packet` / text `Resultset`, and `COM_QUIT`).
  - Dedicated single TCP connection per worker slot so `BEGIN`, every `SELECT`/`INSERT` micro-op, and `COMMIT` share one Dolt SQL session.
  - On connection setup, runs `CREATE DATABASE IF NOT EXISTS fuss_dolt`, `USE fuss_dolt`, creates the one-row-per-key table `list_state (k INT NOT NULL, vals TEXT NOT NULL, PRIMARY KEY (k))` (updating via `INSERT INTO list_state (k, vals) VALUES (<int>, '<int>') ON DUPLICATE KEY UPDATE vals = CONCAT(vals, ',', VALUES(vals))` so concurrent same-key appends contend on the same row), sets `SET SESSION TRANSACTION ISOLATION LEVEL <isolation>`, and logs `SELECT @@transaction_isolation` to `stderr`.
  - Outcome mapping for `pkg/elle`:
    - Committed empty `SELECT`: returns `[]` (non-nil JSON array) with `"status": "ok"`.
    - Serialization / deadlock / merge-conflict abort (MySQL error `1213` / SQLSTATE `40001`, `1205`, message containing `deadlock`, `serialization`, or `conflict`, or error `1105` containing `lock`): sends `ROLLBACK` and immediately returns `"status": "fail"` without retrying.
    - Ambiguous network, timeout, or non-conflict `COMMIT` error: closes and reconnects the socket (re-applying session isolation), and returns `"status": "info"` with `null` read values so `pkg/elle` treats the transaction as unobserved.
- Scenarios:
  - [`scenario_dolt_serializable.yaml`](scenario_dolt_serializable.yaml): Runs 8 concurrent workers over 4 hot keys (`k0..k3`) under `SERIALIZABLE` with `check.list_append` (`models: [serializable]`) to test whether Dolt silently accepts `SERIALIZABLE` while committing `G2-item` / write-skew anomalies.
  - [`scenario_dolt_faults.yaml`](scenario_dolt_faults.yaml): Cross-platform (macOS & Linux) scenario combining `SERIALIZABLE` `check.list_append` with `pause_node` (`SIGSTOP`/`SIGCONT`) and `kill_node` (`SIGKILL` + restart).
  - [`scenario_dolt_crashfs.yaml`](scenario_dolt_crashfs.yaml): Linux `/dev/fuse` `crashfs` (`write_through`) durability scenario combining `power_cut` (unsynced rollback + `torn_writes: true`, `sector_size: 4096`), `kill_node` restarts, mid-run `run_command` (`expect_exit: [0]`), and post-heal `check.convergence` verifying every acknowledged append survives in `list_state`.
- Lifecycle & verification scripts:
  - [`scripts/start-dolt.sh`](scripts/start-dolt.sh): Initializes a Dolt repo only when `${data_dir}/.dolt` is absent (preserving state across restarts) and `exec`s `dolt sql-server --host 127.0.0.1 --port <port>` (Dolt v2.x defaults to user `root` with empty password).
  - [`scripts/ready-dolt.sh`](scripts/ready-dolt.sh): Zero-dependency readiness probe via `doltworker -ping`.
  - [`scripts/verify-dolt-acks.sh`](scripts/verify-dolt-acks.sh): Post-heal durability verifier via `doltworker -verify-acks`.

## Verified Live Results (Dolt v2.8.6)

Recorded directly from Fuss `-json` output on macOS (`darwin/arm64`) against unmodified `dolt version 2.8.6` (`/usr/local/bin/dolt`) using the one-row-per-key `list_state` schema. On connection setup, Dolt v2.8.6 accepts `SET SESSION TRANSACTION ISOLATION LEVEL SERIALIZABLE` and reports `@@transaction_isolation=SERIALIZABLE`. Same-row concurrent appends abort cleanly with commit-time merge conflicts (`fail`, zero `info`), so Dolt holds **Snapshot Isolation**, yet concurrent transactions reading disjoint keys and appending to each other's read keys still commit classic **`G2-item` write skew** without aborting:

| Target | Scenario | Mode / Isolation | Check Model | Seeds | Verdict (`-json`) | Total Acks (per seed) | Exit | Notes |
| --- | --- | --- | --- | ---: | --- | --- | ---: | --- |
| Dolt `2.8.6` | [`scenario_dolt_serializable.yaml`](scenario_dolt_serializable.yaml) | `SERIALIZABLE` (`@@transaction_isolation=SERIALIZABLE`) | `serializable` | 3 | `3/3 ISOLATION VIOLATION` | `351` (`116 / 115 / 120`, `849` conflict `fail`s, `0` `info`) | `1` | Pure `G2-item` write skew on all 3 seeds (`12` cycles/seed; e.g. seed 1: `T776 -rw[k25]-> T782; T782 -rw[k26]-> T776`, seed 2: `T716 -rw[k23]-> T708; T708 -rw[k22]-> T716`, seed 3: `T784 -rw[k25]-> T780; T780 -rw[k26]-> T784`). `not_models: [repeatable-read, serializable, strict-serializable]` (zero `incompatible-order`). |
| Dolt `2.8.6` | [`scenario_dolt_serializable.yaml`](scenario_dolt_serializable.yaml) (override `models: [snapshot-isolation]`) | `SERIALIZABLE` (`@@transaction_isolation=SERIALIZABLE`) | `snapshot-isolation` | 3 | `3/3 PASS` | `349` (`116 / 116 / 117`) | `0` | `valid=true` across all 3 seeds (`not_models: [repeatable-read, serializable, strict-serializable]` omits `snapshot-isolation`), confirming Dolt `2.8.6` satisfies Snapshot Isolation while not enforcing `SERIALIZABLE`. |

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

MySQL v10 `HandshakeV10` / `HandshakeResponse41` (`mysql_native_password` with empty and non-empty passwords, plus `AuthSwitchRequest`), `COM_QUERY` `OK_Packet` / `ERR_Packet` / text `Resultset` framing, `[]` vs `null` (`info`) encoding, `ERR 1213` / `1205` / `1105` conflict no-retry aborts, socket-drop & stall recovery, `-ack-log` / `-verify-acks` durability checks, and `LoadYAMLTarget` validation of all three scenario YAML files are tested hermetically with zero external databases required:

```sh
go test -race -count=1 ./examples/dolt/...
```

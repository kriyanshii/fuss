# dolt (`pipe_op` + `check.list_append`)

Zero-dependency MySQL v10 wire-protocol `pipe_op` worker and `pkg/elle` (`check.list_append`) scenarios for testing [`dolt sql-server`](https://github.com/dolthub/dolt) (target: Dolt v2.8.6) under `SERIALIZABLE`, process faults (`pause_node` + `kill_node`), and Linux `/dev/fuse` `crashfs` storage faults (`power_cut` + `torn_writes`).

## Components

- [`worker/`](worker/): Pure Go standard-library `pipe_op` `protocol: 1` worker speaking MySQL v10 wire protocol directly over TCP (`HandshakeV10`, `HandshakeResponse41` with `mysql_native_password` via `crypto/sha1` and `AuthSwitchRequest`, `COM_QUERY` `OK_Packet` / `ERR_Packet` / text `Resultset`, and `COM_QUIT`).
  - Dedicated single TCP connection per worker slot so `BEGIN`, every `SELECT`/`INSERT` micro-op, and `COMMIT` share one Dolt SQL session.
  - Handshake omits the schema name so a `power_cut` rollback of `fuss_dolt` cannot fail reconnect with error `1049` before `CREATE DATABASE` runs. On connection setup, runs `CREATE DATABASE IF NOT EXISTS fuss_dolt`, `USE fuss_dolt`, creates the one-row-per-key table `list_state (k INT NOT NULL, vals TEXT NOT NULL, PRIMARY KEY (k))` (updating via `INSERT INTO list_state (k, vals) VALUES (<int>, '<int>') ON DUPLICATE KEY UPDATE vals = CONCAT(vals, ',', VALUES(vals))` so concurrent same-key appends contend on the same row), sets `SET SESSION TRANSACTION ISOLATION LEVEL <isolation>`, and logs `SELECT @@transaction_isolation` to `stderr`. After restart, missing database `1049` or missing table `1146` maps to `"status": "info"` and the worker recreates the schema.
  - Outcome mapping for `pkg/elle`:
    - Committed empty `SELECT`: returns `[]` (non-nil JSON array) with `"status": "ok"`.
    - Serialization / deadlock / merge-conflict abort (MySQL error `1213` / SQLSTATE `40001`, `1205`, message containing `deadlock`, `serialization`, or `conflict`, or error `1105` containing `lock`): sends `ROLLBACK` and immediately returns `"status": "fail"` without retrying.
    - Ambiguous network, timeout, or non-conflict `COMMIT` error: closes and reconnects the socket (re-applying session isolation), and returns `"status": "info"` with `null` read values so `pkg/elle` treats the transaction as unobserved.
- Scenarios:
  - [`scenario_dolt_serializable.yaml`](scenario_dolt_serializable.yaml): Runs 8 concurrent workers over 4 hot keys (`k0..k3`) under `SERIALIZABLE` with `check.list_append` (`models: [serializable]`) to test whether Dolt silently accepts `SERIALIZABLE` while committing `G2-item` / write-skew anomalies.
  - [`scenario_dolt_faults.yaml`](scenario_dolt_faults.yaml): Cross-platform (macOS & Linux) scenario combining `SERIALIZABLE` `check.list_append` with `pause_node` (`SIGSTOP`/`SIGCONT`) and `kill_node` (`SIGKILL` + restart).
  - [`scenario_dolt_crashfs.yaml`](scenario_dolt_crashfs.yaml): Linux `/dev/fuse` `crashfs` (`write_through`) durability scenario combining `power_cut` (unsynced rollback + `torn_writes: true`, `sector_size: 4096`), `kill_node` restarts, mid-run `run_command` (`expect_exit: [0]`), and post-heal `check.convergence` verifying every acknowledged append survives in `list_state`. Checks `models: [snapshot-isolation]`. Sets `FUSS_BOOTSTRAP_SYNC=1` so the first ready probe creates `fuss_dolt` / `list_state` and recursively fsyncs the data directory before warmup.
- Lifecycle & verification scripts:
  - [`scripts/start-dolt.sh`](scripts/start-dolt.sh): Initializes a Dolt repo only when `${data_dir}/.dolt` is absent (preserving state across restarts) and `exec`s `dolt sql-server --host 127.0.0.1 --port <port>` (Dolt v2.x defaults to user `root` with empty password).
  - [`scripts/ready-dolt.sh`](scripts/ready-dolt.sh): Zero-dependency readiness probe via `doltworker -ping`. When `FUSS_BOOTSTRAP_SYNC=1`, also takes `${data_dir}`, creates `fuss_dolt` and `list_state` on the first successful ready, recursively fsyncs files then directories, and writes a marker in the trial directory (parent of `${data_dir}`) so post-cut ready does not re-sync recovery writes.
  - [`scripts/verify-dolt-acks.sh`](scripts/verify-dolt-acks.sh): Post-heal durability verifier via `doltworker -verify-acks`. Mid-run `run_command` omits unexpanded `${dir}` / `${client_port}` placeholders and reads `FUSS_TARGET_DATA_DIR` / `FUSS_TARGET_CLIENT_ADDR`.

## Verified Live Results (Dolt v2.8.6)

Recorded directly from Fuss `-json` output on macOS (`darwin/arm64`) against unmodified `dolt version 2.8.6` (`/usr/local/bin/dolt`) using the one-row-per-key `list_state` schema. On connection setup, Dolt v2.8.6 accepts `SET SESSION TRANSACTION ISOLATION LEVEL SERIALIZABLE` and reports `@@transaction_isolation=SERIALIZABLE`. Same-row concurrent appends abort cleanly with commit-time merge conflicts (`fail`, zero `info`), so Dolt holds **Snapshot Isolation**, yet concurrent transactions reading disjoint keys and appending to each other's read keys still commit classic **`G2-item` write skew** without aborting:

| Target | Scenario | Mode / Isolation | Check Model | Seeds | Verdict (`-json`) | Total Acks (per seed) | Exit | Notes |
| --- | --- | --- | --- | ---: | --- | --- | ---: | --- |
| Dolt `2.8.6` | [`scenario_dolt_serializable.yaml`](scenario_dolt_serializable.yaml) | `SERIALIZABLE` (`@@transaction_isolation=SERIALIZABLE`) | `serializable` | 3 | `3/3 ISOLATION VIOLATION` | `351` (`116 / 115 / 120`, `849` conflict `fail`s, `0` `info`) | `1` | Pure `G2-item` write skew on all 3 seeds (`12` cycles/seed; e.g. seed 1: `T776 -rw[k25]-> T782; T782 -rw[k26]-> T776`, seed 2: `T716 -rw[k23]-> T708; T708 -rw[k22]-> T716`, seed 3: `T784 -rw[k25]-> T780; T780 -rw[k26]-> T784`). `not_models: [repeatable-read, serializable, strict-serializable]` (zero `incompatible-order`). |
| Dolt `2.8.6` | [`scenario_dolt_serializable.yaml`](scenario_dolt_serializable.yaml) (override `models: [snapshot-isolation]`) | `SERIALIZABLE` (`@@transaction_isolation=SERIALIZABLE`) | `snapshot-isolation` | 3 | `3/3 PASS` | `349` (`116 / 116 / 117`) | `0` | `valid=true` across all 3 seeds (`not_models: [repeatable-read, serializable, strict-serializable]` omits `snapshot-isolation`), confirming Dolt `2.8.6` satisfies Snapshot Isolation while not enforcing `SERIALIZABLE`. |

### Linux `/dev/fuse` `crashfs` (`power_cut` + `torn_writes` + `kill_node`)

Recorded from Fuss `-json` in a non-root Linux container (`--device /dev/fuse --cap-add SYS_ADMIN`, `TMPDIR=/var/tmp/fuss-crashfs`) against unmodified Dolt `2.8.6`. Seeds 1–3, `-n 3`, `-strict-exit`, `models: [snapshot-isolation]`.

| Scenario | Seeds | Verdict (`-json`) | Acks | Exit | Notes |
| --- | ---: | --- | --- | ---: | --- |
| [`scenario_dolt_crashfs.yaml`](scenario_dolt_crashfs.yaml) without bootstrap sync | 3 | `3/3 CONVERGENCE TIMEOUT` | mid-run `landed` `0` | `1` | `label` `before-start`; seed 1 shrunk from 4 faults to one `power_cut` (`dropped_files=2`, `dropped_dir_ops=6`); shrunk replay `10/10 CONVERGENCE TIMEOUT` |
| [`scenario_dolt_crashfs.yaml`](scenario_dolt_crashfs.yaml) (`FUSS_BOOTSTRAP_SYNC=1`) | 3 | `3/3 PASS` | `1,848` (`612 / 623 / 613`) | `0` | `convergence.status` `converged`; mid-run `landed` `1/1`, `1/1`, `2/2`; `G2-item` present with `valid=true` under snapshot isolation; `all_nodes_ready` `3/3`, `power_cut` `3/3`, `kill_node` `1/3` |

Without bootstrap sync, restart re-initialized an empty Dolt repo after the cut. With `FUSS_BOOTSTRAP_SYNC=1`, the first ready probe fsyncs the initial directory entries before faults, and acknowledged appends survive `power_cut`.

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

MySQL v10 `HandshakeV10` / `HandshakeResponse41` (`mysql_native_password` with empty and non-empty passwords, plus `AuthSwitchRequest`), `COM_QUERY` `OK_Packet` / `ERR_Packet` / text `Resultset` framing, `[]` vs `null` (`info`) encoding, `ERR 1213` / `1205` / `1105` conflict no-retry aborts, post-`power_cut` `1049`/`1146` schema recreate, `-init-schema` / `-sync-tree` bootstrap, socket-drop & stall recovery, `-ack-log` / `-verify-acks` durability checks, and `LoadYAMLTarget` validation of all three scenario YAML files are tested hermetically with zero external databases required:

```sh
go test -race -count=1 ./examples/dolt/...
```

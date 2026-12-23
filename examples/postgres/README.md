# postgres (`pipe_op` + `check.list_append`)

End-to-end validation of Fuss's persistent NDJSON `pipe_op` driver and `pkg/elle` (`check.list_append`) against PostgreSQL 17.12, with built-in `-dialect immudb` support to reuse the exact same zero-dependency worker binary against `immudb 1.12.3 --pgsql-server`, including process-fault (`pause_node` + `kill_node`) and Linux `crashfs` (`power_cut` + `torn_writes`) scenarios.

## Components

- [`worker/`](worker/): Pure Go standard-library `pipe_op` `protocol: 1` worker speaking PostgreSQL v3 wire protocol directly over TCP (`StartupMessage`, `AuthenticationOk`, `AuthenticationCleartextPassword`, `AuthenticationMD5Password`, and `AuthenticationSASL` `SCRAM-SHA-256`).
  - Dedicated single TCP connection per worker slot so `BEGIN`, every `SELECT`/`INSERT` micro-op, and `COMMIT` share one backend snapshot.
  - Dialect DDL (Jepsen one-row-per-key `list-append` schema so concurrent same-key appends contend on the same row instead of out-of-order sequence allocation):
    - `-dialect postgres`: `list_state (k INT PRIMARY KEY, vals TEXT NOT NULL)` with atomic upsert `INSERT INTO list_state (k, vals) VALUES (<int>, '<int>') ON CONFLICT (k) DO UPDATE SET vals = list_state.vals || ',' || EXCLUDED.vals`; transactions opened with `BEGIN ISOLATION LEVEL <REPEATABLE READ|SERIALIZABLE>`.
    - `-dialect immudb`: `list_state (k INTEGER NOT NULL, vals VARCHAR(65535) NOT NULL, PRIMARY KEY (k))` with in-transaction `SELECT` + `INSERT`/`UPDATE` so `immudb` SSI tracks read-set dependencies on key updates; transactions opened with `BEGIN TRANSACTION`.
  - Outcome mapping for `pkg/elle`:
    - Committed empty `SELECT`: returns `[]` (non-nil JSON array) with `"status": "ok"`.
    - Serialization / deadlock abort (`40001`, `40P01`, or message containing `serialization`, `conflict`, or `could not serialize`): sends `ROLLBACK` and returns `"status": "fail"` immediately without retrying.
    - Ambiguous network, timeout, or non-conflict `COMMIT` error: closes and reconnects the socket, and returns `"status": "info"` with `null` read values so `pkg/elle` treats the transaction as unobserved.
- Calibration scenarios:
  - [`scenario_rr_control.yaml`](scenario_rr_control.yaml): PostgreSQL `-isolation "REPEATABLE READ"` control. Expected verdict: `ISOLATION VIOLATION` (`G2-item` write skew under Snapshot Isolation), exit `1`.
  - [`scenario_serializable_pass.yaml`](scenario_serializable_pass.yaml): PostgreSQL `-isolation "SERIALIZABLE"` pass scenario. Expected verdict: `PASS`, exit `0`.
  - [`scenario_immudb.yaml`](scenario_immudb.yaml): Reuses `pgworker` with `-dialect immudb -port 5432 -isolation "SERIALIZABLE"` against `immudb 1.12.3 --pgsql-server`.
- Fault-injection & targeted `immudb` hunting scenarios:
  - [`scenario_immudb_empty_key.yaml`](scenario_immudb_empty_key.yaml): High-contention uninitialized-key read skew hunt on `immudb 1.12.3 --pgsql-server` (`key_count: 3` (`k0..k2`), `ops_per_txn: 3` -> ~67% reads / ~33% appends, `max_writes_per_key: 4`, 12 workers, light `pause_node` jitter).
  - [`scenario_immudb_range_read.yaml`](scenario_immudb_range_read.yaml): Range-read predicate conflict hunt on `immudb 1.12.3 --pgsql-server` using `-range-probe` (`SELECT COUNT(*) FROM list_state WHERE k BETWEEN <k-1> AND <k+1>` before each read inside the same transaction over `key_count: 5` (`k0..k4`) with light `pause_node` jitter).
  - [`scenario_pg_faults.yaml`](scenario_pg_faults.yaml): Cross-platform (macOS & Linux) PostgreSQL 17 `SERIALIZABLE` scenario combining `pause_node` (`SIGSTOP`/`SIGCONT`) and `kill_node` (`SIGKILL` + WAL crash recovery restart).
  - [`scenario_immudb_faults.yaml`](scenario_immudb_faults.yaml): Cross-platform (macOS & Linux) `immudb --pgsql-server=true` scenario combining `pause_node` and `kill_node` + restart.
  - [`scenario_pg_crashfs.yaml`](scenario_pg_crashfs.yaml): Linux `/dev/fuse` `crashfs` (`write_through`) scenario for PostgreSQL 17 combining unsynced-write rollback (`power_cut`), torn multi-sector writes (`torn_writes: true`, `sector_size: 4096`), and `kill_node` + restart.
  - [`scenario_immudb_crashfs.yaml`](scenario_immudb_crashfs.yaml): Linux `/dev/fuse` `crashfs` (`write_through`) scenario for `immudb --pgsql-server=true` combining `power_cut` (unsynced rollback + `torn_writes: true`, `sector_size: 4096`), `kill_node` + restart, mid-run `run_command` (`expect_exit: [0]`), and post-heal `check.convergence` verifying every acknowledged append survives in `list_state`. Sets `FUSS_BOOTSTRAP_SYNC=1` so the first ready probe creates `list_state` and recursively fsyncs the data directory before warmup.
- Restart-safe lifecycle scripts:
  - [`scripts/start-postgres.sh`](scripts/start-postgres.sh): Runs `initdb` only when `${data_dir}/PG_VERSION` is absent, then `exec`s `postgres` directly on existing `PGDATA` so `kill_node` and `power_cut` restarts exercise WAL recovery with zero orphaned processes.
  - [`scripts/start-immudb.sh`](scripts/start-immudb.sh): Reuses `${data_dir}` across restarts and `exec`s `immudb --synced=true --pgsql-server=true` directly.
  - [`scripts/ready-postgres.sh`](scripts/ready-postgres.sh) & [`scripts/ready-immudb.sh`](scripts/ready-immudb.sh): Readiness probes via `pgworker -ping`. When `FUSS_BOOTSTRAP_SYNC=1`, `ready-immudb.sh` also takes `${data_dir}`, creates `list_state` on the first successful ready, recursively fsyncs files then directories, and writes a marker in the trial directory (parent of `${data_dir}`) so post-cut ready does not re-sync recovery writes.

## Verified Live Results

Recorded directly from Fuss `-json` output on macOS (`darwin/arm64`) against unmodified PostgreSQL 17.12 and `immudb 1.12.3` (`9a2bc872fad75811b17de800470ea76e86211142`) using the one-row-per-key `list_state` schema:

| Target | Scenario | Mode / Isolation | Seeds | Verdict (`-json`) | Total Acks (per seed) | Exit | Notes |
| --- | --- | --- | ---: | --- | --- | ---: | --- |
| PostgreSQL 17.12 | [`scenario_rr_control.yaml`](scenario_rr_control.yaml) | `REPEATABLE READ` | 3 | `3/3 ISOLATION VIOLATION` | `362` (`122 / 116 / 124`) | `1` | Pure `G2-item` write skew on all 3 seeds (`12` cycles/seed; e.g. seed 1: `T772 -rw[k24]-> T762; T762 -rw[k25]-> T772`), `not_models: [repeatable-read, serializable, strict-serializable]` (`snapshot-isolation` holds, zero `incompatible-order`) |
| PostgreSQL 17.12 | [`scenario_serializable_pass.yaml`](scenario_serializable_pass.yaml) | `SERIALIZABLE` | 3 | `3/3 PASS` | `286` (`96 / 93 / 97`) | `0` | `models: [serializable]`, `CyclesFound=0`, `valid=true` |
| `immudb 1.12.3` | [`scenario_immudb.yaml`](scenario_immudb.yaml) | `--pgsql-server=true`, `-dialect immudb -port 5432` | 3 | `3/3 PASS` | `248` (`80 / 82 / 86`) | `0` | `models: [serializable]`, `CyclesFound=0`, `valid=true` |
| `immudb 1.12.3` | [`scenario_immudb_empty_key.yaml`](scenario_immudb_empty_key.yaml) | `--pgsql-server=true`, uninitialized-key skew (`key_count: 3`, `ops_per_txn: 3`, 12 workers, `pause_node` jitter) | 3 | `3/3 PASS` | `1,114` (`362 / 374 / 378`) | `0` | `302` keys rotated/seed, `all_nodes_ready: 3/3`, `CyclesFound=0` |
| `immudb 1.12.3` | [`scenario_immudb_range_read.yaml`](scenario_immudb_range_read.yaml) | `--pgsql-server=true`, `-range-probe` (`key_count: 5`, `BETWEEN k-1 AND k+1`, `pause_node` jitter) | 3 | `3/3 PASS` | `383` (`124 / 126 / 133`) | `0` | `102–103` keys/seed, `all_nodes_ready: 3/3`, `CyclesFound=0` |

### Linux `/dev/fuse` `crashfs` (`power_cut` + `torn_writes` + `kill_node`)

Recorded from Fuss `-json` in a non-root Linux container (`--device /dev/fuse --cap-add SYS_ADMIN`, `TMPDIR=/var/tmp/fuss-crashfs`) against unmodified PostgreSQL 17.12 and `immudb 1.12.3 --synced=true --pgsql-server=true`. Seeds 1–3, `-n 3`, `-strict-exit`.

| Target | Scenario | Seeds | Verdict (`-json`) | Acks | Exit | Notes |
| --- | --- | ---: | --- | --- | ---: | --- |
| PostgreSQL 17.12 | [`scenario_pg_crashfs.yaml`](scenario_pg_crashfs.yaml) | 3 | `3/3 PASS` | `1,133` (`370 / 387 / 376`) | `0` | `all_nodes_ready` `3/3`, `fault_action_fired_power_cut` `3/3`, `fault_action_fired_kill_node` `3/3` |
| `immudb 1.12.3` | [`scenario_immudb_crashfs.yaml`](scenario_immudb_crashfs.yaml) without bootstrap sync | 3 | `3/3 CONVERGENCE TIMEOUT` | mid-run `landed` `0` | `1` | `label` `before-start`; seed 1 shrunk from 4 faults to one `power_cut` (`dropped_files=8`, `dropped_dir_ops=14`); shrunk replay `10/10 CONVERGENCE TIMEOUT` |
| `immudb 1.12.3` | [`scenario_immudb_crashfs.yaml`](scenario_immudb_crashfs.yaml) (`FUSS_BOOTSTRAP_SYNC=1`) | 3 | `3/3 PASS` | `1,344` (`450 / 431 / 463`) | `0` | `convergence.status` `converged`; mid-run `landed` `1/1`, `1/1`, `2/2`; `all_nodes_ready` `3/3`, `power_cut` `3/3`, `kill_node` `1/3` |

Without bootstrap sync, restart re-initialized an empty immudb directory after the cut. With `FUSS_BOOTSTRAP_SYNC=1`, the first ready probe fsyncs the initial directory entries before faults, and acknowledged appends survive `power_cut`.

## Build the Worker

From the repository root (zero external dependencies):

```sh
go build -o examples/postgres/bin/pgworker ./examples/postgres/worker
```

Remove the compiled binary after local runs to keep the working tree clean:

```sh
rm -rf examples/postgres/bin
```

## 30-Minute PostgreSQL 17.12 Calibration Runbook

Point `POSTGRES_BIN` (or `-target`) at PostgreSQL 17.12 (`initdb` is resolved automatically next to `postgres` or from `PATH`).

### 1. Control: `REPEATABLE READ` (expect `ISOLATION VIOLATION`)

```sh
export POSTGRES_BIN=/usr/local/opt/postgresql@17/bin/postgres

go run . \
  -target "$POSTGRES_BIN" \
  -target-config examples/postgres/scenario_rr_control.yaml \
  -seed 1 -n 3 -json \
  -save-failed-bundle /tmp/pg-rr-failed
```

Inspect the witness and replay a saved bundle:

```sh
go run . explain /tmp/pg-rr-failed/seed-1
go run . -replay-bundle /tmp/pg-rr-failed/seed-1 -target "$POSTGRES_BIN"
```

Optional SCRAM-SHA-256 auth check (sets `--auth=scram-sha-256` during `initdb`):

```sh
POSTGRES_AUTH=scram-sha-256 PGPASSWORD=fuss-secret \
go run . \
  -target "$POSTGRES_BIN" \
  -target-config examples/postgres/scenario_rr_control.yaml \
  -seed 1 -n 1 -json
```

### 2. Pass: `SERIALIZABLE` (expect `PASS`)

With `-isolation "SERIALIZABLE"`, PostgreSQL SSI aborts conflicting transactions with SQLSTATE `40001`, which `pgworker` maps to `"fail"` without retry:

```sh
go run . \
  -target "$POSTGRES_BIN" \
  -target-config examples/postgres/scenario_serializable_pass.yaml \
  -seed 1 -n 5 -strict-exit -json
```

For a longer calibration sweep (~30 minutes across seeds):

```sh
go run . \
  -target "$POSTGRES_BIN" \
  -target-config examples/postgres/scenario_serializable_pass.yaml \
  -seed 1 -n 100 -strict-exit -json \
  -save-failed-bundle /tmp/pg-serializable-failed
```

## Follow-On: `immudb 1.12.3 --pgsql-server` Isolation & Fault Hunts

Reuse the exact same `examples/postgres/bin/pgworker` binary against an unmodified `immudb 1.12.3` binary (`--pgsql-server=true` on port `5432`):

### Baseline Isolation (`scenario_immudb.yaml`)

```sh
export IMMUDB_BIN=/usr/local/bin/immudb

go run . \
  -target "$IMMUDB_BIN" \
  -target-config examples/postgres/scenario_immudb.yaml \
  -seed 1 -n 5 -strict-exit -json \
  -save-failed-bundle /tmp/immudb-pgsql-failed
```

### 1. Uninitialized-Key Read Skew (`scenario_immudb_empty_key.yaml`)

Probes whether `immudb`'s SSI conflict tracker misses read-set registration on 0-row `SELECT`s before a concurrent first-row `INSERT` (`key_count: 3`, `ops_per_txn: 3`, `max_writes_per_key: 4`, 12 workers, light `pause_node` jitter):

```sh
go run . \
  -target "$IMMUDB_BIN" \
  -target-config examples/postgres/scenario_immudb_empty_key.yaml \
  -seed 1 -n 5 -strict-exit -json \
  -save-failed-bundle /tmp/immudb-empty-key-failed
```

### 2. Range-Read Predicate Conflict Hunt (`scenario_immudb_range_read.yaml`)

Enables `-range-probe` so every read micro-op first runs `SELECT COUNT(*) FROM list_state WHERE k BETWEEN <k-1> AND <k+1>` inside the same `BEGIN TRANSACTION` block:

```sh
go run . \
  -target "$IMMUDB_BIN" \
  -target-config examples/postgres/scenario_immudb_range_read.yaml \
  -seed 1 -n 5 -strict-exit -json \
  -save-failed-bundle /tmp/immudb-range-read-failed
```

If any seed reports `ISOLATION VIOLATION`, inspect the saved witness and replay the seed:

```sh
go run . explain /tmp/immudb-pgsql-failed/seed-1
go run . -replay-bundle /tmp/immudb-pgsql-failed/seed-1 -target "$IMMUDB_BIN"
```

## Cross-Platform Process Faults (`pause_node` + `kill_node`)

These scenarios run natively on both macOS and Linux without FUSE or root privileges.

### PostgreSQL 17 (`scenario_pg_faults.yaml`)

```sh
go run . \
  -target "$POSTGRES_BIN" \
  -target-config examples/postgres/scenario_pg_faults.yaml \
  -seed 1 -n 5 -strict-exit -json \
  -save-failed-bundle /tmp/pg-faults-failed
```

Replay any saved failure bundle:

```sh
go run . explain /tmp/pg-faults-failed/seed-1
go run . -replay-bundle /tmp/pg-faults-failed/seed-1 -target "$POSTGRES_BIN"
```

### `immudb 1.12.3 --pgsql-server` (`scenario_immudb_faults.yaml`)

```sh
go run . \
  -target "$IMMUDB_BIN" \
  -target-config examples/postgres/scenario_immudb_faults.yaml \
  -seed 1 -n 5 -strict-exit -json \
  -save-failed-bundle /tmp/immudb-faults-failed
```

Replay any saved failure bundle:

```sh
go run . explain /tmp/immudb-faults-failed/seed-1
go run . -replay-bundle /tmp/immudb-faults-failed/seed-1 -target "$IMMUDB_BIN"
```

## Linux `/dev/fuse` `crashfs` Storage Faults (`power_cut` + `torn_writes` + `kill_node`)

`crashfs` mounts `${data_dir}` on a rootless FUSE crash filesystem (`crash_fs: true`, `crash_fs_io_mode: write_through`) and injects unsynced-write rollback (`power_cut`), torn 4 KiB multi-sector writes (`torn_writes: true`, `sector_size: 4096`), and hard crashes (`kill_node`) followed by recovery restarts. Requires Linux with `/dev/fuse` and `fusermount3` (or Docker with `--device /dev/fuse --cap-add SYS_ADMIN`).

### PostgreSQL 17 (`scenario_pg_crashfs.yaml`)

On a Linux host (with `pgworker` built for Linux):

```sh
go build -o examples/postgres/bin/pgworker ./examples/postgres/worker

go run . \
  -target /usr/lib/postgresql/17/bin/postgres \
  -target-config examples/postgres/scenario_pg_crashfs.yaml \
  -seed 1 -n 5 -strict-exit -json \
  -save-failed-bundle /tmp/pg-crashfs-failed
```

Replay a failing `crashfs` bundle on Linux:

```sh
go run . -replay-bundle /tmp/pg-crashfs-failed/seed-1 -target /usr/lib/postgresql/17/bin/postgres
```

### `immudb 1.12.3 --pgsql-server` (`scenario_immudb_crashfs.yaml`)

On a Linux host (or inside a Linux container with `--device /dev/fuse --cap-add SYS_ADMIN`, with Linux builds of `immudb` and `examples/postgres/bin/pgworker`):

```sh
go run . \
  -target /usr/local/bin/immudb \
  -target-config examples/postgres/scenario_immudb_crashfs.yaml \
  -seed 1 -n 5 -strict-exit -json \
  -save-failed-bundle /tmp/immudb-crashfs-failed
```

Replay a failing `crashfs` bundle on Linux:

```sh
go run . -replay-bundle /tmp/immudb-crashfs-failed/seed-1 -target /usr/local/bin/immudb
```

## Hermetic Tests

The wire protocol, authentication modes (`Ok`, cleartext, MD5, `SCRAM-SHA-256`), dialect DDL, empty-list `[]` vs `null` (`info`) encoding, `40001`/`40P01` no-retry aborts, `-range-probe` `BETWEEN` SQL emission, `-ack-log` / `-verify-acks` durability verification, `-init-schema` / `-sync-tree` bootstrap, `kill_node`/`pause_node` drop & stall recovery, and `LoadYAMLTarget` validation of all nine scenario configs are tested hermetically with zero external databases required:

```sh
go test -race -count=1 ./examples/postgres/...
```

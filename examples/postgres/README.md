# postgres (`pipe_op` + `check.list_append`)

End-to-end validation of Fuss's persistent NDJSON `pipe_op` driver and `pkg/elle` (`check.list_append`) against PostgreSQL 17.12, with built-in `-dialect immudb` support to reuse the exact same zero-dependency worker binary against `immudb 1.12.3 --pgsql-server`.

## Components

- [`worker/`](worker/): Pure Go standard-library `pipe_op` `protocol: 1` worker speaking PostgreSQL v3 wire protocol directly over TCP (`StartupMessage`, `AuthenticationOk`, `AuthenticationCleartextPassword`, `AuthenticationMD5Password`, and `AuthenticationSASL` `SCRAM-SHA-256`).
  - Dedicated single TCP connection per worker slot so `BEGIN`, every `SELECT`/`INSERT` micro-op, and `COMMIT` share one backend snapshot.
  - Dialect DDL:
    - `-dialect postgres`: `list_ops (k INT NOT NULL, seq BIGSERIAL PRIMARY KEY, v INT NOT NULL)` + `idx_list_ops_k_seq ON list_ops (k, seq)`, transactions opened with `BEGIN ISOLATION LEVEL <REPEATABLE READ|SERIALIZABLE>`.
    - `-dialect immudb`: `list_ops (k INTEGER NOT NULL, seq INTEGER AUTO_INCREMENT, v INTEGER NOT NULL, PRIMARY KEY (seq))`, transactions opened with `BEGIN TRANSACTION`.
  - Outcome mapping for `pkg/elle`:
    - Committed empty `SELECT`: returns `[]` (non-nil JSON array) with `"status": "ok"`.
    - Serialization / deadlock abort (`40001`, `40P01`, or message containing `serialization`, `conflict`, or `could not serialize`): sends `ROLLBACK` and returns `"status": "fail"` immediately without retrying.
    - Ambiguous network, timeout, or non-conflict `COMMIT` error: closes and reconnects the socket, and returns `"status": "info"` with `null` read values so `pkg/elle` treats the transaction as unobserved.
- [`scenario_rr_control.yaml`](scenario_rr_control.yaml): Calibration control against PostgreSQL with `-isolation "REPEATABLE READ"`. Expected verdict: `ISOLATION VIOLATION` (`G2-item` / `incompatible-order` under append-only `BIGSERIAL` inserts), exit `1`.
- [`scenario_serializable_pass.yaml`](scenario_serializable_pass.yaml): Calibration pass against PostgreSQL with `-isolation "SERIALIZABLE"`. Expected verdict: `PASS`, exit `0`.
- [`scenario_immudb.yaml`](scenario_immudb.yaml): Reuses the exact same `pgworker` binary with `-dialect immudb -port 5432 -isolation "SERIALIZABLE"` against `immudb 1.12.3 --pgsql-server`.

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

### 1. Control: `REPEATABLE READ` (expect `ISOLATION VIOLATION` / `G2-item`)

PostgreSQL `REPEATABLE READ` implements Snapshot Isolation and allows write skew (`G2-item`) across concurrent read-append transactions:

```sh
export POSTGRES_BIN=/path/to/postgresql-17.12/bin/postgres

go run . \
  -target "$POSTGRES_BIN" \
  -target-config examples/postgres/scenario_rr_control.yaml \
  -seed 1 -n 3 -json \
  -save-failed-bundle /tmp/pg-rr-failed
```

Inspect the cycle witness on a failing seed:

```sh
go run . explain /tmp/pg-rr-failed/seed-1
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

## Follow-On: `immudb 1.12.3 --pgsql-server` Isolation Hunt

Reuse the exact same `examples/postgres/bin/pgworker` binary against an unmodified `immudb 1.12.3` binary (`--pgsql-server=true` on port `5432`):

```sh
export IMMUDB_BIN=/path/to/immudb

go run . \
  -target "$IMMUDB_BIN" \
  -target-config examples/postgres/scenario_immudb.yaml \
  -seed 1 -n 5 -strict-exit -json \
  -save-failed-bundle /tmp/immudb-pgsql-failed
```

If any seed reports `ISOLATION VIOLATION`, inspect the saved witness and replay the seed:

```sh
go run . explain /tmp/immudb-pgsql-failed/seed-1
go run . -replay-bundle /tmp/immudb-pgsql-failed/seed-1 -target "$IMMUDB_BIN"
```

## Hermetic Tests

The wire protocol, authentication modes (`Ok`, cleartext, MD5, `SCRAM-SHA-256`), dialect DDL, empty-list `[]` vs `null` (`info`) encoding, `40001`/`40P01` no-retry aborts, and connection-drop recovery are tested against an in-process mock PostgreSQL v3 TCP server with zero external databases required:

```sh
go test -race -count=1 ./examples/postgres/...
```

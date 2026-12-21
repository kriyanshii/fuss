# immudb

One-node [immudb](https://github.com/codenotary/immudb) (`--synced=true`) crashfs `power_cut`. Tested unmodified `master` commit `822da9531e0fe87ab50d432f687b42845615070a` (latest stable release tag `v1.12.3` @ `9a2bc872fad75811b17de800470ea76e86211142`). Upstream issue: TBD (link after filing). Not run in CI. Leave the immudb binary unmodified.

## Documented promise

`cmd/immudb/command/init.go:73` (`--synced`, default `true`):

> `"synced mode prevents data lost under unexpected crashes but affects performance"`

`embedded/store/options.go:40, 92-96` and `cmd/immuadmin/command/database.go:71`:

> `// Fsync during commit process` (`Synced bool`, default `true`)
> `// Fsync frequency during commit process` (`SyncFrequency time.Duration`, default `DefaultSyncFrequency = 20 * time.Millisecond`; `--sync-frequency`: `"set the fsync frequency during commit process"`)

`embedded/store/immustore.go:1613-1637, 777-817, 3386-3499`:

- Under `--synced=true`, `ImmuStore.commit()` (lines 1619-1620: `// note: durability is ensured only if the store is in sync mode`) blocks on `s.commitWHub.WaitFor(ctx, hdr.ID)` until `syncer()` invokes `s.sync()`, which flushes and `Sync()`s every `vLog`, `txLog`, and `cLog` before signaling `s.commitWHub.DoneUpto(commitUpToTxID)` (line 3496).
- Passing per-DB `SyncFrequency: 0` in `CreateDatabaseV2` makes `syncer()` sleep `0ms` (line 793), so no acknowledged `Set` can be lost to an async batching window.

On an unmodified build with `--synced=true`, databases created via `CreateDatabaseV2` (`Autoload: true`, `Synced: true`, `SyncFrequency: 0`) and their acknowledged `Set` writes vanish with `database does not exist` after a `power_cut`. Fuss's `-json` verdict is `LOST WRITE`, and `immudb-probe-a.yaml` has no `known_bugs` entry, so the process exits 1.

## Root cause

- `CreateDatabaseV2` (`pkg/server/server.go:1086-1093`) commits database settings to `systemdb` via `s.saveDBOptions(dbOpts)`, then calls `os.MkdirAll(path.Join(opts.GetDBRootPath(), dbOpts.Database), store.DefaultFileMode)` (line 1092, error unchecked) without calling `fileutils.SyncDir(opts.GetDBRootPath())` (`<data_dir>`). (`NewDB` at `pkg/database/database.go:332-341` and `loadDefaultDatabase` at `pkg/server/server.go:639` omit `<data_dir>` sync as well.)
- When the new database opens, `multiapp.OpenWithHooks` (`embedded/appendable/multiapp/multi_app.go:154-162`) calls `fileutils.SyncDir(path, filepath.Dir(path))`, which syncs `<data_dir>/<db>/{tx,commit,val_0}` and `<data_dir>/<db>`, stopping one level below `<data_dir>`.
- On power loss, `crashfs` drops zero file bytes (`dropped_files=0`, `dropped_bytes=0`) and drops the unsynced `<data_dir>/<db>` directory entries (`dropped_dir_ops=24..30`). On restart, `systemdb` recovers `ts=5` (admin user + 4 user database configs), while `loadUserDatabases` (`pkg/server/server.go:653-671`) discovers user databases solely via `ioutil.ReadDir(s.Options.Dir)`, loads 0 user databases, and subsequent `OpenSession` calls return `database does not exist`.

## Observed verified results

| Scenario | Description | Seeds | Verdict (`-json`) | Acks | `fault_action_fired_power_cut` | `crashfs` drops | Exit |
| --- | --- | ---: | --- | ---: | --- | --- | ---: |
| `immudb-probe-b.yaml` | Positive control: pre-existing synced `defaultdb` + `Set` under `--synced=true` | 3 | `3/3 PASS` | 234 (75, 81, 78) | `3/3` | Seed 1: `dropped_files=0`, `dropped_bytes=0`, `dropped_dir_ops=0` | `0` |
| `immudb-probe-a.yaml` | Target hypothesis: `CreateDatabaseV2` (`Autoload=true`, `Synced=true`, `SyncFrequency=0`) + `Set` | 5 | `5/5 LOST WRITE` | 388 | `5/5` | `dropped_files=0`, `dropped_bytes=0`, `dropped_dir_ops=24..30` | `1` |

Seed 1 on `immudb-probe-a.yaml` reproduced `10/10` times with identical verdict (`LOST WRITE`), `label: "before-start"`, `acks=75`, and `fault_action_fired_power_cut: 1/1`. Replaying the saved seed-1 failure bundle with `-replay-bundle` exited `0` with an exact verdict match.

## Build

Build an unmodified `immudb` binary for Linux from a `codenotary/immudb` checkout:

```sh
git checkout 822da9531e0fe87ab50d432f687b42845615070a
export IMMUDB_BIN="$PWD/immudb"
CGO_ENABLED=0 GOOS=linux GOARCH=arm64 go build -o "$IMMUDB_BIN" ./cmd/immudb
```

From the fuss repository root, build the nested gRPC workload helper for the same platform:

```sh
(cd examples/immudb/immuop && CGO_ENABLED=0 GOOS=linux GOARCH=arm64 go build -o ../bin/immuop .)
```

`examples/immudb/scripts/start-immudb.sh` uses `-target` when that binary is executable, and otherwise `IMMUDB_BIN`.

## Run

`crashfs` `power_cut` requires Linux, `/dev/fuse`, and `fusermount3`. From the fuss repository root, build the local container image from `Dockerfile` (or run `fuss` directly on a Linux host with `/dev/fuse`):

```sh
docker build -t fuss .
```

Run Probe B (positive control — pre-existing synced `defaultdb`; expected `3/3 PASS`, exit `0`):

```sh
docker run --rm --device /dev/fuse --cap-add SYS_ADMIN \
  -v "$PWD:/src" -w /src \
  -v "$IMMUDB_BIN:/usr/local/bin/immudb:ro" \
  -e IMMUDB_BIN=/usr/local/bin/immudb \
  fuss \
  -target /usr/local/bin/immudb \
  -target-config examples/immudb/immudb-probe-b.yaml \
  -seed 1 -n 3 -strict-exit -json
```

Run Probe A (`CreateDatabaseV2` + `Set` under `--synced=true`, `SyncFrequency=0`; expected `5/5 LOST WRITE`, exit `1`):

```sh
docker run --rm --device /dev/fuse --cap-add SYS_ADMIN \
  -v "$PWD:/src" -w /src \
  -v "$IMMUDB_BIN:/usr/local/bin/immudb:ro" \
  -e IMMUDB_BIN=/usr/local/bin/immudb \
  fuss \
  -target /usr/local/bin/immudb \
  -target-config examples/immudb/immudb-probe-a.yaml \
  -seed 1 -n 5 -strict-exit -json \
  -save-failed-bundle /tmp/immudb-probe-a-failed
```

## Client

`examples/immudb/immuop` is a self-contained nested Go module (`examples/immudb/immuop/go.mod`) that speaks gRPC directly to `immudb` using default superadmin credentials (`immudb`/`immudb`):

- `health`: calls gRPC `Health` and prints `OK`.
- `init-bootstrap`: opens `defaultdb` (`CurrentState`) and `fsync`s the initial bootstrap tree (`immudb.identifier`, `systemdb`, `defaultdb`, `<data_dir>`) once before warmup.
- `put-default` / `get-default`: writes and reads keys on `defaultdb`.
- `put-newdb` / `get-newdb`: maps fuss key `k<n>` to database `db_new_<n>`, calling `CreateDatabaseV2` (`Autoload: true`, `SyncFrequency: 0`) then `Set` (`put-newdb`) or `OpenSession` + `Get` (`get-newdb`).

Exit `0` with empty stdout on `get-*` signals definitive absence (`database does not exist` or `key not found`). Exit `120` (or `FUSS_INFO_EXIT_CODE`) marks an uncertain mutating request.

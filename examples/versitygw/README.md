# VersityGW

One-node [VersityGW](https://github.com/versity/versitygw) (`posix --fsync`) crashfs `power_cut`. Tested unmodified `main` commit `52e7ce2816cf19556285f7724872884d0ebee0a4` (latest release tag `v1.12.0` @ `830eaa9e09dc69ac2c9305d27bc1682d264f83c9`). Upstream issue: TBD (link after filing). Not run in CI. Leave the VersityGW binary unmodified.

## Documented promise

`cmd/internal/gwcli/posix.go:164-166` (`--fsync` / `VGW_FSYNC`):

> `"flush each new object's data, metadata and directory entries to stable storage before acknowledging the write (slower; acknowledged objects survive power loss)"`

`backend/posix/posix.go:338-341`:

> `// Fsync flushes each new object's data, metadata and directory entries to stable storage before the write is acknowledged, so an acknowledged object survives a crash or power loss. Disabled by default, which leaves durability to the filesystem's own writeback.`

On an unmodified build with `--fsync` (`VGW_FSYNC=true`), objects acknowledged after `CreateBucket` + `PutObject` vanish with `404 NoSuchBucket` after a `power_cut`. Fuss's `-json` verdict is `LOST WRITE`, and `versitygw-probe-a.yaml` has no `known_bugs` entry, so the process exits 1.

## Root cause

- `CreateBucket` (`backend/posix/posix.go:1081-1214`) calls `os.Mkdir(p.BucketPath(bucket), p.newDirPerm)` (line 1108) and writes bucket metadata/xattrs without `fsync`ing `<root>/<bucket>` or `<root>` (the gateway root directory), whether `--fsync` is enabled or not.
- `PutObject --fsync` flushes the object file (`syncData()`) and parent prefix directories via `openDirForSync` (`backend/posix/fsync.go:51-70`) and `syncObjectMeta` (`backend/posix/fsync.go:156-167`), both of which stop at `stop := filepath.Clean(bucket)` (`<root>/<bucket>`). Neither syncs `<root>`. (`CompleteMultipartUpload` and `CopyObject` share the same boundary.)
- On power loss, `crashfs` drops zero object bytes (`dropped_files=0`, `dropped_bytes=0`) and drops the unsynced `<root>/<bucket>` directory entries (`dropped_dir_ops=28..58`), making every acknowledged object in a newly created bucket unreachable after restart.

## Observed verified results

| Scenario | Description | Seeds | Verdict (`-json`) | Acks | `fault_action_fired_power_cut` | `crashfs` drops | Exit |
| --- | --- | ---: | --- | ---: | --- | --- | ---: |
| `versitygw-probe-b.yaml` | Positive control: pre-existing synced bucket (`<root>/preexisting-bucket` + `<root>` fsynced before warmup) + `PutObject --fsync` | 3 | `3/3 PASS` | 470 | `3/3` | — | `0` |
| `versitygw-probe-a.yaml` | Target hypothesis: `CreateBucket` + `PutObject --fsync` | 5 | `5/5 LOST WRITE` | 788 | `5/5` | `dropped_files=0`, `dropped_bytes=0`, `dropped_dir_ops=28..58` | `1` |

Seed 1 on `versitygw-probe-a.yaml` reproduced `10/10` times with identical verdict (`LOST WRITE`), `acks=156`, and `key k117: acknowledged "v2-6" missing`. Replaying the saved seed-1 failure bundle with `-replay-bundle` exited `0` with an exact verdict match.

## Build

Build an unmodified `versitygw` binary for Linux from a `versity/versitygw` checkout:

```sh
git checkout 52e7ce2816cf19556285f7724872884d0ebee0a4
export VERSITYGW_BIN="$PWD/versitygw"
CGO_ENABLED=0 GOOS=linux GOARCH=arm64 go build -o "$VERSITYGW_BIN" ./cmd/versitygw
```

From the fuss repository root, build the stdlib-only workload client for the same platform:

```sh
CGO_ENABLED=0 GOOS=linux GOARCH=arm64 go build -o examples/versitygw/bin/s3op ./examples/versitygw/s3op
```

`examples/versitygw/scripts/start-versitygw.sh` uses `-target` when that binary is executable, and otherwise `VERSITYGW_BIN`.

## Run

`crashfs` `power_cut` requires Linux, `/dev/fuse`, `fusermount3`, and `curl`. From the fuss repository root, build the local container image from `Dockerfile` (or run `fuss` directly on a Linux host with `/dev/fuse`):

```sh
docker build -t fuss .
```

Run Probe B (positive control — pre-existing synced bucket; expected `3/3 PASS`, exit `0`):

```sh
docker run --rm --device /dev/fuse --cap-add SYS_ADMIN \
  -v "$PWD:/src" -w /src \
  -v "$VERSITYGW_BIN:/usr/local/bin/versitygw:ro" \
  -e VERSITYGW_BIN=/usr/local/bin/versitygw \
  fuss \
  -target /usr/local/bin/versitygw \
  -target-config examples/versitygw/versitygw-probe-b.yaml \
  -seed 1 -n 3 -strict-exit -json
```

Run Probe A (new bucket + `PutObject --fsync`; expected `5/5 LOST WRITE`, exit `1`):

```sh
docker run --rm --device /dev/fuse --cap-add SYS_ADMIN \
  -v "$PWD:/src" -w /src \
  -v "$VERSITYGW_BIN:/usr/local/bin/versitygw:ro" \
  -e VERSITYGW_BIN=/usr/local/bin/versitygw \
  fuss \
  -target /usr/local/bin/versitygw \
  -target-config examples/versitygw/versitygw-probe-a.yaml \
  -seed 1 -n 5 -strict-exit -json \
  -save-failed-bundle /tmp/versitygw-probe-a-failed
```

## Client

`examples/versitygw/s3op` is stdlib-only SigV4 S3 client supporting:

- `put-new` / `get-new`: maps fuss key `k<n>` to bucket `bucket-new-<n>` and object `obj-<n>`, calling `CreateBucket` then `PutObject` (`put-new`) or `HeadBucket` then `GetObject` (`get-new`).
- `init-preexisting`: calls `CreateBucket` on `preexisting-bucket` and `fsync`s both `<data_dir>/preexisting-bucket` and `<data_dir>` once during Probe B readiness.
- `put-preexisting` / `get-preexisting`: writes and reads `preexisting-bucket/obj-<n>`.

Exit `0` with empty stdout on `get-*` signals definitive absence (`404 NoSuchBucket` or `404 NoSuchKey`). Exit `120` (or `FUSS_INFO_EXIT_CODE`) marks an uncertain mutating request.

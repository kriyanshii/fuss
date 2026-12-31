# VaultS3

One-node [VaultS3](https://github.com/Kodiqa-Solutions/VaultS3) crashfs `power_cut`. Tested commit `1794fa5c`. Upstream report: <https://github.com/Kodiqa-Solutions/VaultS3/issues/66>. Not run in CI. Leave the VaultS3 binary unmodified.

`docs/UPGRADING.md` at that commit says a write acknowledged with HTTP 200 survives a power loss, because the object file is fsynced and its directory is fsynced after the rename. On `1794fa5c` the acknowledged nested object is missing after the cut. Fuss's `-json` verdict is `LOST WRITE`, and these scenarios have no `known_bugs` entry, so the process exits 1.

## What is not synced

`syncDir` in `internal/storage/filesystem.go` fsyncs a directory. `writeFileAtomic` calls it only on the leaf directory after the rename.

- `NewServer` in `internal/server/server.go` creates `metadata_dir` with `MkdirAll`. `NewStore` in `internal/metadata/store.go` then `bolt.Open`s `vaults3.db`. Neither syncs the directory that holds the new database file.
- `NewFileSystem`, `CreateBucketDir`, and `PutObject` in `internal/storage/filesystem.go` create the bucket and the `dir1/dir2` parents with `MkdirAll`.

Seed 1 on `1794fa5c`, `dropped_bytes=0` on every cut:

| Scenario | On crashfs | `dropped_dir_ops` | After restart |
| --- | --- | --- | --- |
| `vaults3-powercut.yaml` | `data_dir` and `metadata_dir` | 47 | The pre-cut keys are gone from BoltDB and from the data tree. |
| `vaults3-ab-meta.yaml` | `metadata_dir` only | 2 | Search index `objects=0`, a new console signing key, object files still on the normal disk. |
| `vaults3-ab-data.yaml` | `data_dir` only | 45 | Search index `objects=11`, signing key kept, GET 404 `NoSuchKey` (`object metadata/data desync`). |

2 + 45 = 47.

## Build

`internal/dashboard` embeds `dist/`. A one-file stub is enough. It is not on the S3 path. From a VaultS3 checkout:

```sh
git checkout 1794fa5c
mkdir -p internal/dashboard/dist
printf '%s\n' '<!doctype html><title>vaults3</title>' > internal/dashboard/dist/index.html
export VAULTS3_BIN="$PWD/vaults3"
CGO_ENABLED=0 GOOS=linux GOARCH=arm64 go build -o "$VAULTS3_BIN" ./cmd/vaults3
```

From the fuss repository root, build the workload client for the same platform. It is stdlib only.

```sh
CGO_ENABLED=0 GOOS=linux GOARCH=arm64 go build -o examples/vaults3/bin/s3op ./examples/vaults3/s3op
```

`examples/vaults3/start.sh` uses `-target` when that binary is executable, and otherwise `VAULTS3_BIN`. If neither is an executable it exits 1 and prints this build command.

## Run

`crashfs` `power_cut` needs Linux, `/dev/fuse`, and `fusermount3`. The published image is `ghcr.io/kriyanshii/fuss:v1.2.0`. Run from the fuss repository root so the scenario paths resolve. The image entrypoint is `fuss`. `curl` in the ready probe is in the image.

```sh
for scenario in vaults3-powercut vaults3-ab-meta vaults3-ab-data; do
  docker run --rm --device /dev/fuse --cap-add SYS_ADMIN \
    -v "$PWD:/work" -w /work \
    -v "$VAULTS3_BIN:/work/vaults3:ro" \
    -e VAULTS3_BIN=/work/vaults3 \
    ghcr.io/kriyanshii/fuss:v1.2.0 \
    -target /work/vaults3 \
    -target-config "examples/vaults3/${scenario}.yaml" \
    -seed 1 -n 1 -strict-exit -json
done
```

Each unpatched run exits 1. `-json` prints `"verdict":"LOST WRITE"`.

The static admin pair in the scenario is `vaults3-admin` / `fuss-vaults3-secret-key`. `VAULTS3_MIN_FREE_MB=0` is the documented switch that disables the free-space reserve, so a crashfs `statfs` of 0 does not turn every put into HTTP 507.

## Client

`examples/vaults3/s3op` maps fuss key `k<n>` to bucket `b-<n>` and object `dir1/dir2/dir3/k-<n>`. Exit 0 is an HTTP 200 (CreateBucket may be 409 `BucketAlreadyExists`). A get that exits 0 with empty stdout is a definitive absence. Exit 120, or `FUSS_INFO_EXIT_CODE`, is an uncertain mutating call and is not a failed write.

## Native `s3_kv`

[`vaults3-s3kv.yaml`](vaults3-s3kv.yaml) is the crashfs `graceful_stop` scenario. [`vaults3-s3kv-0fault.yaml`](vaults3-s3kv-0fault.yaml) is the 0-fault control: `crash_fs: false`, `heal_all` only, `rate: 20`, `key_count: 32`. Both use the in-process `s3_kv` driver. Verdicts below are the Fuss `-json` `verdict` field. Not run in CI.

`docs/HARDENING.md` at tag `v5.0.23` says:

> **Atomic file writes**: PutObject writes to temp file then renames, preventing corruption from concurrent writes

> **Conditional request handling**: `If-Match`/`If-None-Match` ETag checks prevent lost updates (412 Precondition Failed)

macOS arm64, unmodified release binary `vaults3 v5.0.23` (`06b14cb06e71961ad596f33c341e5041a1481a06`), checksum `sha256:ed4c34a31e6e0067e986290b16638e4fa2089b167d765c2c9a631f1d4e61b9ef`, fuss `8d7b96440c634bd000daae4086e99629ce963826`:

```sh
./fuss -target-config examples/vaults3/vaults3-s3kv-0fault.yaml \
  -n=1 -seed=101 -json -target /path/to/vaults3 \
  -save-bundle /tmp/vaults3-s3kv-0fault-seed-101
```

Saved 0-fault seed 101 printed `NONLINEARIZABLE` with `check_reason` `s3_linearizability_violation`. `summary.txt` names key `kk0` (29 definite ops). A later live re-run of the same seed printed `NONLINEARIZABLE` with `acks=1243`. `-replay-bundle ... -repeat 10 -json` printed `outcome=REPRODUCED`, `matched=10`, `diverged=false`, `repro_rate=10/10`, `repro_verdicts={"NONLINEARIZABLE":10}`, `acks=12121`. `fuss shrink` reduced the schedule to the recovery `heal_all` and reproduced 3/3.

On that saved history, `history.jsonl` op 876 is an acknowledged PUT of `kk0` token `c5-s114` with ETag `d6df1343f63cd95ea1a9a93172caf5a4`. Op 948 is an `If-Match` PUT of token `c1-s115` against that ETag and is indeterminate. Sweep GET op 950 returned body token `c1-s115` with ETag `d6df1343f63cd95ea1a9a93172caf5a4`. The encoded 256-byte payload for `c1-s115` has MD5 `992916112536276c2e1ac8a5c9b56b04`.

The same 0-fault YAML on pin `1794fa5c` printed `NONLINEARIZABLE` / `s3_linearizability_violation` on seeds 101, 202, and 303. Faulted [`vaults3-s3kv.yaml`](vaults3-s3kv.yaml) on that pin also printed `NONLINEARIZABLE` on those three seeds.

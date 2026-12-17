# VaultS3

One-node [VaultS3](https://github.com/Kodiqa-Solutions/VaultS3) crashfs `power_cut`. Tested commit `1794fa5c`. Upstream report: <https://github.com/Kodiqa-Solutions/VaultS3/issues/REPLACE_ME>. That issue was not published when this example was added, so the number is still a placeholder. Not run in CI. Leave the VaultS3 binary unmodified.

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

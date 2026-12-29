# RustFS

Unmodified [RustFS](https://github.com/rustfs/rustfs) `1.1.0` (`6fcef9a`). Leave the `rustfs` binary unmodified. Not run in CI.

The crash and disk-error scenarios test `strict` durability from `docs/operations/durability-modes.md` at tag `1.1.0`:

> `strict` (default). Every acknowledged write (PUT, UploadPart, CompleteMultipartUpload, delete markers, metadata updates) is durable on the individual drive before the 200 OK: payload bytes, xl.meta, rollback backups, and the directory entries of the commit renames are all fsynced. A whole-node (or whole-cluster) power failure does not lose acknowledged data. This is the current mainline behavior, unchanged.

The `corrupt_read` scenarios test bitrot protection and `EC:2` reconstruction from `docs/architecture/erasure-coding.md` at tag `1.1.0`:

> The object is reconstructable from **any** `data_blocks` of the `N` shards, and it tolerates the loss of up to `parity_blocks` drives per set.

> Each shard file is self-verifying against silent disk corruption.

> `BitrotReader` reads `[hash][data]` in one pass, recomputes the hash, and returns `InvalidData "bitrot hash mismatch"` on mismatch; the data is handed to the caller **only after** verification passes.

> CRC mismatch is fatal.

> GET authenticates a stripe record against the selected root, then verifies each source shard before decoding or emitting bytes. Reconstructed data is also checked against its expected digest.

The harness sets `RUSTFS_DURABILITY_MODE=strict` and `RUSTFS_NEW_BUCKET_DURABILITY_MODE=strict`. It does not set `RUSTFS_UNSAFE_BYPASS_DISK_CHECK`.

## Layout

- 2-node × 1-drive on `127.0.0.1`. Each node has its own crashfs mount, so the two drives have distinct `st_dev`. Automatic STANDARD parity on a 2-drive set is `EC:1`. Explicit `EC:2` is rejected on a 2-drive set.
- 4-node × 1-drive on `127.0.0.1` with `RUSTFS_STORAGE_CLASS_STANDARD=EC:2`.

A 1-node × 1-drive URL pool is not a valid RustFS layout. These scenarios use documented environment variables only.

## Build

```sh
# Linux arm64 release zip for tag 1.1.0
mkdir -p examples/rustfs/bin
cp /path/to/rustfs examples/rustfs/bin/rustfs
examples/rustfs/scripts/build-worker.sh
```

`examples/rustfs/bin/` is gitignored. `rustfs --version` must print `1.1.0` and `6fcef9a`.

## Workload

`examples/rustfs/worker` is a stdlib `pipe_kv` client. `put` is S3 PUT/overwrite. `get` is S3 GET and checks the object length and SHA-256 of the recorded value. Even keys default to 512-byte inline objects; odd keys default to 256 KiB sharded objects. `RUSTFS_PAYLOAD_SIZE` or `-payload-size` pins every object to one size, including `3145728` (3 MiB).

Fuss judges histories with `porcupine`, `set`, and `check.verify_acks`. Verdicts come from `-json`.

## Scenarios

- [`scenario_rustfs_2node.yaml`](scenario_rustfs_2node.yaml) / [`scenario_rustfs_4node.yaml`](scenario_rustfs_4node.yaml): zero-fault baselines. `heal_all` is present because `pipe_kv` requires an active nemesis and the CLI cannot disable nemesis.
- [`scenario_rustfs_2node_strict.yaml`](scenario_rustfs_2node_strict.yaml): `power_cut` and `disk_error` (`ops: [read, write, fsync]`) on node 0.
- [`scenario_rustfs_4node_read_eio.yaml`](scenario_rustfs_4node_read_eio.yaml): `disk_error` read `EIO` on node 0.
- [`scenario_rustfs_4node_slow_disk.yaml`](scenario_rustfs_4node_slow_disk.yaml): seeded `slow_disk` on node 0 (`latency: 1500ms`, `jitter: 500ms`) plus `power_cut` on node 1.
- [`scenario_rustfs_4node_corrupt_xlmeta.yaml`](scenario_rustfs_4node_corrupt_xlmeta.yaml): `corrupt_read` on node 0 for `**/xl.meta` (`bits: 1`, `probability: 1.0`, `mode: flip`). Default mix: 512 B even keys, 256 KiB odd keys.
- [`scenario_rustfs_4node_corrupt_part.yaml`](scenario_rustfs_4node_corrupt_part.yaml): `corrupt_read` on node 0 for `**/part.*` (`bits: 1`, `probability: 1.0`, `mode: flip`). `RUSTFS_PAYLOAD_SIZE=524288` so every key writes `part.1`.

`crashfs` needs Linux, `/dev/fuse`, and `fusermount3`.

## Limits

- The worker does not issue `DELETE` or `LIST` in this pass.
- Peer RPC and client S3 traffic use the node listen addresses directly. Each node also runs an unsigned `GET /kv/<key>` bridge on `${client_port}` so Fuss `pipe_kv` read-back can recover the recorded value. These scenarios do not set `client_via_proxy`.
- Reading RustFS logs under the trial directory is allowed. The harness does not write into a node's crashfs mount except through the unmodified server.

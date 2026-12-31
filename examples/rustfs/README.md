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

Recorded sweep binary: `rustfs 1.1.0`, git commit `6fcef9a75995e4e97ac5c65b07c06ab853b0b8af`, `linux-aarch64`. Launch flags are the documented environment variables in `scripts/start-node.sh`: `RUSTFS_DURABILITY_MODE=strict`, `RUSTFS_NEW_BUCKET_DURABILITY_MODE=strict`, and on 4-node layouts `RUSTFS_STORAGE_CLASS_STANDARD=EC:2`. The harness does not set `RUSTFS_UNSAFE_BYPASS_DISK_CHECK`.

## Workload

`examples/rustfs/worker` is a stdlib `pipe_kv` client. `put` is S3 PUT/overwrite. `get` is S3 GET and checks the object length and SHA-256 of the recorded value. Even keys default to 512-byte inline objects; odd keys default to 256 KiB sharded objects. `RUSTFS_PAYLOAD_SIZE` or `-payload-size` pins every object to one size, including `3145728` (3 MiB).

Fuss judges histories with `porcupine`, `set`, and `check.verify_acks`. Verdicts come from `-json`.

## Scenarios

- [`scenario_rustfs_2node.yaml`](scenario_rustfs_2node.yaml) / [`scenario_rustfs_4node.yaml`](scenario_rustfs_4node.yaml): zero-fault baselines. `heal_all` is present because `pipe_kv` requires an active nemesis and the CLI cannot disable nemesis.
- [`scenario_rustfs_2node_strict.yaml`](scenario_rustfs_2node_strict.yaml): `power_cut` and `disk_error` (`ops: [read, write, fsync]`) on node 0.
- [`scenario_rustfs_2node_power_cut.yaml`](scenario_rustfs_2node_power_cut.yaml): one `power_cut` on node 0. `interval` equals `duration` so the cut fires on every seed.
- [`scenario_rustfs_4node_read_eio.yaml`](scenario_rustfs_4node_read_eio.yaml): `disk_error` read `EIO` on node 0.
- [`scenario_rustfs_4node_slow_disk.yaml`](scenario_rustfs_4node_slow_disk.yaml): seeded `slow_disk` on node 0 (`latency: 1500ms`, `jitter: 500ms`) plus `power_cut` on node 1.
- [`scenario_rustfs_storage_faults.yaml`](scenario_rustfs_storage_faults.yaml): 4-node `EC:2` write/fsync `disk_error` `EIO` and `slow_disk` on node 0, plus `power_cut` on node 1.
- [`scenario_rustfs_4node_corrupt_xlmeta.yaml`](scenario_rustfs_4node_corrupt_xlmeta.yaml): `corrupt_read` on node 0 for `**/xl.meta` (`bits: 1`, `probability: 1.0`, `mode: flip`). Default mix: 512 B even keys, 256 KiB odd keys.
- [`scenario_rustfs_4node_corrupt_part.yaml`](scenario_rustfs_4node_corrupt_part.yaml): `corrupt_read` on node 0 for `**/part.*` (`bits: 1`, `probability: 1.0`, `mode: flip`). `RUSTFS_PAYLOAD_SIZE=524288` so every key writes `part.1`.

`crashfs` needs Linux, `/dev/fuse`, and `fusermount3`.

## Run

Keep trial directories and `-save-bundle` output on a bind-mounted non-overlay volume. Container overlay `/tmp` can make multi-drive checks fail, and bundle output should stay outside the git worktree:

```sh
mkdir -p /work/tmp/rustfs-trials /work/tmp/rustfs-bundles
export TMPDIR=/work/tmp/rustfs-trials

./fuss -target-config examples/rustfs/scenario_rustfs_2node.yaml -n=1 -seed=1 -json

./fuss -target-config examples/rustfs/scenario_rustfs_2node_power_cut.yaml \
  -n=1 -seed=1 -json \
  -save-bundle /work/tmp/rustfs-bundles/rustfs-2node-power-cut-seed1

./fuss -target-config examples/rustfs/scenario_rustfs_storage_faults.yaml \
  -n=1 -seed=1 -json \
  -save-bundle /work/tmp/rustfs-bundles/rustfs-storage-faults-seed1

./fuss -target-config examples/rustfs/scenario_rustfs_4node_corrupt_part.yaml \
  -n=1 -seed=1 -json \
  -save-bundle /work/tmp/rustfs-bundles/rustfs-4node-corrupt-part-seed1
```

## crashfs scope caveat

Standard unprivileged Linux `/dev/fuse` does not forward process-wide `sync()` or `syncfs()` to `crashfs`. Only explicit per-file `fsync()`/`fdatasync()` and parent-directory `fsync()` reach `crashfs`. See [docs/cli-and-faults.md](../../docs/cli-and-faults.md#crashfs-power-cut-faults).

RustFS `strict` documents that payload bytes, `xl.meta`, rollback backups, and commit-rename directory entries are fsynced before the 200 OK. The recorded `power_cut` trials reported `dropped_files=0` and `dropped_bytes=0`, with non-zero `dropped_dir_ops`. Those directory-op drops are crashfs accounting of unsynced directory operations; they are not classified here as a durability bug because every dedicated `power_cut` seed printed `PASS` with `acks > 0`.

## Observed results

Linux `/dev/fuse` container, unmodified RustFS `1.1.0` (`6fcef9a`), `TMPDIR=/work/tmp/rustfs-trials`. Verdicts are the Fuss `-json` `verdict` field. PASS trials recorded an empty `check_reason` and empty `label`. After every recorded trial, no `fuss-devpin` mounts and no live `rustfs` processes remained.

Zero-fault seed 1: `scenario_rustfs_2node.yaml` printed `PASS` with `acks=96`. `scenario_rustfs_4node.yaml` printed `PASS` with `acks=104`. Direct I/O started; node logs contained no mmap errors.

A later `-n=10 -seed=1` 0-fault control did not stay clean. `scenario_rustfs_2node.yaml` printed `PASS` 7/10 and `UNAVAILABLE` 3/10 (`acks` 908). `scenario_rustfs_4node.yaml` printed `PASS` 6/10 and `UNAVAILABLE` 4/10 (`acks` 991). In both controls `porcupine` and `set` passed on every seed; the failing property was `eventually_available`. A saved 4-node seed-2 0-fault bundle (`acks=100`) recorded quiet-window `cas mismatch` failures and one `cas` `host op_timeout`. `eventually_available` `n: 5` counts consecutive `StatusOK` ops, so a CAS mismatch resets the quiet streak even when reads and writes succeed.

### Power cut

Existing mixed [`scenario_rustfs_2node_strict.yaml`](scenario_rustfs_2node_strict.yaml) seeds 1-3 all printed `verdict: PASS` with `acks=155`. The random two-slot schedule did not fire every listed fault on every seed:

| Seed | Verdict | acks | `power_cut` | `disk_error` fired / I/O hits | `sometimes` |
| --- | --- | --- | --- | --- | --- |
| 1 | `PASS` | 155 | 0 | 2 / 144, 125 | `UNMET_SOMETIMES` `power_cut` |
| 2 | `PASS` | 155 | 2 (`dropped_dir_ops=226`, then `235`) | 0 | `UNMET_SOMETIMES` `disk_error` |
| 3 | `PASS` | 155 | 1 (`dropped_dir_ops=409`) | 1 / 155 | met |

Those `UNMET_SOMETIMES` seeds are unverified for the missing fault. Dedicated [`scenario_rustfs_2node_power_cut.yaml`](scenario_rustfs_2node_power_cut.yaml):

| Seed | Verdict | acks | `power_cut` |
| --- | --- | --- | --- |
| 1 | `PASS` | 176 | 1 (`dropped_files=0`, `dropped_bytes=0`, `dropped_dir_ops=225`) |
| 2 | `PASS` | 162 | 1 (`dropped_files=0`, `dropped_bytes=0`, `dropped_dir_ops=232`) |
| 3 | `PASS` | 168 | 1 (`dropped_files=0`, `dropped_bytes=0`, `dropped_dir_ops=224`) |

### Storage faults

[`scenario_rustfs_storage_faults.yaml`](scenario_rustfs_storage_faults.yaml) seeds 1-3:

| Seed | Verdict | `check_reason` | acks | `disk_error` fired / I/O hits | `slow_disk` fired / I/O hits | `power_cut` |
| --- | --- | --- | --- | --- | --- | --- |
| 1 | `PASS` | | 379 | 4 / 59, 65, 64, 43 | 6 / 72, 120, 94, 49, 90, 54 | 2 (`dropped_dir_ops=374`, then `459`) |
| 2 | `UNAVAILABLE` | `eventually_available` | 371 | 8 / 50, 59, 40, 54, 52, 44, 57, 51 | 3 / 53, 68, 61 | 1 (`dropped_dir_ops=266`) |
| 3 | `PASS` | | 376 | 8 / 47, 51, 59, 43, 56, 35, 43, 41 | 2 / 88, 74 | 2 (`dropped_dir_ops=248`, then `153`) |

Every seed fired all three faults with non-zero I/O hits and `acks > 0`. Seed 2 `porcupine` and `set` passed.

Triage of storage seed 2:

- `fuss explain` on `/work/tmp/rustfs-bundles/rustfs-storage-faults-seed2`: after repeated `disk_error` / `slow_disk` on node 0 and one `power_cut` on node 1, `eventually_available` failed. History ended with successful `verify_acks` gets. One workload `cas` recorded `host op_timeout` at 62.14s.
- `-replay-bundle ... -repeat 10 -json` printed `outcome=NOT_REPRODUCED`, `matched=0`, `passed=10`, `diverged=false`, `repro_rate=0/10`, `repro_verdicts={"PASS":10}`, `acks=3704`. Full tuple expected `UNAVAILABLE` / `eventually_available` / empty label.
- 10-run 0-fault control of `scenario_rustfs_4node.yaml` printed `PASS` 6/10, not 10/10.
- The finding is below the `RULEBOOK.md` Tier 2 bar (`NOT_REPRODUCED`, and the 0-fault control is not 10/10). `fuss shrink` was not run.

### `corrupt_read` (`crash_fs_io_mode: direct`)

Direct I/O is compatible with this RustFS binary: every existing scenario already sets `crash_fs_io_mode: direct`, nodes became ready, and `corrupt_read` hits were non-zero. `**/part.*` uses 512 KiB objects so payloads land in `part.1` rather than inline metadata. Existing [`scenario_rustfs_4node_corrupt_xlmeta.yaml`](scenario_rustfs_4node_corrupt_xlmeta.yaml) and [`scenario_rustfs_4node_corrupt_part.yaml`](scenario_rustfs_4node_corrupt_part.yaml) were reused; no extra `scenario_rustfs_corrupt_read.yaml` was added.

| Scenario | Seed | Verdict | acks | `corrupt_read` fired / hits |
| --- | --- | --- | --- | --- |
| `corrupt_xlmeta` | 1 | `PASS` | 191 | 2 / 302, 146 |
| `corrupt_xlmeta` | 2 | `PASS` | 177 | 2 / 270, 134 |
| `corrupt_xlmeta` | 3 | `PASS` | 180 | 2 / 324, 281 |
| `corrupt_part` | 1 | `PASS` | 191 | 2 / 212, 136 |
| `corrupt_part` | 2 | `PASS` | 176 | 2 / 259, 199 |
| `corrupt_part` | 3 | `PASS` | 179 | 2 / 224, 199 |

GET checks the SHA-256 of the recorded value, so a `PASS` means the client did not observe a corrupted payload. Node stdout logs captured by the harness did not contain `bitrot` or `hash mismatch` lines; those files only recorded process start. Detection versus silent reconstruction is therefore not decided from those logs.

## Native `s3_kv`

[`rustfs-s3kv.yaml`](rustfs-s3kv.yaml) is the 2-node 0-fault control: `crash_fs: false`, `heal_all` only, `rate: 20`, `key_count: 32`. Targets are the RustFS S3 listen ports. Verdicts below are the Fuss `-json` `verdict` field. Not run in CI.

Linux arm64 container, unmodified RustFS `1.1.0`, checksum `sha256:2ecfd96c0b1e5394f9f0843342277ef4b7b4997260660055c0366ed6c8c0065f`, fuss `8d7b96440c634bd000daae4086e99629ce963826`:

| Seed | Verdict | `check_reason` | acks |
| --- | --- | --- | --- |
| 101 | `FAIL` | `s3_list_phantom_key` | 1336 |
| 202 | `PASS` | | 2227 |
| 303 | `PASS` | | 2211 |

Seed 101 `summary.txt` says ListObjectsV2 op 630 returned key `kk30/` with no write invoked before return. `-replay-bundle ... -repeat 10 -json` printed `outcome=NOT_REPRODUCED`, `matched=0`, `passed=10`, `diverged=false`, `repro_rate=0/10`, `repro_verdicts={"PASS":10}`, `acks=21647`. The finding is below the `RULEBOOK.md` filing bar.

An earlier 0-fault sweep on a dirty pre-commit tree printed `PASS` on seeds 101, 202, and 303. A crashfs `graceful_stop` sweep on that same dirty tree printed `PASS` on seeds 101 and 303 and `FAIL` / `s3_list_phantom_key` on seed 202 (`kk0/`); that seed 202 replay was also `NOT_REPRODUCED`.

## Limits

- The worker does not issue `DELETE` or `LIST` in this pass.
- Peer RPC and client S3 traffic use the node listen addresses directly. Each node also runs an unsigned `GET /kv/<key>` bridge on `${client_port}` so Fuss `pipe_kv` read-back can recover the recorded value. These scenarios do not set `client_via_proxy`.
- Reading RustFS logs under the trial directory is allowed. The harness does not write into a node's crashfs mount except through the unmodified server.

# Garage

Unmodified [Garage](https://garagehq.deuxfleurs.fr/) `v2.6.0`. Leave the `garage` binary unmodified. Not run in CI.

The promise under test is the combination of these configuration-reference statements ([Configuration file format](https://garagehq.deuxfleurs.fr/documentation/reference-manual/configuration/), Garage `v2.6.0`):

> `3`: data stored on Garage will be stored on three different nodes, if possible each in a different zones. Garage tolerates two node failure, or several node failures but in no more than two zones (in a deployment with at least three zones), before losing data. As long as only a single node fails, or node failures are only in a single zone, reading and writing data to Garage can continue normally.

> `consistent`: The default setting. This is what the paragraph above describes. The read and write quorum will be determined so that read-after-write consistency is guaranteed.

For `replication_factor = 3` and `consistency_mode = "consistent"`, the same page lists write quorum 2, read quorum 2, and read-after-write consistency yes.

> `metadata_fsync`: Whether to enable synchronous mode for the database engine or not. This is disabled (`false`) by default.
>
> This reduces the risk of metadata corruption in case of power failures, at the cost of a significant drop in write performance, as Garage will have to pause to sync data to disk much more often (several times for API calls such as PutObject).

> `data_fsync`: Whether to `fsync` data blocks and their containing directory after they are saved to disk. This is disabled (`false`) by default.
>
> This might reduce the risk that a data block is lost in rare situations such as simultaneous node losing power, at the cost of a moderate drop in write performance.

The harness sets `replication_factor = 3`, `consistency_mode = "consistent"`, `metadata_fsync = true`, and `data_fsync = true`.

## Build

```sh
# Official static Linux musl binary for v2.6.0, matching the container architecture.
mkdir -p examples/garage/bin
# linux/arm64:
curl -fsSL -o examples/garage/bin/garage \
  https://garagehq.deuxfleurs.fr/_releases/v2.6.0/aarch64-unknown-linux-musl/garage
# linux/amd64:
# curl -fsSL -o examples/garage/bin/garage \
#   https://garagehq.deuxfleurs.fr/_releases/v2.6.0/x86_64-unknown-linux-musl/garage
chmod +x examples/garage/bin/garage
examples/garage/scripts/build-worker.sh
```

`examples/garage/bin/` is gitignored. `garage --version` must print `v2.6.0`.

## Layout

3-node cluster on `127.0.0.1`. Each node has unique `rpc_bind_addr`, `rpc_public_addr`, `[s3_api].api_bind_addr`, and `[admin].api_bind_addr`, and a shared 32-byte hex `rpc_secret`. `[s3_api].s3_region` is `garage`.

Config files and S3 credentials stay in the trial directory outside the mount. The harness sets `db_engine = "sqlite"`.

Linux FUSE `FOPEN_DIRECT_IO` (`crash_fs_io_mode: direct`) cannot serve `MAP_SHARED`. LMDB failed to open with `Cannot open LMDB database: No such device (os error 19)`. SQLite always uses WAL, whose `-shm` file is also mapped, and failed with `Sqlite: timed out waiting for connection: disk I/O error`. The harness therefore uses a split layout:

- Baseline and Suite 3 keep both `metadata_dir` (`${data_dir}/meta`) and `data_dir` (`${data_dir}/data`) on the crashfs mount with `crash_fs_io_mode: write_through`.
- Suites 1 and 2 keep `crash_fs_io_mode: direct`, mount only `data_dir` on crashfs, and place `metadata_dir` on a regular per-node directory `${dir}/garage-meta-${i}` outside the FUSE mount. That lets SQLite mmap succeed while FUSE intercepts `data_dir` reads.

The setup script connects all three nodes, assigns zones `z0`, `z1`, and `z2` with `-c 1G`, applies layout version 1, creates bucket `test` and an S3 key, grants `--read --write`, and waits for `[admin]` `GET /health` to return `200`. After that health check it recursively `fsync`s each node's `metadata_dir` and `data_dir` and `fsync`s each parent directory, because crashfs keeps a write unsynced until FUSE `fsync` and `fsyncdir`.

## Workload

`examples/garage/worker` is a stdlib `pipe_kv` client. `put` is S3 PUT/overwrite of a 4096-byte object, above Garage `v2.6.0`'s 3072-byte `INLINE_THRESHOLD`, so each PUT writes a content-addressed `.zst` block under `data_dir`. `get` is S3 GET and checks the object length and SHA-256 of the recorded value. Each op uses the node endpoint Fuss passes for that op. The worker does not retry another node on 5xx.

Fuss judges histories with `porcupine` and `check.verify_acks`. Verdicts come from `-json`.

## Scenarios

- [`scenario_garage_3node.yaml`](scenario_garage_3node.yaml): zero-fault baseline, `write_through`. `heal_all` is present because `pipe_kv` requires an active nemesis and the CLI cannot disable nemesis.
- [`scenario_garage_3node_read_eio.yaml`](scenario_garage_3node_read_eio.yaml): `direct` I/O, `disk_error` read `EIO` on node 0, `glob: "*/*/*.zst"`. crashfs `disk_error` matching uses `path.Match`, which does not treat `**` as a recursive wildcard, so this glob matches Garage's two-level hex block paths.
- [`scenario_garage_3node_corrupt_read.yaml`](scenario_garage_3node_corrupt_read.yaml): `direct` I/O, `corrupt_read` (`bits: 1`, `mode: flip`, `glob: "**/*.zst"`) on node 0.
- [`scenario_garage_3node_slow_disk_power_cut.yaml`](scenario_garage_3node_slow_disk_power_cut.yaml): `write_through`, `slow_disk` on node 0 (`latency: 1500ms`, `jitter: 500ms`, `ops: [write, fsync]`) plus `power_cut` on node 1.

`crashfs` needs Linux, `/dev/fuse`, and `fusermount3`.

## Limits

- The worker does not issue `DELETE` or `LIST` in this pass.
- Peer RPC and client S3 traffic use the node listen addresses directly. Each node also runs an unsigned `GET /kv/<key>` bridge on `${client_port}` so Fuss `pipe_kv` read-back can recover the recorded value. These scenarios do not set `client_via_proxy`.
- Reading Garage logs under the trial directory is allowed. Diagnosis also lists files under each node's `metadata_dir` on the crashfs mount and on the crashfs backing directory. The harness does not write into a node's crashfs mount except through the unmodified server and the bootstrap `fsync` of `metadata_dir` and `data_dir`.
- Bootstrap `fsync` uses `python3` from the Linux runner image.
- Suites 1 and 2 do not place metadata on crashfs, so those runs do not test metadata durability under `power_cut`.
- Suite 3 uses `write_through`, so a `power_cut` rolls back unsynced metadata and data on the same mount. SQLite is the engine under test.
- Garage documents that LMDB is prone to database corruption after an unclean shutdown. This harness uses SQLite because LMDB cannot open under `direct` I/O.

# Silo

Unmodified [pgsty/silo](https://github.com/pgsty/silo) `RELEASE.2026-12-26T00-00-00Z` (`a5b4d63c3efe730caec33d0293b0bcc2d9197385`). Leave the `silo` binary unmodified. Not run in CI.

The promise under test is strict read-after-write and list-after-write: `docs/distributed/README.md:25`. The workload writes even keys as 512-byte inline objects and odd keys as 512 KiB sharded objects. Convergence requires `GET` and `LIST` of every `StatusOK` write.

## Build

```sh
# Linux arm64 release tarball for RELEASE.2026-12-26T00-00-00Z
mkdir -p examples/silo/bin
cp /path/to/silo examples/silo/bin/silo
examples/silo/scripts/build-worker.sh
```

## Run

4-drive Silo fails with `drive not found` when the trial directory sits on container overlay `/tmp`. Put `TMPDIR` on a non-overlay mount such as `/work/tmp`. Keep trial dirs and `-save-bundle` output outside the git worktree:

```sh
mkdir -p /work/tmp/silo-trials /work/tmp/silo-bundles
export TMPDIR=/work/tmp/silo-trials

./fuss -target-config examples/silo/scenario_silo.yaml -n=1 -seed=1 -json

./fuss -target-config examples/silo/scenario_silo_storage_faults.yaml \
  -n=1 -seed=1 -json \
  -save-bundle /work/tmp/silo-bundles/silo-storage-faults-seed1

./fuss -target-config examples/silo/scenario_silo_client_process.yaml \
  -n=1 -seed=1 -json \
  -save-bundle /work/tmp/silo-bundles/silo-client-process-seed1
```

`scenario_silo_storage_faults.yaml` injects crashfs `disk_error`, `slow_disk`, and `power_cut`. `scenario_silo_client_process.yaml` injects `isolate_client`, `kill_node`, and `pause_node`. That client scenario omits the worker `-endpoint` so `siloworker` sends S3 writes and reads through Fuss's client proxy. The bridge reverse-proxies S3 and still serves unsigned `GET /kv` for `verify_acks`. Both storage and client scenarios require Linux `/dev/fuse` for the storage suite and are not run in CI.

## Observed results

Zero-fault `scenario_silo.yaml` seed 1 prints `verdict: PASS`. Convergence `GET` and `LIST` return both inline and sharded objects. A 10-run seed-1 0-fault control of that scenario printed `PASS` 10/10 with `acks` 92 or 93.

Default `MINIO_FS_OSYNC=off` loses acknowledged writes on crashfs `power_cut`. `osMkdirAll` and `renameAll` omit parent-directory `fsync`. Fresh-pool seed 1 with `check.verify_acks: true` printed `NONLINEARIZABLE` and replayed 10/10. Shrink kept one `power_cut` with `dropped_files=4`, `dropped_bytes=16384`, and `dropped_dir_ops=724`. `fuss explain` on the shrunk bundle showed acknowledged `k0`/`v2-5` missing after the cut: a confirmed get returned `""` even though `v2-5` had already been acknowledged.

A seed-1 control with `torn_writes: false` still printed `NONLINEARIZABLE`. The set checker reported `key k0: acknowledged "v2-5" missing`, and the crash point again reported `dropped_dir_ops=724` with no torn-write counters.

## crashfs scope caveat

Standard unprivileged Linux `/dev/fuse` does not forward process-wide `sync()` or `syncfs()` calls to `crashfs`. Only explicit per-file `fsync()`/`fdatasync()` and parent-directory `fsync()` reach `crashfs`. See [docs/cli-and-faults.md](../../docs/cli-and-faults.md#crashfs-power-cut-faults) (the `FUSE_SYNCFS` note).

`MINIO_FS_OSYNC=on` calls `syscall.Sync()`. Running Silo with `MINIO_FS_OSYNC=on` cannot prove or disprove durability under `crashfs`. Do not cite `MINIO_FS_OSYNC=on` runs as crashfs durability evidence.

### Storage faults

Linux `/dev/fuse` seeds 1–3 of `scenario_silo_storage_faults.yaml`, judged from Fuss `-json`:

| Seed | Verdict | acks | `disk_error` fired / I/O hits | `slow_disk` fired / I/O hits | `power_cut` |
| --- | --- | --- | --- | --- | --- |
| 1 | `NONLINEARIZABLE` | 191 | 4 / 52, 52, 44, 0 | 6 / 0, 0, 0, 12, 0, 0 | 2 (`dropped_dir_ops=2080`, then `120`) |
| 2 | `NONLINEARIZABLE` | 188 | 8 / 24, 52, 0, 0, 0, 0, 0, 4 | 3 / 112, 12, 0 | 1 (`dropped_dir_ops=1704`) |
| 3 | `NONLINEARIZABLE` | 169 | 8 / 44, 0, 0, 0, 0, 4, 3, 0 | 2 / 184, 0 | 2 (`dropped_dir_ops=1688`, then `116`) |

Every seed fired all three faults with at least one non-zero I/O-hit window. Seed 1 first illegal op: after `power_cut` at 18.07s, a confirmed get on `k3` returned `""` even though `v23-26` had already been acknowledged. Seed 2 first illegal get on `k0` returned empty after acknowledged `v17-30`. Seed 3 first illegal get on `k2` returned empty after acknowledged `v9-26`.

Triage of storage seed 1:

- `-replay-bundle ... -repeat 10 -json` printed `repro_hits=10`, `repro_attempts=10`, `repro_rate=10/10`, `repro_verdicts={"NONLINEARIZABLE":10}`, `acks=1910`.
- 10-run 0-fault control of `scenario_silo.yaml` seed 1 printed `PASS` 10/10.
- `fuss shrink` reduced 12 faults to 1 `power_cut` in 11 trials and printed `reproduced 3/3`. The kept cut reported `dropped_files=4`, `dropped_bytes=16384`, `dropped_dir_ops=6668`, `removed_inodes=2828`.
- `fuss explain` on the original bundle: after `power_cut` at 18.07s, a confirmed get on `k3` returned `""` even though `v23-26` had already been acknowledged at 13.26s.
- `fuss explain` on the shrunk bundle: after `power_cut` at 46.07s, a confirmed get on `k3` returned `""` even though `v2-90` had already been acknowledged at 45.50s. Shrunk `triage.json` recorded `repro_hits=3`, `repro_attempts=3`, `repro_rate=3/3`.

### Client and process faults

Linux seeds 1–3 of `scenario_silo_client_process.yaml`, judged from Fuss `-json`. History targets were the client proxy addresses `127.0.0.1:29478`, `127.0.0.1:20448`, and `127.0.0.1:28703`.

| Seed | Verdict | acks | `isolate_client` | `kill_node` | `pause_node` | isolate-window ops / ok / write_ok | write_ok before first isolate / after final heal |
| --- | --- | --- | --- | --- | --- | --- | --- |
| 1 | `PASS` | 192 | 2 | 5 | 3 | 186 / 0 / 0 | 31 / 42 |
| 2 | `PASS` | 127 | 4 | 3 | 5 | 325 / 1 / 1 | 21 / 37 |
| 3 | `PASS` | 170 | 4 | 3 | 4 | 154 / 0 / 0 | 19 / 43 |

`isolate_client` stayed active until `heal_all`. Seeds 1 and 3 recorded zero successful ops during those windows. Seed 2 recorded one successful `put k1=v93-98` whose `call_ns` was 0.285 ms before the final `heal_all`. Writes succeeded before the first isolate and after recovery on every seed (`acks > 0`).

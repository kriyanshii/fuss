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

## Observed results

Zero-fault `scenario_silo.yaml` seed 1 prints `verdict: PASS`. Convergence `GET` and `LIST` return both inline and sharded objects.

Default `MINIO_FS_OSYNC=off` loses acknowledged writes on crashfs `power_cut`. `osMkdirAll` and `renameAll` omit parent-directory `fsync`. Fresh-pool seed 1 with `check.verify_acks: true` printed `NONLINEARIZABLE` and replayed 10/10. Shrink kept one `power_cut` with `dropped_files=4`, `dropped_bytes=16384`, and `dropped_dir_ops=724`. `fuss explain` on the shrunk bundle showed acknowledged `k0`/`v2-5` missing after the cut: a confirmed get returned `""` even though `v2-5` had already been acknowledged.

A seed-1 control with `torn_writes: false` still printed `NONLINEARIZABLE`. The set checker reported `key k0: acknowledged "v2-5" missing`, and the crash point again reported `dropped_dir_ops=724` with no torn-write counters.

## crashfs scope caveat

Standard unprivileged Linux `/dev/fuse` does not forward process-wide `sync()` or `syncfs()` calls to `crashfs`. Only explicit per-file `fsync()`/`fdatasync()` and parent-directory `fsync()` reach `crashfs`. See [docs/cli-and-faults.md](../../docs/cli-and-faults.md#crashfs-power-cut-faults) (the `FUSE_SYNCFS` note).

`MINIO_FS_OSYNC=on` calls `syscall.Sync()`. Running Silo with `MINIO_FS_OSYNC=on` cannot prove or disprove durability under `crashfs`. Do not cite `MINIO_FS_OSYNC=on` runs as crashfs durability evidence.

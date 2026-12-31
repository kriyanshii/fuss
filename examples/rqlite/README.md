# rqlite scenarios

For Fuss v1.0.0 and rqlited v10.10.0, see the [native incremental WAL snapshot scenarios](#native-incremental-wal-snapshot-scenarios). For Fuss v1.1.0 cached write-through `crash_fs` power-cut testing (including `bbolt` and SQLite WAL `MAP_SHARED` `mmap`), see the [crash_fs power_cut scenarios](#crash_fs-power_cut-scenarios-fuss-v110).

## v0 isolate

Three-node rqlite cluster exercised through Fuss userspace proxies. Pin
**rqlited v10.7.4** (the patch release before v10.7.5) on `PATH`, then:

```sh
# build or install rqlited v10.7.4 so `rqlited -version` prints v10.7.4
go build -o fuss .
./fuss -target-config=examples/rqlite/rqlite.yaml -n=10 -seed=1 -json
```

CI does not install or run rqlite; this example is local-only.

## Promises (write the verdict first)

| Fact | Pin | Source |
| --- | --- | --- |
| Version | **v10.7.4** | [Release v10.7.4](https://github.com/rqlite/rqlite/releases/tag/v10.7.4) |
| Peer / advertise flags | `-raft-addr` (real listen), `-raft-adv-addr` (what peers dial), `-http-addr` (client API, direct) | [Configuring rqlite](https://rqlite.io/docs/guides/config/) |
| Write ack | Non-queued `POST /db/execute` is accepted only after a **Raft majority commit** (do not use `?queue`) | [FAQ](https://rqlite.io/docs/faq/) · [Queued Writes](https://rqlite.io/docs/api/queued-writes/) |
| Read level | **`level=strong`** for the post-isolate check (default is `weak`) | [Read Consistency](https://rqlite.io/docs/api/read-consistency/) |
| Election defaults | Heartbeat **1s**, election **1s**, commit **50ms**; leader lease flag `0s` → Raft default **500ms**. Scenario waits up to **10s** for a new leader. | [flags.toml @ v10.7.4](https://github.com/rqlite/rqlite/blob/v10.7.4/cmd/rqlited/flags.toml) · [hashicorp/raft DefaultConfig](https://github.com/hashicorp/raft/blob/v1.8.0/config.go) |
| Expected verdict | **PASS** when node 0 was leader, the execute body acknowledged the row, and a `strong` read on the new leader returns it after the cut. A failed or unparseable read is **UNKNOWN**. A successful read with no row is **LOST WRITE**. | Derived from the sources above |

**v0 limits:** rqlite advertises one Raft address per node. `per_node_owned`
still uses that one inbound proxy per node, and tags each accepted connection
with the source process. `direction: both` cuts connections where node 0 is
the source or the destination and leaves 1↔2 up, so the leader’s outbound
heartbeats stop without `fault.pause`. See
[Configuring rqlite](https://rqlite.io/docs/guides/config/) (`-raft-adv-addr`)
and Fuss `topology.proxy_mode` / `fault.isolate.direction` in
`skills/fuss/CONFIG.md`.

## Scenario

1. Node 0 bootstraps; nodes 1 and 2 `-join` its Raft/mux address
   (`host:port` of node 0’s proxy, not an `http://` URL). Fuss assigns
   `${addr_raft}` and `${addr_http}` per node. Raft is the proxied listener.
   HTTP is direct. The scenario does not pick those ports itself.
2. Wait until node 0’s `/status` reports `Leader`. If it does not, the
   verdict is `UNKNOWN reason=leader_not_node_0` and nothing is acknowledged.
3. Create a table and `POST` one row to node 0 **without** `?queue`. HTTP 200
   is not enough: the JSON body must be a `results` entry with no `error`,
   and the insert must report `rows_affected` of at least 1. Only then is
   the write acknowledged.
4. Isolate `node_0` with `direction: both`. No pause. The driver waits for
   `${dir}/isolate_applied.json` (`trigger_fired` true, `links_cut` > 0,
   `target` `node_0`) before it reads. If that file does not appear, the
   verdict is `UNKNOWN reason=cut_not_applied`.
5. Poll `/status` on nodes 1 and 2 for up to 10s until one reports
   `store.raft.state == Leader`.
6. `GET /db/query?level=strong` for that row from the new leader.

A query is a verdict only when it returns HTTP 200 and a `results` entry
with `columns` or `values` and no `error`. Row present →
`PASS read_from=node_1|node_2 raft_state=Leader after_cut=yes`. Row absent →
`LOST WRITE read_from=... raft_state=Leader after_cut=yes value_missing=yes`.
Timeout (`http` code `000`) → `UNKNOWN reason=read_timeout`. Any other HTTP
status → `UNKNOWN reason=read_failed`. A statement `error` →
`UNKNOWN reason=read_error`. Unparseable JSON → `UNKNOWN reason=read_malformed`.
Check rules require the full PASS or LOST WRITE line. Trial JSON
`evidence.check.out` carries that line. The line is written to
`${home}/result.txt` (`${dir}/home/result.txt`). A control plants the same
path: `examples/rqlite/fixture-lost/result.txt` is a LOST WRITE line and must
be judged `LOST WRITE`. A control with no planted file must be judged
`UNKNOWN` with `reason=result_absent`. Fuss runs those controls before any
seed.

## http_kv

`rqlite-http.yaml` uses `http_kv` against `POST /db/execute?redirect` and `GET /db/query?level=strong`. The value is `results.0.values.0.0`. The nemesis is a reset isolate of node 2 or a kill of node 1, two draws. Seed 1 on this machine, rqlited v10.7.4, drew `kill_node` twice. Fuss `-json` verdict was `PASS`. `fault_during_inflight` hits were 1. Bundle: `notes/runs/rqlite-http-seed1`.

```sh
./fuss -target-config=examples/rqlite/rqlite-http.yaml -n=1 -seed=1 -json
```

Save the run and replay it with the same bundle format as repkv:

```sh
./fuss -target-config=examples/rqlite/rqlite.yaml -seed=1 -n=1 -save-bundle=/tmp/rqlite-bundle
./examples/rqlite/replay.sh /tmp/rqlite-bundle
```

## Stress soak

`rqlite-stress.yaml` is the same rqlited v10.7.4 binary and `http_kv` calls, with a nemesis that draws blackhole `isolate_node`, a degraded isolate, `partition_halves`, `pause_node`, and `kill_node`. Fifty seeds from seed 1:

```sh
./fuss -target-config=examples/rqlite/rqlite-stress.yaml -n=50 -seed=1 -json
```

49 `PASS`, seed 9 `UNAVAILABLE`. Summary `acks` 18531. `porcupine` 50/50, `set` 50/50, `eventually_available` 49/50. `fault_during_inflight` 50/50, `isolate_node` 49/50, `pause_node` 43/50, `kill_node` 40/50.

## v10.8.1 nemesis

`rqlite-partition.yaml` pins **rqlited v10.8.1**. It does not change the v10.7.4 files above. `start-node.sh` listens on the real Raft and HTTP ports, advertises the peer proxy and the client proxy, and passes `${data_dir}` itself as the store directory. Every node uses `-bootstrap-expect 3` and `-join` of all three Raft proxy addresses, including its own. v10.8.1 counts those notifies toward the bootstrap, and the count includes the node itself. An `http://` join address is rejected. A node started with no `-join` bootstraps itself as a one-node cluster. A restart of a node that already has a store opens that store; `-bootstrap-expect` applies only to an empty store.

`isolate_node` uses `mode: reset` and `target: random`. It cuts Raft peer links. Client HTTP stays on `${client_addrs}`, including the isolated node, so a `?level=strong` read can still reach an old leader. The fault window is 30s at a 6s interval after a 6s warmup, then a 6s quiet period. `heal_all` is the other weighted action, so a cut lasts until a later heal or the end of the window.

This partition scenario uses a normal filesystem. For simulated power-cut durability testing on `rqlite` (`bbolt` `raft.db` and SQLite WAL `-shm` via cached write-through `crashfs` with `MAP_SHARED` `mmap` support), see [crash_fs power_cut scenarios](#crash_fs-power_cut-scenarios-fuss-v110) and [internal/crashfs/README.md](../../internal/crashfs/README.md).

`kv-op.sh` POSTs parameterized JSON. A 301, 302, 307, or 308 is followed with the same POST body. Put is `ok` only on HTTP 200 with no `error` and no `results[0].error`. A first-hop connection refusal exits non-zero. An ambiguous put sleeps until the 3s workload timeout and is recorded as `info`. Get prints `results[0].values[0][0]`. HTTP 200 with no error and no row prints nothing. Any get error exits non-zero with an empty stdout.

```sh
./fuss -target-config=examples/rqlite/rqlite-partition.yaml \
  -n=5 -seed=1 -save-failed-bundle /tmp/fuss-rqlite-partition -json
```

Five seeds from seed 1, `examples/rqlite/rqlited` v10.8.1 commit `bd9f40e0`, on this Mac: exit 0. Summary `pass` 5, `fail` 0, `acks` 2938. `porcupine`, `set`, `eventually_available`, `fault_during_inflight`, `info_ops_observed`, and `fault_action_fired_isolate_node` each hit 5. A non-PASS seed is replayed with `fuss -replay-bundle .` from that seed's directory.

## Native incremental WAL snapshot scenarios

Both scenarios run three rqlited v10.10.0 nodes on the host filesystem.
`rqlite-snapshot-kill.yaml` kills the current leader during a workload
that repeatedly triggers incremental snapshots and restarts it two seconds
later. `rqlite-snapshot-partition.yaml` resets inbound and outbound Raft
connections to the observed leader for eight seconds. The client HTTP
endpoints remain accessible throughout the partition. Both workloads use
linearizable reads, puts and CAS across five keys.

These two scenarios keep the entire positional data directory on the native
filesystem, so a process kill leaves the OS page cache intact. For full
power-loss testing that drops un-fsynced writes, directory entries, and cached
pages via Fuss v1.1.0's cached write-through `crashfs` (which supports
`MAP_SHARED` `mmap` for bbolt's `raft.db` and SQLite's WAL `-shm` with
unmount-and-remount page-cache purging), see
[crash_fs power_cut scenarios](#crash_fs-power_cut-scenarios-fuss-v110) and
[internal/crashfs/README.md](../../internal/crashfs/README.md).

### Build

From a clean temp directory on a machine with Git, Go 1.27.2, a C compiler,
curl and Python 3, build the unmodified tagged release:

```sh
git clone --depth 1 --branch v10.10.0 https://github.com/rqlite/rqlite /tmp/fuss-rqlite-src
(cd /tmp/fuss-rqlite-src &&
 test "$(git rev-parse HEAD)" = e52b6e5cc33864d30ff67526053c3a51c791724b &&
 go build -o /tmp/rqlited ./cmd/rqlited)
/tmp/rqlited -h
GOBIN=/tmp go install github.com/kriyanshii/fuss@v1.0.0
```

The launcher passes `-node-id`, `-http-addr`, `-raft-addr`, the corresponding
advertised proxy addresses, `-bootstrap-expect 3`, and `-join` with all three
Raft addresses. The positional data directory contains the on-disk SQLite
database, its WAL, `wal-staging/`, `raft.db` and `wsnapshots/`. The pinned
release uses on-disk SQLite by default and exposes no in-memory switch.

| Environment variable | Default for the native snapshot scenarios | Meaning |
| --- | --- | --- |
| `RQLITE_READ_LEVEL` | `linearizable` | Query consistency. Changing this changes the read semantics under test. |
| `RQLITE_RAFT_SNAP` | `15` | Outstanding Raft entries for `-raft-snap`. |
| `RQLITE_RAFT_SNAP_INT` | `1s` | Threshold polling interval for `-raft-snap-int`. |
| `RQLITE_RAFT_SNAP_WAL_SIZE` | server default, 4194304 bytes | `-raft-snap-wal-size` in bytes. Zero disables this trigger. |

### Workload and evidence

The readiness command checks `/readyz`. On initial startup node 0 creates
the table and increments a reserved setup key through SQL until its
`/debug/vars` reports `store.num_snapshots_incremental > 0`. This uses a
key outside the five workload keys. A trial-local marker skips priming on
restart. Each node polls its own `/status` and atomically publishes its
index in the trial's `leader_node` when it reports Leader. Elections can
race the last poll. Replay uses the node indices in the recorded schedule.

The fault fires six seconds into the workload, followed by an eight-second
fault window and an eight-second recovery window. The checks require a
Porcupine-linearizable history, recovery availability, a fired fault and
overlap with an in-flight client operation. INFO-level Raft logs record
`persisted incremental snapshot` on each node. The kill is time-based.
The logs establish snapshot activity but cannot locate the kill inside a
specific SQLite checkpoint or snapshot rename.

Fuss expands exec arguments and inherits the environment. The client emits
only the value for a successful get and zero bytes for absence. Writes use
bound parameters and check the HTTP response plus both rqlite error fields.
A CAS affecting zero rows exits 1 (rqlite can omit a zero count). Ambiguous
writes exec `sleep 3600` until the three-second Fuss deadline records
`info`. The client's two-second HTTP deadline lets failed reads exit first.

### Run five native seeds and replay a bundle

From the Fuss checkout, use one bundle per seed to retain node logs even for
passing trials. Each JSONL file contains the Fuss verdict and acknowledgement
count. Count persistence records across replicas with the accompanying log
command, excluding shutdown snapshots. A snapshot persisted on three replicas
contributes three records.

```sh
runs=$(mktemp -d)
for scenario in kill partition; do
  for seed in 1 2 3 4 5; do
    bundle="$runs/$scenario-$seed"
    RQLITE_READ_LEVEL=linearizable /tmp/fuss -target=/tmp/rqlited \
      -target-config="examples/rqlite/rqlite-snapshot-$scenario.yaml" \
      -seed="$seed" -n=1 -save-bundle="$bundle" -json > "$bundle.jsonl"
    cat "$bundle.jsonl"
    for log in "$bundle"/node_*.log; do
      awk '/received signal "terminated"/ {exit} /persisted incremental snapshot/ {n++}
           END {print FILENAME, n+0}' "$log"
    done
  done
done
```

For ten replays of a selected bundle, keep the target binary and environment
the same. Fuss compares the saved facts on each replay.

```sh
for i in $(seq 1 10); do
  RQLITE_READ_LEVEL=linearizable /tmp/fuss -target=/tmp/rqlited \
    -replay-bundle="$runs/kill-1" -json > "$runs/replay-$i.jsonl"
  printf 'replay %s exit %s\n' "$i" "$?"
done
```

### Native verification

On macOS, Fuss v1.0.0 and the pinned rqlited v10.10.0 produced the following
results for seeds 1–5. Acks come from the Fuss JSON trial records. Snapshot
counts sum the three replicas' persistence log entries before shutdown.

| Scenario | Fuss verdicts | Acks by seed | Incremental snapshot records by seed |
| --- | --- | --- | --- |
| Leader kill | 5 PASS | 276, 321, 320, 282, 339 | 35, 38, 35, 32, 38 |
| Leader partition | 5 PASS | 214, 234, 252, 205, 253 | 24, 27, 30, 27, 24 |

Every trial recorded a fault overlapping an in-flight operation and successful
gets, puts and CAS after recovery. Each killed node had persisted three or
four incremental snapshots before its restart.

## crash_fs power_cut scenarios (Fuss v1.1.0)

Fuss v1.1.0 switches `crashfs` to cached write-through mode with a 5-step
unmount-and-remount `power_cut` lifecycle, enabling `MAP_SHARED` `mmap` for
bbolt's `raft.db` and SQLite's WAL `-shm` while still purging 100% of cached
pages and rolling back un-fsynced writes and directory operations on Linux
`/dev/fuse`.

Three scenarios reuse `start-node.sh`, `ready.sh`, and `kv-op.sh` with all
persistent node state (`raft.db`, `db.sqlite*`, `wal-staging/`, `wsnapshots/`)
mounted under `topology.crash_fs: true`, `RQLITE_RAFT_SNAP=15`,
`RQLITE_RAFT_SNAP_INT=1s`, and `RQLITE_READ_LEVEL=linearizable` across five
keys (`put`, `get`, `cas`), checked with `porcupine`, `set`,
`eventually_available`, `fault_action_fired: power_cut`, and
`fault_during_inflight`:

- `rqlite-powercut-leader.yaml`: single-node `power_cut` against the tracked
  leader (`target: leader`, `restart_delay: 2s`).
- `rqlite-powercut-all.yaml`: correlated all-node `power_cut` (`scope: all`,
  `restart_delay: 2s`) dropping volatile state across all three replicas
  simultaneously.
- `rqlite-powercut-all-torn.yaml`: correlated all-node `power_cut` with
  `torn_writes: true` (4096-byte deterministic sector-prefix tearing).

### Run Linux Docker `/dev/fuse` sweeps

Build a Linux `fuss` binary (e.g., `GOOS=linux GOARCH=arm64 CGO_ENABLED=0 go build -o /tmp/fuss-linux .`) and run inside a Linux container with `/dev/fuse`, `fusermount3`, `python3`, `curl`, and pinned `rqlited v10.10.0`:

```sh
for pair in \
  "rqlite-powercut-leader.yaml:leader" \
  "rqlite-powercut-all.yaml:all" \
  "rqlite-powercut-all-torn.yaml:torn"
do
  cfg="${pair%%:*}"
  name="${pair##*:}"
  mkdir -p "/tmp/fuss-rqlite-bundles/$name"
  for seed in 1 2 3 4 5; do
    RQLITE_READ_LEVEL=linearizable /usr/local/bin/fuss \
      -target=/tmp/rqlited \
      -target-config="examples/rqlite/$cfg" \
      -seed="$seed" -n=1 \
      -save-bundle="/tmp/fuss-rqlite-bundles/$name/seed-$seed" \
      -json > "/tmp/fuss-rqlite-bundles/$name/seed-$seed.jsonl"
  done
done
```

### Observed Linux `/dev/fuse` results (`rqlited v10.10.0`)

All three 5-seed sweeps ran inside Linux arm64 Docker (`--device /dev/fuse --cap-add SYS_ADMIN`) against `rqlited v10.10.0` (SQLite 3.54.1) with zero mount or process leaks (`MOUNTS=0 PROCS=0` after every sweep) and zero `NONLINEARIZABLE` or `LOST WRITE` verdicts (`porcupine` 15/15, `set` 15/15, `eventually_available` 15/15).

| Sweep | Trial verdicts (seeds 1–5) | Acks by seed | Pre-cut incremental snapshots (3-node sum) | `crashfs` rollback ranges per cut |
| --- | --- | --- | --- | --- |
| Leader (`rqlite-powercut-leader.yaml`) | 5 PASS | 349, 330, 337, 358, 346 | 15, 12, 13, 14, 15 | `dropped_files=3`, `dropped_bytes=8727–95072`, `dropped_dir_ops=45–52`, `removed_inodes=21–23` |
| All-node (`rqlite-powercut-all.yaml`) | 5 PASS *(seed 1 single-seed `UNMET_SOMETIMES fault_during_inflight`; 4/5 across sweep)* | 385, 311, 374, 339, 329 | 12, 12, 14, 13, 13 | `dropped_files=9`, `dropped_bytes=63261–182741`, `dropped_dir_ops=135–149`, `removed_inodes=63–67` |
| All-node torn (`rqlite-powercut-all-torn.yaml`, `-n 5`) | 5 PASS *(exit 0; `fault_during_inflight` 3/5 across sweep)* | 277, 311, 371, 340, 330 | 14, 15, 14, 12, 15 *(from per-seed bundles)* | `dropped_files=9`, `dropped_bytes=5762–63635`, `dropped_dir_ops=136–156`, `removed_inodes=64–69`, `torn_files=5–6`, `torn_bytes=32779–65546` |

An explicit `-seed=4 -n=1 -save-bundle` run of `rqlite-powercut-all-torn.yaml` also returned `PASS` (`343` acks, `dropped_files=9`, `dropped_bytes=47127`, `dropped_dir_ops=156`, `removed_inodes=69`, `torn_files=6`, `torn_bytes=61454`, zero `input/output error` or storage errors in `node_*.log`, `MOUNTS=0 PROCS=0`). (An earlier run before fixing `crashfs` `FUSE_INTERRUPT` handling hit a spurious `sync .../wsnapshots: input/output error` on `seed 4`; fixing `Fsyncdir`/`Write`/`Fsync`/`Flush` to return `EINTR` instead of `EIO` on unfrozen `ctx.Err()` resolved it.)

## Network scenarios

`scenario_rqlite_cut_link.yaml` and `scenario_rqlite_client.yaml` cover the columns that were still `ready` on this tree: `cut_link` and `isolate_client`. `partition_halves` was already covered by `rqlite-stress.yaml`. Both new files reuse the v10.8.1 three-node harness (`start-node.sh`, `ready.sh`, `kv-op.sh` / `kv_op.py`) with acknowledged writes. There is no separate `rqliteworker` binary. Topology is `proxy_mode: per_node_owned`, `peers.via_proxy: true`, and `client_via_proxy: true`. Gets set `RQLITE_READ_LEVEL=linearizable`, so `kv_op.py` queries `/db/query?level=linearizable`. Snapshot docs still pin **v10.10.0**; these network runs used **v10.8.1** (`bd9f40e0`). `graceful_stop` is supported (landed in PR #95, commits `8318590` and `6fd425e`; see `docs/cli-and-faults.md` lines 170 and 200). Run `examples/rqlite/graceful-stop.yaml` to exercise HashiCorp Raft `SIGTERM` leadership handoff and SQLite WAL flush (`grace_timeout: 5s`), followed by `SIGKILL` escalation (`grace_timeout: 10ms`) and restart over preserved `crashfs` state. A 250ms grace window let rqlited v10.8.1 exit in 34–93ms without escalating.

Linux arm64 `/dev/fuse` seeds 101, 202, and 303 with `grace_timeout: 10ms` on the short action, rqlited v10.8.1, judged from Fuss `-json`. Every trial `PASS`:

| Seed | Verdict | acks | Firings (`timestamp_ns`, `grace_timeout`, `exit_ms`, `escalated_to_sigkill`) |
| --- | --- | --- | --- |
| 101 | `PASS` | 423 | `5000304168` 5s 89 false; `15001408798` 10ms 13 true |
| 202 | `PASS` | 440 | `5001121919` 10ms 15 true; `15001580591` 5s 46 false |
| 303 | `PASS` | 423 | `5000919210` 5s 52 false; `15001067423` 5s 231 false |

Keep the `rqlited` binary out of git tracking (`examples/rqlite/rqlited` is gitignored). Keep trial directories and `-save-bundle` output outside the git worktree:

```sh
# rqlited -version prints v10.8.1 ... (commit bd9f40e0...)
mkdir -p /tmp/fuss-rqlite-bundles /tmp/fuss-rqlite-trials
export TMPDIR=/tmp/fuss-rqlite-trials
go build -o /tmp/fuss .

/tmp/fuss -target-config examples/rqlite/scenario_rqlite_cut_link.yaml \
  -n=1 -seed=1 -json \
  -save-bundle /tmp/fuss-rqlite-bundles/cut-link-seed1

/tmp/fuss -target-config examples/rqlite/scenario_rqlite_client.yaml \
  -n=1 -seed=1 -json \
  -save-bundle /tmp/fuss-rqlite-bundles/client-seed1
```

A 0-fault control of the same three-node proxy topology (`heal_all` only, `exec_op`, `level=linearizable`) printed `PASS` with `acks` 267 on seed 1. After that control and the sweeps below, no `rqlited` process remained.

### Asymmetric `cut_link`

`scenario_rqlite_cut_link.yaml` draws degraded outbound `cut_link` (`flow: a_to_b` or `b_to_a`, `latency: 80ms`, `jitter: 40ms`, `drop_rate: 0.05`). Workload timeout is `3s`. Seeds 1–3, judged from Fuss `-json`:

| Seed | Verdict | acks | `cut_link` fires | `cut_link` flows | `fault_during_inflight` | `info_ops_observed` |
| --- | --- | --- | --- | --- | --- | --- |
| 1 | `PASS` | 791 | 10 | `a_to_b` 5, `b_to_a` 5 | 1 | 1 |
| 2 | `PASS` | 777 | 10 | `a_to_b` 9, `b_to_a` 1 | 1 | 1 |
| 3 | `PASS` | 765 | 10 | `a_to_b` 5, `b_to_a` 5 | 1 | 1 |

Every seed had `acks > 0` and `fault_action_fired_cut_link` hits 1. Every seed drew both byte directions. No seed returned a non-`PASS` verdict, so Pass 4 replay, shrink, and explain were not run.

### Client-plane `isolate_client`

`scenario_rqlite_client.yaml` isolates a random member's client proxy with `blackhole` or `reset` and leaves Raft peer links up except for scheduled `heal_all`. Seeds 1–3, judged from Fuss `-json`:

| Seed | Verdict | acks | `isolate_client` fires | modes | `fault_during_inflight` | `info_ops_observed` |
| --- | --- | --- | --- | --- | --- | --- |
| 1 | `PASS` | 501 | 5 | blackhole 2, reset 3 | 1 | 1 |
| 2 | `PASS` | 452 | 5 | blackhole 3, reset 2 | 1 | 1 |
| 3 | `PASS` | 357 | 6 | blackhole 6, reset 0 | 1 | 1 |

Every seed had `acks > 0` and `fault_action_fired_isolate_client` hits 1. Seed 3 drew only `mode: blackhole`. No seed returned a non-`PASS` verdict, so Pass 4 replay, shrink, and explain were not run.

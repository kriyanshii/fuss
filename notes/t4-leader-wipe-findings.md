# t4 v1.7.0 Leader Disk-Loss Log Truncation (Parked)

- **Target:** `t4` `v1.7.0` (`cc5d37955110ef175780bf4177c84d48291260fb`)
- **Scenarios:** `examples/t4/t4-s3-wal-recovery.yaml`, `examples/t4/t4-leader-wipe-mode-b.yaml`
- **Status:** Source-confirmed bug; parked outside the `fuss v1.0.0` Trophy Case (`REPLAY DIVERGED`). Filed as [t4db/t4#484](https://github.com/t4db/t4/issues/484).

## Summary

In a default 3-node cluster (`read_consistency=linearizable`, default quorum follower wait, `wal_sync_upload="async (multi-node quorum)"`, `/v3/kv/range` `"serializable": false`), a leader that loses local disk state and restarts can immediately reclaim the S3 leader lock at `term+1` with a regressed revision (`0` or an older S3 checkpoint). Up-to-date followers holding quorum-acknowledged writes then see a diverged term, unconditionally overwrite their database with the older checkpoint, and delete their local WAL—permanently losing committed writes.

## Verified Source Citations (`cc5d3795`)

| Stage | File & Lines | Observed Mechanism |
| :--- | :--- | :--- |
| **Async S3 WAL upload** | `leader.go:49-52`, `83-86`, `706-708`, `851-862`; `internal/wal/wal.go:446-455`, `683-701`; `internal/cli/run.go:657-660` | With at least one follower connected in default quorum mode, `replicationDegraded` is `false`, `syncUpload` stays off, and `objectStoreComplete` is cleared before append. `AppendBatch` fsyncs locally and returns; active WAL segments upload only at `SegmentMaxSize` or `SegmentMaxAge`. Quorum-acknowledged writes live solely on local leader and follower WALs until rotation. |
| **Same-node lock rewrite** | `node.go:1115`; `lease.go:331-334`; `election.go:184-194`, `222-233`, `367-375` | `electAndStart` passes the restarted node's local `committedFence()` to `TryAcquire`. When the S3 lock is absent or `cur.NodeID` is this same node, `TryAcquire` increments the term (`floorTerm+1` or `cur.Term+1`) and overwrites the lock via `PutIfAbsent` (`If-None-Match: *`) or `PutIfMatch` without checking peer revisions or waiting for lease expiry. `TakeOver` enforces the lock fence only when the current holder is a different node. |
| **Forced follower rollback** | `follower.go:65-73`, `446-452`, `471`; `wal_replay.go:84-89`, `98` | `followLoop` treats `peer.IsDiverged(err)` as fatal and calls `forcedResync` -> `restoreDBFromCheckpoint(ctx, term, true)`. Because `force=true` bypasses the `manifest.LastSequence <= localSeq` guard (`wal_replay.go:84-89`), `restoreManifest` overwrites higher follower state with the older checkpoint (logging `"is behind checkpoint"` without comparing sequence numbers), and `replaceFollowerWAL` deletes the follower's local `wal` directory. |

## Observed Results

### Focused Mode B Staggered Sweep (`examples/t4/t4-leader-wipe-mode-b.yaml`)

- **Binary & environment:** Darwin host binary (`/tmp/fuss-t4-host`), `crash_fs` disabled, single key `k0`, `T4_WIPE_ON_RESTART=1`, `T4_FOLLOWER_START_DELAY_SEC=1`, `T4_LEADER_WATCH_INTERVAL_SEC=5`, `T4_CHECKPOINT_ENTRIES=25`.
- **5-seed sweep (**`fuss`** exit **`1`**, **`598`** total acks):**
  - `3/5` `NONLINEARIZABLE`: Seed 2 (`88` acks), Seed 3 (`126` acks), Seed 5 (`125` acks).
  - `2/5` `PASS`: Seed 1 (`128` acks), Seed 4 (`131` acks).
  - `node_0` won initial leadership and was the restarted node on `5/5` seeds. Both `sometimes` gates (`fault_action_fired_kill_node`, `fault_during_inflight`) passed `5/5`.
  - **Node logs on failing seeds:** Seeds 3 and 5 restored `checkpoint (term=2 rev=24)` and reopened `node_0` at `revision=24` (`elected leader (term=3)`). Seed 2 had no pre-cut checkpoint, reopened `node_0` at `revision=0`, and served an illegal empty `get k0` from `node_0`.
- **10x replay of **`seed-2`** (**`REPLAY DIVERGED`**):**
  - `6/10` exited `0` (`NONLINEARIZABLE`, label `before-start`)
  - `1/10` exited `1` (`PASS`)
  - `3/10` exited `1` (`UNKNOWN`, reason `nodes_not_ready`)

### Earlier Runs (Same Failure Chain)

| Run | Sweep / Bundle | 10x Replay Match | Key Log Evidence |
| :--- | :--- | :--- | :--- |
| `t4-s3-wal-recovery.yaml` Mode A (`crashfs` `power_cut`) | `seed-3` `NONLINEARIZABLE` | `7/10` (`3 PASS`) | `node_0` reopened at `revision=0` (`term=3`); followers diverged at entry 28; `node_2` returned stale `v4-26`. |
| `t4-s3-wal-recovery.yaml` Mode B (`crashfs` + wipe) | `seed-4` `NONLINEARIZABLE` | `4/10` (`6 PASS`) | `node_0` reopened at `revision=50` (`checkpoint rev=49`); `node_1` rolled back from `rev=83 seq=84` to `rev=50 seq=51`. |
| `t4-leader-wipe-mode-b.yaml` (unstaggered, `T4_FOLLOWER_START_DELAY_SEC=0`) | `3/5` `NONLINEARIZABLE` (`583` acks) | `1/10` on `seed-1` (`9 PASS`) | `node_0` reopened at `rev=24` (`term=3`); followers completed `in-place resync` to `rev=24 seq=25`; initial leader race caused replay cuts to miss the leader. |

## Why This Is Parked Outside the `10/10` Trophy Case

`fuss` requires `10/10` matching `-replay-bundle` verdicts before promoting a finding to the `README.md` Trophy Case. Even after eliminating the initial-leader race with `T4_FOLLOWER_START_DELAY_SEC=1`, `seed-2` diverged (`6/10`) for two harness-level timing reasons:

1. **Single-key **`PUT`** masking (**`1/10`** **`PASS`**):** With one key (`k0`), any post-restart `PUT` that completes before the first post-restart `GET` overwrites the regressed value and yields a Porcupine-linearizable history despite lost revisions.
2. **Pre-checkpoint liveness stall (**`3/10`** **`UNKNOWN: nodes_not_ready`**):** When `node_0` restarts at `revision=0` before any checkpoint exists, `wal_replay.go:84-89` returns `errCheckpointTooOld` to diverging followers until `node_0` accumulates `25` post-cut entries to write a `term=3` checkpoint. If post-cut write volume falls short inside the `5s` quiet window, followers remain stuck in `forcedResync` and fail readiness—the same bug manifesting as a liveness stall rather than a stale read.

## Post-`v1.0.0` Revisit Options

- Expand `examples/t4/t4-leader-wipe-mode-b.yaml` to multiple keys (for example, 6 keys) and adjust checkpoint timing so `node_0` either always has a pre-cut checkpoint or finishes readiness cleanly before linearizable reads, then re-test `10/10` replay.
- Alternatively, reproduce the `TryAcquire` + `forcedResync` sequence in a deterministic Go test inside `t4` before filing upstream.

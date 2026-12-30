# Trophy case

This file is the source of truth for the Fuss bug scoreboard. The short list is on the [README](../README.md#trophy-case). Seeds, ack counts, and the rest of the matrix, including netsy, Oxia, and t4, are in [benchmarks.md](benchmarks.md). Release notes are in [CHANGELOG.md](../CHANGELOG.md).

**16 bugs reported across 14 projects, 7 fixed.**

The headline counts only the scoreboard rows below. A row is **Fixed** only when the reported bug itself is fixed upstream. A warning, an open pull request, or a documentation change does not count as Fixed. [Dolt#13063](https://github.com/dolthub/dolt/issues/13063) stays **Reported**: [PR #13068](https://github.com/dolthub/dolt/pull/13068) added a session warning and did not implement `SERIALIZABLE`. [Dagu#3246](https://github.com/dagucloud/dagu/issues/3246) is omitted because the repro was an October bash script. Oxia, NATS, and `hraftd` are known-behavior reproductions and are not in the new-bug count. The Repro column records only `-replay-bundle` counts. New rows follow the two-tier replay policy in [`RULEBOOK.md`](../RULEBOOK.md): Tier 1 is 10/10, Tier 2 is 5/10 to 9/10 with every miss a clean `PASS` and 0 `REPLAY DIVERGED` trials. A finding under 5/10, or any `REPLAY DIVERGED` outcome, is not listed.

New rows must pass the [upstream filing gate](filing-gate.md).

| Project | Issue | Status | Repro | Harness | What broke |
| --- | --- | --- | --- | --- | --- |
| VaultS3 | [#66](https://github.com/Kodiqa-Solutions/VaultS3/issues/66) | Fixed | 10/10 | [harness](../examples/vaults3/) | Confirmed uploads disappear after `power_cut` |
| SeaweedFS 4.55 | [#14305](https://github.com/seaweedfs/seaweedfs/issues/14305) | Fixed | 10/10 | [harness](../examples/seaweedfs/) | Writes stall during master failover |
| IceFireDB | [#1082](https://github.com/IceFireDB/IceFireDB/issues/1082) | Fixed | 10/10 | [harness](../examples/icefiredb/) | Confirmed keys disappear after `power_cut` |
| OpenBao | [#4690](https://github.com/openbao/openbao/issues/4690) | Reported | — | [harness](../examples/openbao/) | Clients reach different clusters after restart |
| Dagu | [#5168](https://github.com/dagucloud/dagu/issues/5168) | Fixed | 10/10 | [harness](../examples/dagu/) | Accepted workflow runs disappear after `power_cut` |
| Dkron | [#2131](https://github.com/dkron-io/dkron/issues/2131) | Fixed | — | [harness](../examples/dkron/) | A successful job blocks its next run for four hours |
| Dolt v2.8.6 | [#13063](https://github.com/dolthub/dolt/issues/13063) | Reported | — | [harness](../examples/dolt/) | Concurrent transactions break serializable guarantees |
| Liftbridge | [#569](https://github.com/liftbridge-io/liftbridge/issues/569) | Reported | — | [harness](../examples/liftbridge/) | Servers cannot restart after power loss |
| Liftbridge | [#570](https://github.com/liftbridge-io/liftbridge/issues/570) | Reported | — | [harness](../examples/liftbridge/) | Subscribers see committed offsets move backwards |
| VersityGW | [#2797](https://github.com/versity/versitygw/issues/2797) | Reported | — | [harness](../examples/versitygw/) | New buckets lose confirmed uploads |
| immudb | [#2186](https://github.com/codenotary/immudb/issues/2186) | Reported | — | [harness](../examples/immudb/) | New databases lose confirmed writes |
| netsy | [#12](https://github.com/netsy-dev/netsy/issues/12) | Fixed | — | [harness](../examples/netsy/) | Followers cannot contact the new leader |
| Dongting | [#15](https://github.com/dtprj/dongting/issues/15) | Reported | 10/10 | [harness](../examples/dongting/) | All-node `power_cut` loses acknowledged writes |
| Woodpecker | [#7760](https://github.com/woodpecker-ci/woodpecker/issues/7760) | Reported | — | [harness](../examples/woodpecker/) | Restart leaves pipelines stuck in `created` |
| Woodpecker | [#7761](https://github.com/woodpecker-ci/woodpecker/issues/7761) | Reported | — | [harness](../examples/woodpecker/) | Agent restart splices step logs across attempts |
| t4 v1.7.0 | [#484](https://github.com/t4db/t4/issues/484) | Fixed | 6/10 | [harness](../examples/t4/) | Confirmed writes disappear after leader disk replacement |

Repro lists only recorded `-replay-bundle` counts. `—` means no such count is recorded; those rows predate `-replay-bundle` count tracking.

Run commands from the repository root after following the linked setup instructions. Power cuts require Linux FUSE. Counts refer to the indicated runs or replays. Where the original report lacks a verdict or count, the entry describes the observed behavior.

## Findings and reproductions

### VaultS3 — Saved objects disappear after restart

**An upload returns HTTP 200, but the next download after a power loss can return 404.**
A single `power_cut` lost unsynced bucket or metadata directories and yielded `LOST WRITE` on `1794fa5c`, while all three scenarios replayed 10/10 `PASS` after the fix.

- Upstream — [VaultS3](https://github.com/Kodiqa-Solutions/VaultS3) (`1794fa5c`), [VaultS3#66](https://github.com/Kodiqa-Solutions/VaultS3/issues/66), fixed in [v5.0.18](https://github.com/Kodiqa-Solutions/VaultS3/releases/tag/v5.0.18) · [fix 043273d3](https://github.com/Kodiqa-Solutions/VaultS3/commit/043273d3)
- [Setup](../examples/vaults3/) · [Scenario](../examples/vaults3/vaults3-powercut.yaml) · Repro `fuss -target-config examples/vaults3/vaults3-powercut.yaml -seed 1 -n 1 -target /work/vaults3 -json`

<details>
<summary>Evidence and technical notes</summary>

Missing parent-directory `fsync` on a newly created `metadata_dir` (`dropped_dir_ops=2`, drops `vaults3.db`) and on bucket/parent folders under `data_dir` (`dropped_dir_ops=45`, GET returns 404 `NoSuchKey`) drops HTTP 200 writes on `power_cut` (`LOST WRITE`, `dropped_dir_ops=47` combined). Fixed in `043273d3` by [@eniz1806](https://github.com/eniz1806) (syncs new parent, bucket, and metadata directories before returning 200): 10/10 `-replay-bundle` `PASS` on all three scenarios (`-json` verdict), and 5/5 fresh power cuts `PASS` each (`788`, `788`, and `790` acks, `dropped_dir_ops=0`). Scenarios: [`vaults3-powercut.yaml`](../examples/vaults3/vaults3-powercut.yaml), [`vaults3-ab-meta.yaml`](../examples/vaults3/vaults3-ab-meta.yaml), [`vaults3-ab-data.yaml`](../examples/vaults3/vaults3-ab-data.yaml).

</details>

### SeaweedFS 4.55 — Writes stall during leader failover

**No upload received confirmation during the five-second recovery window.**
One `kill_node` restarted the master leader on `node_0` and reproduced `UNAVAILABLE` on 10/10 replays of each reduced schedule (seeds 2 and 4), with all three filers converging after the election.

- Upstream — [SeaweedFS](https://github.com/seaweedfs/seaweedfs) `4.55`, [seaweedfs#14305](https://github.com/seaweedfs/seaweedfs/issues/14305), fixed in [seaweedfs#14309](https://github.com/seaweedfs/seaweedfs/pull/14309) via [seaweedfs/raft#22](https://github.com/seaweedfs/raft/pull/22) ([`examples/seaweedfs/seaweedfs-3filer.yaml`](../examples/seaweedfs/seaweedfs-3filer.yaml))
- [Setup](../examples/seaweedfs/) · [Scenario](../examples/seaweedfs/seaweedfs-3filer.yaml) · Repro `fuss -target-config examples/seaweedfs/seaweedfs-3filer.yaml -seed 2 -n 1 -strict-exit -save-bundle seed-2 -json`
- Reduce and inspect with `fuss shrink seed-2` and `fuss explain seed-2-shrunk`. Verify with `fuss -replay-bundle seed-2-shrunk -repeat 10 -json`.

<details>
<summary>Evidence and technical notes</summary>

3-master, 3-volume, 3-filer `meta_aggregator` cluster. One `-seed 1 -n 5 -strict-exit` sweep: seeds 3 and 5 `PASS`; seed 1 `FAIL` / `no_acknowledged_writes`; seeds 2 and 4 `UNAVAILABLE` / `before-start` with post-heal convergence `converged`. Summary `acks` 675, `fail` 3, `pass` 2, `inconclusive` 1. Shrink of seed 2 kept one `kill_node` of `node_0` plus recovery `heal_all`. `-replay-bundle` of `seed-2-shrunk` and `seed-4-shrunk` reproduced `UNAVAILABLE` **10/10**. Recorded `seed-2-shrunk` quiet window `[29.001s, 34.001s)` has 23 calls: 1 `ok`, 17 `info`, 5 `fail`. All 11 `PUT`s are `info`. Of 6 `GET`s, 5 are non-`ok` and the single `ok` is `GET k2` on `127.0.0.1:23587`. Triage: `eventually_available: quiet streak 1 (n=5), total ok 1`. `node_0` was leader (`127.0.0.1:23565.23566 becomes leader` at 16:55:18.351). At 16:55:43.772 surviving masters see EOF from `127.0.0.1:23565`. From 16:55:44.775 through 16:55:53.820 volumes log `Volume Server found a new master newLeader: 127.0.0.1:23565` and `heartbeat to 127.0.0.1:23565 error: rpc error: code = Unknown desc = raft.Server: Not current leader`. `node_2` filer logs `.filer WaitUntilConnected still waiting for master connection (attempt 100)...` at 16:55:53.046 and 16:55:54.014. At 16:55:54.216 `127.0.0.1:23571.23572 becomes leader` (~10.4s after the leader EOF). Volumes re-register at 16:55:54.820 and 16:55:54.947. Process-0 read-backs at 36.262–36.407s succeed on all three filers. `convergence.json` is `converged` with SHA-256 `a154a42316fb674fdb39e8b1f89358751d2a3401b1c239f618cacd8d8107a699` (264 bytes). `seed-4-shrunk` shows the same sequence: `node_0` master restart at 17:50:29.401 and `127.0.0.1:20766.20767 becomes leader` at 17:50:39.935. Filed as [seaweedfs#14305](https://github.com/seaweedfs/seaweedfs/issues/14305). Reproduced `10/10` locally. Harness: [`examples/seaweedfs`](../examples/seaweedfs). Notes: [`examples/seaweedfs/README.md`](../examples/seaweedfs/README.md).

</details>

### IceFireDB — Confirmed keys disappear after power loss

**Clients can lose keys the server already acknowledged.**
A single-node `power_cut` rolled Raft storage back to index zero and produced `NONLINEARIZABLE`, while the fixed build returned `PASS` on 10/10 bundle replays.

- Upstream — [IceFireDB 1.0.0-rc.1](https://github.com/IceFireDB/IceFireDB) (`55ef6acf`), [IceFireDB#1082](https://github.com/IceFireDB/IceFireDB/issues/1082), fixed in [PR #1083](https://github.com/IceFireDB/IceFireDB/pull/1083)
- [Setup](../examples/icefiredb/) · [Scenario](../examples/icefiredb/icefiredb-p1-single.yaml) · Repro `fuss -target-config examples/icefiredb/icefiredb-p1-single.yaml -target /tmp/icefiredb-server -seed 1 -n 1 -json`

<details>
<summary>Evidence and technical notes</summary>

Missing parent-directory `fsync` on Raft storage init (`NONLINEARIZABLE`, `dropped_dir_ops=9`). Fixed in `fb09fa23` by [@BlockCraftsman](https://github.com/BlockCraftsman): 10/10 `-replay-bundle` `PASS`, 5/5 single-node (`1,384` acks), 5/5 three-node power cuts (`510` acks). Scenarios: [`icefiredb-p1-single.yaml`](../examples/icefiredb/icefiredb-p1-single.yaml), [`icefiredb-powercut-all.yaml`](../examples/icefiredb/icefiredb-powercut-all.yaml).

</details>

### OpenBao — Clients reach different clusters after restart

**Clients can see different cluster identities depending on which node answers.**
With declarative `initialize`, a cluster-wide `power_cut` discarded new Raft directories and split the cluster in 10/10 runs.

- Upstream — [OpenBao v2.7.3](https://github.com/openbao/openbao) (`0439ef58`, unpatched on `main` `ea93649`), [openbao#4690](https://github.com/openbao/openbao/issues/4690)
- [Setup](../examples/openbao/) · [Scenario](../examples/openbao/openbao-powercut-all.yaml) · Repro `fuss -target-config examples/openbao/openbao-powercut-all.yaml -seed 1 -n 1 -json`

<details>
<summary>Evidence and technical notes</summary>

Missing parent-directory `fsync` in Integrated Storage drops new Raft directories on `power_cut` (`dropped_files=0`, `dropped_dir_ops=5`/node) and triggers 10/10 split-brain under declarative `initialize`. Scenario: [`openbao-powercut-all.yaml`](../examples/openbao/openbao-powercut-all.yaml).

</details>

### Dagu — Accepted workflow runs go missing

**A workflow can disappear after Dagu confirms it was queued.**
A `power_cut` dropped 27 of 55 acknowledged runs on seed 1 (`LOST_RUN`), and both scenarios replayed 10/10 `PASS` after the fix.

- Upstream — [Dagu v2.30.1](https://github.com/dagucloud/dagu) (`a072ca33`), [dagu#5168](https://github.com/dagucloud/dagu/issues/5168), fixed in [PR #5172](https://github.com/dagucloud/dagu/pull/5172)
- [Setup](../examples/dagu/) · [Scenario](../examples/dagu/dagu-powercut-warm.yaml) · Repro `fuss -target-config examples/dagu/dagu-powercut-warm.yaml -seed 1 -n 1 -json`

<details>
<summary>Evidence and technical notes</summary>

Missing parent-directory `fsync` on new run, attempt, and queue directories drops acknowledged DAG runs on `power_cut` (`LOST_RUN`, 27 of 55 acked runs missing on seed-1 control). Fixed in `93590623` by [@pcbeingused33](https://github.com/pcbeingused33) and merged by [@yohamta0](https://github.com/yohamta0) (`MkdirAllDurable` plus parent-dir sync on initial `status.jsonl`): 10/10 `-replay-bundle` `PASS` on both scenarios (`-json` verdict, `missing=0`, `542` warm / `537` cold acks), and 5/5 fresh power cuts `PASS` each (`273` warm / `271` cold acks, `missing=0`, `failed=2` per run). Post-fix cuts still drop 362–473 directory ops and `dropped_bytes=261`. `fault_during_inflight` was unmet on both unpatched controls, warm replay 8, and fresh warm seed 1, so those four runs exited 1 while the `-json` verdicts stayed `LOST_RUN` (unpatched) and `PASS` (fixed). Scenarios: [`dagu-powercut-warm.yaml`](../examples/dagu/dagu-powercut-warm.yaml), [`dagu-powercut.yaml`](../examples/dagu/dagu-powercut.yaml).

</details>

### Dkron — Successful jobs stop running for hours

**A job marked successful can block its next run for four hours.**
A `pause_node` forced a leader change and left the completion report with an empty destination, blocking jobs with `concurrency: forbid`.

- Upstream — [Dkron](https://github.com/dkron-io/dkron), [dkron#2131](https://github.com/dkron-io/dkron/issues/2131), fix [PR #2132](https://github.com/dkron-io/dkron/pull/2132)
- [Setup](../examples/dkron/) · [Scenario](../examples/dkron/dkron-leader-pause.yaml) · Repro `fuss -target-config examples/dkron/dkron-leader-pause.yaml -seed 1 -n 5 -target /tmp/dkron -json`

<details>
<summary>Evidence and technical notes</summary>

When a 3-node Raft leader running a `concurrency: forbid` job is `SIGSTOP`'d (`pause_node`) long enough to lose leadership and then resumed, `ExecutionDone` dials an empty leader address (`server_addr=`) and returns a non-retryable error without re-reading `agent.Leader()`. The execution stays unfinished in storage, wedging the job for 4 hours (`DefaultStaleExecutionThreshold`) while `GET /v1/jobs/<name>` still reports `status=success`.

</details>

### Dolt v2.8.6 — Concurrent transactions break serializable guarantees

**Two transactions can both commit a combination of changes that no serial execution permits.**
Concurrent list appends under `SERIALIZABLE` produced write skew in 3/3 seeds (`ISOLATION VIOLATION`), while snapshot isolation passed 3/3.

- Upstream — [Dolt v2.8.6](https://github.com/dolthub/dolt), [dolt#13063](https://github.com/dolthub/dolt/issues/13063). Status: **Reported**. [PR #13068](https://github.com/dolthub/dolt/pull/13068) added a session warning for unsupported isolation levels and did not fix the isolation violation.
- [Setup](../examples/dolt/) · [Scenario](../examples/dolt/scenario_dolt_serializable.yaml) · Repro `fuss -target-config examples/dolt/scenario_dolt_serializable.yaml -seed 1 -n 3 -json`

<details>
<summary>Evidence and technical notes</summary>

`dolt sql-server` accepts `SET SESSION TRANSACTION ISOLATION LEVEL SERIALIZABLE` for MySQL client compatibility and reports `@@transaction_isolation=SERIALIZABLE`, while executing `REPEATABLE READ` / Snapshot Isolation. Under the one-row-per-key `list_state` schema, `models: [snapshot-isolation]` is `3/3 PASS` (`349` acks). `models: [serializable]` surfaces pure `G2-item` write skew (`3/3 ISOLATION VIOLATION`, `12` cycles/seed). Status remains **Reported**: [PR #13068](https://github.com/dolthub/dolt/pull/13068) added a warning and did not make concurrent list-append histories serializable. Scenario: [`scenario_dolt_serializable.yaml`](../examples/dolt/scenario_dolt_serializable.yaml). Harness: [`examples/dolt`](../examples/dolt).

</details>

### Liftbridge — Servers cannot restart after power loss

**A server can lose its identity and crash on every restart.**
A `power_cut` left the server state file empty and Raft panicked with `nats: invalid subject`.

- Upstream — [Liftbridge](https://github.com/liftbridge-io/liftbridge) `master` (`f11b4395`), [liftbridge#569](https://github.com/liftbridge-io/liftbridge/issues/569), [PR #571](https://github.com/liftbridge-io/liftbridge/pull/571)
- [Setup](../examples/liftbridge/) · [Scenario](../examples/liftbridge/liftbridge-powercut.yaml) · Repro `fuss -target-config examples/liftbridge/liftbridge-powercut.yaml -seed 1 -n 5 -json`

<details>
<summary>Evidence and technical notes</summary>

Power cut wipes `$data_dir/liftbridge` to 0 bytes, clobbers `--id` with `""`, panicking Raft (`nats: invalid subject`) on every restart. Scenario: [`liftbridge-powercut.yaml`](../examples/liftbridge/liftbridge-powercut.yaml).

</details>

### Liftbridge — Subscribers see committed offsets move backwards

**Subscribers can see a lower committed offset than the one they saw earlier.**
After a leader crash and restart, `FetchPartitionMetadata` and `Subscribe` exposed the earlier high watermark.

- Upstream — [Liftbridge](https://github.com/liftbridge-io/liftbridge) `master` (`f11b4395`), [liftbridge#570](https://github.com/liftbridge-io/liftbridge/issues/570)
- [Setup](../examples/liftbridge/) · [Scenario](../examples/liftbridge/liftbridge-partition.yaml) · Repro `fuss -target-config examples/liftbridge/liftbridge-partition.yaml -seed 1 -n 5 -json`

<details>
<summary>Evidence and technical notes</summary>

`FetchPartitionMetadata` / `Subscribe` expose a rolled-back high watermark after leader crash/restart (the same [#562](https://github.com/liftbridge-io/liftbridge/issues/562) `waitTermCommitted` gap, left open outside `GetCursor`). Scenario: [`liftbridge-partition.yaml`](../examples/liftbridge/liftbridge-partition.yaml).

</details>

### VersityGW — New buckets lose confirmed uploads

**Objects uploaded to a new bucket can disappear even with `--fsync` enabled.**
A `power_cut` lost directory entries and produced `LOST WRITE` on 5/5 seeds and 10/10 repetitions of seed 1.

- Upstream — [VersityGW](https://github.com/versity/versitygw), [versitygw#2797](https://github.com/versity/versitygw/issues/2797)
- [Setup](../examples/versitygw/) · [Scenario](../examples/versitygw/versitygw-probe-a.yaml) · Repro `fuss -target-config examples/versitygw/versitygw-probe-a.yaml -seed 1 -n 1 -json`

<details>
<summary>Evidence and technical notes</summary>

With `posix --fsync`, `CreateBucket` skips `fsync` on the new bucket directory and gateway root (`p.rootdir`), and `PutObject`'s sync walks stop at the bucket boundary. 5/5 seeds drop acknowledged HTTP 200 objects in newly created buckets on `power_cut` (`LOST WRITE`, `dropped_files=0`, `dropped_bytes=0`, `dropped_dir_ops` 28 to 58). Scenarios: [`versitygw-probe-a.yaml`](../examples/versitygw/versitygw-probe-a.yaml), control [`versitygw-probe-b.yaml`](../examples/versitygw/versitygw-probe-b.yaml).

</details>

### immudb — New databases lose confirmed writes

**A newly created database and its acknowledged writes can vanish together.**
With `--synced=true`, a `power_cut` dropped the database directory entry and reproduced `LOST WRITE` on 10/10 seed-1 runs.

- Upstream — [immudb](https://github.com/codenotary/immudb), [immudb#2186](https://github.com/codenotary/immudb/issues/2186)
- [Setup](../examples/immudb/) · [Scenario](../examples/immudb/immudb-probe-a.yaml) · Repro `fuss -target-config examples/immudb/immudb-probe-a.yaml -seed 1 -n 1 -json`

<details>
<summary>Evidence and technical notes</summary>

With `--synced=true`, `CreateDatabaseV2` calls `os.MkdirAll` without `fileutils.SyncDir` on the data root (`opts.GetDBRootPath()`) and ignores the `MkdirAll` error, while store syncs stop at the database directory. Acknowledged writes in newly created databases are lost after `power_cut` (`LOST WRITE`). Scenarios: [`immudb-probe-a.yaml`](../examples/immudb/immudb-probe-a.yaml), control [`immudb-probe-b.yaml`](../examples/immudb/immudb-probe-b.yaml).

</details>

### netsy — Followers cannot contact the new leader

**Followers send heartbeats to an endpoint that returns HTTP 404.**
After `isolate_node` and `kill_node`, the Elector advertised its HTTPS election address for peer gRPC traffic.

- Upstream — [netsy](https://github.com/netsy-dev/netsy) revision `91a4e41`, [netsy#12](https://github.com/netsy-dev/netsy/issues/12). Status: **Fixed**.
- [Setup](../examples/netsy/) · [Scenario](../examples/netsy/netsy-partition-kill.yaml) · Repro `fuss -target-config examples/netsy/netsy-partition-kill.yaml -seed 1 -n 5 -target /tmp/netsy/bin/netsy -json`

<details>
<summary>Evidence and technical notes</summary>

`isolate_node` blackhole and `kill_node` with a 25s restart delay. `WaitForFirstElection` overwrote the Elector's `PeerAdvertiseAddr` with its HTTPS election address, so follower peer gRPC heartbeats failed with HTTP 404. Scenario: [`netsy-partition-kill.yaml`](../examples/netsy/netsy-partition-kill.yaml).

</details>

### Dongting — All-node power cut loses acknowledged writes

**A simultaneous power loss can empty every Raft log even with `syncForce=true`.**
Commit `962b866` with default `syncForce=true` lost acknowledged DtKV writes on an all-node `crashfs` `power_cut` and reproduced `NONLINEARIZABLE` 10/10.

- Upstream — [Dongting](https://github.com/dtprj/dongting) `962b866`, [dongting#15](https://github.com/dtprj/dongting/issues/15). Status: **Reported**.
- [Setup](../examples/dongting/) · [Scenario](../examples/dongting/scenario_dongting_crashfs.yaml) · Repro `fuss -target-config examples/dongting/scenario_dongting_crashfs.yaml -seed 1 -n 1 -json`

<details>
<summary>Evidence and technical notes</summary>

Missing parent-directory `fsync` in `ensureDir` and `AllocatingFileQueue` drops newly created group, `log/`, and `idx/` directory entries on `power_cut` (`dropped_files=0`, `dropped_dir_ops=15`). All three nodes restart with `maxTerm=0, maxIndex=0`. A steady-state control that fsynced each node tree after bootstrap still dropped a newly allocated index segment on a later cut. Linux `/dev/fuse` seed 1 on OpenJDK 17 printed `NONLINEARIZABLE` with `acks=542`. `-replay-bundle -repeat 10` matched `(NONLINEARIZABLE, nonlinearizable)` **10/10**, `passed=0`, `diverged=false`, `outcome=REPRODUCED`. `-replay-min-matches 10` and `-replay-min-matches 5` both exited `0`. The 10-run 0-fault control printed `PASS` 10/10. `fuss shrink` kept one `power_cut` and printed `reproduced 3/3`. Scenario: [`scenario_dongting_crashfs.yaml`](../examples/dongting/scenario_dongting_crashfs.yaml).

</details>

### Woodpecker — Restart leaves pipelines stuck in created

**A pipeline stored as `created` can stay there after the server comes back.**
`SIGKILL` of `woodpecker-server` during pipeline creation left pipelines in `status=created` with no queued task on Woodpecker `v3.21.0`.

- Upstream — [Woodpecker](https://github.com/woodpecker-ci/woodpecker) `v3.21.0` (`ba33b16`), [woodpecker#7760](https://github.com/woodpecker-ci/woodpecker/issues/7760). Status: **Reported**. The issue is open. [PR #7763](https://github.com/woodpecker-ci/woodpecker/pull/7763) is open and does not cover the `SIGKILL` window.
- [Setup](../examples/woodpecker/) · [Scenario](../examples/woodpecker/woodpecker-server-kill-orphan.yaml) · Repro `fuss -target-config examples/woodpecker/woodpecker-server-kill-orphan.yaml -seed 1 -n 3 -strict-exit -json`

### Woodpecker — Agent restart splices step logs across attempts

**A retried step can keep the killed attempt's prefix and the new attempt's tail.**
`SIGKILL` of `woodpecker-agent` plus lease expiry re-ran the same step. The new attempt's log insert collided on `(step_id, line)` and the server ignored the duplicate batch.

- Upstream — [Woodpecker](https://github.com/woodpecker-ci/woodpecker) `v3.21.0` (`ba33b167`), [woodpecker#7761](https://github.com/woodpecker-ci/woodpecker/issues/7761). Status: **Reported**. The issue is open. [PR #7762](https://github.com/woodpecker-ci/woodpecker/pull/7762) is open and unmerged.
- [Setup](../examples/woodpecker/) · Repro steps are in [woodpecker#7761](https://github.com/woodpecker-ci/woodpecker/issues/7761)

### t4 v1.7.0 — Confirmed writes disappear after disk replacement

**A returning leader can make healthy followers discard writes they already confirmed.**
After `kill_node` and leader disk replacement, seed 2 replayed `NONLINEARIZABLE` on 6/10 trials, `PASS` on 1/10, and `UNKNOWN` (`nodes_not_ready`) on 3/10. This is a pre-rulebook finding: the 3 `UNKNOWN` trials are `REPLAY DIVERGED` under the current bar, so a new filing would need those `nodes_not_ready` flakes fixed to meet Tier 2. Upstream fixed the lock check in both Go and the TLA+ election model.

- Upstream — [t4#484](https://github.com/t4db/t4/issues/484) · [PR #487](https://github.com/t4db/t4/pull/487) · [Go fix](https://github.com/t4db/t4/commit/29641364c2ebf0fe8d93b42ca2acba798bfb9150) · [TLA+ election model](https://github.com/t4db/t4/blob/29641364c2ebf0fe8d93b42ca2acba798bfb9150/specs/tla/election/Election.tla). Status: **Fixed**.
- [Setup and reproduction](../examples/t4/README.md#s3-wal-recovery) · [Scenario](../examples/t4/t4-leader-wipe-mode-b.yaml) · [Replay evidence](../notes/t4-leader-wipe-findings.md)
- Repro with the local S3 handler running and disposable trial data only (the launcher clears the restarted leader’s directory)

  `T4_WIPE_ON_RESTART=1 T4_FOLLOWER_START_DELAY_SEC=1 T4_LEADER_WATCH_INTERVAL_SEC=5 T4_CHECKPOINT_ENTRIES=25 fuss -target-config examples/t4/t4-leader-wipe-mode-b.yaml -target /tmp/fuss-t4-host -seed 2 -n 1 -json`

## Known-Behavior Reproductions

These runs reproduce previously reported or documented behavior. They are not in the new-bug count.

### NATS JetStream KV — Confirmed updates disappear after power loss

**A read can miss a confirmed update after the cluster loses power.**
With the default two-minute sync interval, `power_cut` on all nodes reproduced `NONLINEARIZABLE` on 3/3 runs.

- Upstream — [nats-server](https://github.com/nats-io/nats-server) [v2.15.3](https://github.com/nats-io/nats-server) · [nats-server#7564](https://github.com/nats-io/nats-server/issues/7564)
- [Setup](../examples/nats-kv/) · [Scenario](../examples/nats-kv/nats-kv-power-cut.yaml) · Repro with the recorded all-node scope in a temporary copy

  ```sh
  scenario=$(mktemp) &&
    sed 's/target: random/scope: all/' examples/nats-kv/nats-kv-power-cut.yaml > "$scenario" &&
    fuss -target-config "$scenario" -seed 1 -n 3 -json
  ```

### NATS JetStream KV — Direct reads return stale values

**A direct read can return an older value after a write succeeds.**
With default `AllowDirect`, the partition and restart scenario produced `NONLINEARIZABLE` on seeds 3 and 5.

- Upstream — [nats-server](https://github.com/nats-io/nats-server) [v2.15.3](https://github.com/nats-io/nats-server) · [nats-server#6557](https://github.com/nats-io/nats-server/issues/6557)
- [Setup](../examples/nats-kv/) · [Scenario](../examples/nats-kv/nats-kv.yaml) · Repro `fuss -target-config examples/nats-kv/nats-kv.yaml -seed 3 -n 3 -json`

### Oxia — Deposed leader can serve a stale read

**An old leader can return a stale value after a new leader has committed a newer write.**
Internal gRPC partitions on Oxia `v0.18.0` reproduced previously reported stale reads.

- Upstream — [oxia#1458](https://github.com/oxia-db/oxia/issues/1458), [oxia#1909](https://github.com/oxia-db/oxia/issues/1909)
- [Setup](../examples/oxia/) · [Scenario](../examples/oxia/oxia.yaml) · Notes: [deposed-leader stale reads](deposed-leader-stale-reads.md)

### hraftd — Uncoordinated local reads can be stale

**A local GET can return a stale value when reads are not coordinated through Raft.**
A five-seed sweep produced 3× `NONLINEARIZABLE` and 2× `UNKNOWN` (`nodes_not_ready`).

- Upstream — [otoolep/hraftd](https://github.com/otoolep/hraftd)
- [Setup](../examples/hraftd/) · Scenario `hraftd.yaml`

See also [Found in the wild](benchmarks.md#found-in-the-wild) and [Other upstream reports](benchmarks.md#other-upstream-reports).

## Planted-bug control

Seed 1 of [`repkv-bug.yaml`](../examples/repkv/repkv-bug.yaml), run twice. The `-json` trial line is the second run with `dir`, `topology`, and `isolate` omitted.

```text
$ fuss -target-config=examples/repkv/repkv-bug.yaml -target=/tmp/repkv -seed=1 -n=1
fuss: repkv-bug = /tmp/repkv (from -target)
seed=1 LOST WRITE phase=before-start killed=true status=unknown delay=34ms took=544ms
  dir=/var/folders/kl/dbmf_xpn2qq5lmdt_9wj1l1w0000gn/T/fuss-repkv-bug-1-73007632
0/1 PASS
$ fuss -target-config=examples/repkv/repkv-bug.yaml -target=/tmp/repkv -seed=1 -n=1 -json
{"dir_kept":true,"evidence":{"acks":1,"check":{"out":"LOST WRITE read_from=node_1 leader=self after_cut=yes value_missing=yes key=1-0\n"},"delay_ms":33.345,"exit":-1,"killed":true,"status":"unknown","took_ms":63.052},"label":"before-start","mode":"repkv-bug","seed":1,"type":"trial","verdict":"LOST WRITE"}
{"acks":1,"fail":1,"mode":"repkv-bug","pass":0,"seeds":1,"type":"summary"}
```

## Which promise, which scenario

Pick a scenario that exercises the documented promise on the fault you care about. The last column shows what the check reports when it detects the indicated failure.

| Promise | Scenario | Check | Verdict on failure |
| --- | --- | --- | --- |
| An acknowledged write survives isolation of the leader. | [repkv planted bug](../examples/repkv/repkv-bug.yaml) | Read the key from the surviving leader after a verified cut. See the [scenario walkthrough](../examples/repkv/README.md#reading-repkv-bugyaml). | `LOST WRITE` |
| A linearizable read from a partitioned minority cannot return stale data. | [etcd linearizable reads](../examples/etcd/etcd-linearizable.yaml) | Run Porcupine on the read and write history. | `NONLINEARIZABLE` |
| An old leader cannot serve stale reads after a new leader commits a write. | [Oxia](../examples/oxia/oxia.yaml) | Run Porcupine across operations on the old and new leaders. | `NONLINEARIZABLE` |
| Operations succeed again after faults heal and nodes recover. | [rqlite stress](../examples/rqlite/rqlite-stress.yaml) | Require the configured streak of successful calls during `quiet_period`. | `UNAVAILABLE` |
| An acknowledged write survives a process crash and restart. | [toykv process crash](../examples/toykv/toykv.yaml) | Read each acknowledged key after restart. | `LOST WRITE` |
| A completed human task resumes its workflow exactly once. | [Dagu human task](../examples/dagu/human.yaml) | Count downstream starts and check the run's status and queue entry. | `DOUBLE-RESUME`, `STRANDED`, or `NO-RESUME` |
| An acknowledged write survives a storage device error or corruption. | n/a | n/a | n/a |
| An acknowledged write survives sudden power loss (unsynced writes discarded, Linux FUSE). | [etcd WAL control](../examples/etcd/etcd-power-cut.yaml) / [NATS JetStream KV](../examples/nats-kv/nats-kv-power-cut.yaml) | Run Porcupine and `set` after `power_cut` (`scope: single`, `majority`, or `all`). | `NONLINEARIZABLE` or `LOST WRITE` |

## Example runs

repkv, rqlite, and etcd use the same shape: three processes, one acknowledged write, a symmetric partition, then a read from a survivor. rqlite cuts `node_0` after that node has reported itself leader. etcd writes the elected leader's name to `${dir}/leader_node` and Fuss cuts that member.

```bash
git clone https://github.com/kriyanshii/fuss.git
cd fuss
go build -o fuss .
go build -o examples/repkv/repkv ./examples/repkv

./fuss -target-config=examples/repkv/repkv.yaml -seed=1 -n=10 -json
./fuss -target-config=examples/repkv/repkv-bug.yaml -seed=1 -n=10 -json
./examples/repkv/replay.sh

./fuss -target-config=examples/rqlite/rqlite.yaml -seed=1 -n=1 -json
./fuss -target-config=examples/etcd/etcd.yaml -seed=1 -n=1 -json
./fuss -target-config=examples/rqlite/rqlite.yaml -seed=1 -n=1 -save-bundle=/tmp/rqlite-bundle
./examples/rqlite/replay.sh /tmp/rqlite-bundle
```

repkv correct mode acknowledges a write only after a follower has it and prints `"verdict":"PASS"`. Bug mode acknowledges first and prints `"verdict":"LOST WRITE"`. Seeds 1 to 10 on this machine: correct mode 10 PASS, bug mode 10 LOST WRITE, read-error mode 10 UNKNOWN (`examples/repkv/repkv-read-error.yaml`, `reason=read_error`). Each PASS or LOST WRITE trial had an applied partition and a read from the surviving leader (`node_1` or `node_2`). `-json` carries `evidence.isolate` and `evidence.check.out`:

```
PASS read_from=node_1 leader=self after_cut=yes
LOST WRITE read_from=node_1 leader=self after_cut=yes value_missing=yes
```

`./examples/repkv/replay.sh` rebuilds Fuss and repkv and prints the acknowledgement, the cut, and the read. Exit 0 means those three facts matched, including `verdict: LOST WRITE`. repkv pins `node_0`. An etcd scenario that writes the leader into `node_file` prints `saved=` and `replay=` targets. A different index still passes when that index was the leader before the cut.

The rqlite fault is a symmetric isolate of `node_0` after that node has reported itself leader. `per_node_owned` tags the source process, so node 0's outbound heartbeats are refused and nodes 1 and 2 keep talking. There is no pause. rqlite v10.7.4, seed 1, on this machine: `PASS read_from=node_2 raft_state=Leader after_cut=yes` with `links_cut=4`. Replaying `examples/rqlite/bundles/pass` printed `ack: key=1-0`, a 4-link cut of `node_0`, and `read: key=1-0 read_from=node_1 status=ok found=true`. The checked example is [`examples/rqlite`](../examples/rqlite). The live result and the control both read `${home}/result.txt`. A planted LOST WRITE line must be judged LOST WRITE, and a missing result file is UNKNOWN. Raft listens on `${addr_raft}` through the proxy. HTTP listens on `${addr_http}` and is not proxied. The saved bundle stores the scenario, the Fuss revision, the target version and checksum, the seed, the acknowledgement, the cut, and the read.

The etcd fault is a symmetric isolate of whichever member acknowledged the write. Fuss reads that name from `${dir}/leader_node` when the trigger fires, and writes `${dir}/isolate_applied.json` when the cut is applied. The scenario reads only after that file names the intended member with `trigger_fired` true and `links_cut` greater than 0. A timeout, a failed query, or a malformed body is `UNKNOWN` with a reason. `LOST WRITE` requires a successful read that shows the value is missing. If etcd's leader changes between the acknowledgement and the cut, the verdict is `UNKNOWN` and there is no post-cut read. etcd v3.7.4, seeds 1 to 4 on this machine, all PASS. The cut target was `node_0`, `node_0`, `node_1`, and `node_2`. Each read came from a different member and included that leader's id (`leader_id`) and the cut target (`cut_target`). `links_cut` was 4 and `trigger_fired` was true. A saved seed-1 run is `examples/etcd/bundles/pass`.

Runnable scenarios live under [`examples/`](../examples/).

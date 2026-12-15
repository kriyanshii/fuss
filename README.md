[![Go Reference](https://pkg.go.dev/badge/github.com/kriyanshii/fuss.svg)](https://pkg.go.dev/github.com/kriyanshii/fuss) [![Codecov](https://codecov.io/gh/kriyanshii/fuss/graph/badge.svg)](https://codecov.io/gh/kriyanshii/fuss)

# fuss

Test a real distributed system against a documented guarantee. Define the cluster, fault, and check in one scenario file, then replay the run.

fuss is zero-root fault injection for unmodified binaries: a userspace TCP partition proxy, Porcupine linearizability testing in Go, and a GitHub Actions CI composite action. No root, no iptables, and no JVM.

How a checker can report a pass that the history does not support: [Three ways chaos tests lie](https://kriyanshii.github.io/blog/three-ways-chaos-tests-lie/).

Your own binary: [Test Your Own Distributed Binary in 5 Minutes](docs/quickstart.md).

The v1.0.0 contract for exit codes, `-json` fields, failure bundles, and accepted YAML keys is [STABILITY.md](STABILITY.md).

### v0.9.0

- **`run_command` nemesis:** Runs a target's own command during the fault window and, when `heal_cmd` is set, the paired restore after `duration`. `on_error` is `record` (default) or `fail_trial`. Shrink and replay keep an inject and its heal as one unit.
- **`fuss shrink -attempts` (default `3`):** Sequential replays of each candidate schedule. `-attempts=1` is the fast deterministic check. Exit `0` when the shrunk bundle is written, `1` when the baseline verdict is not reproduced, `2` for invalid flags and setup/I/O errors (for example `-attempts` less than 1, or the bundle cannot be loaded). `SIGINT`/`SIGTERM` cancel shrink with cleanup and exit `130`/`143`, matching live multi-seed runs. The top-level flag for `-shrink-bundle` and `-auto-shrink` is `-shrink-attempts` (default `3`).
- **Cold-triage addresses:** `evidence.topology` records `client_proxy_addr` and `peer_proxy_addr`. `op_excerpt[].node_id` names the node for an operation target.
- **`power_cut` removal telemetry:** each cut's detail includes `removed_inodes`, counting unsynced directory removals, unlinks, and overwrite renames still in the crashfs journal.
- **rqlite membership:** [`examples/rqlite/rqlite-membership.yaml`](examples/rqlite/rqlite-membership.yaml) demotes a voter with `POST /demote` and restores it with `POST /promote`. `fault_action_fired` for `run_command` requires a successful inject (`exit_code` 0, not timed out). Five seeds from seed 1, `examples/rqlite/rqlited` v10.8.1, local v0.9.1 re-run: exit 0 in 221.82s. Seeds 1–5 `PASS`. Summary `acks` 3936 (`788`, `727`, `847`, `788`, `786`). `porcupine`, `set`, `eventually_available`, and `fault_action_fired_run_command` each hit 5.

### v0.7.0

- **Parallel multi-seed runner (`-jobs N`, default `1`):** Runs up to `N` seeds concurrently with identical per-seed RNG derivation and deterministic seed-ordered output. Ephemeral topology ports (`base: 0`, `client_base: 0`) are reserved per trial and released after teardown, fixed-port configs serialize automatically, and `SIGINT`/`SIGTERM` cleanly tears down all active topologies and FUSE mounts (exiting `128 + sig`).
- **Automatic shrinking (`-auto-shrink`, default `false`):** Delta-debugs the first correctness failure in seed order (capped to one failing seed under `-jobs > 1`), saves the minimized bundle under `<trial-dir>/minimized/`, and prints a `-replay-bundle` reproducer command in the summary without masking the original failure verdict or exit code.
- **Default process-group teardown (`Setpgid: true`):** Every Unix topology node starts in its own process group (`-pgid` `SIGTERM` with `SIGKILL` fallback and process-group drain) so shell wrappers and backgrounded child processes cannot leak as orphans, backed by per-trial leftover process auditing.
- Builds on v0.6.0: rootless Linux `power_cut` durability testing (`topology.crash_fs: true`, `scope: single|majority|all`), native `resp_kv` and `min_ok`, `-shrink-bundle <dir>`, `vcas`, `bank` (`history.CheckBank`), and zero-Go GitHub Actions (`kriyanshii/fuss@v0.7.0`).

## Zero-root, CI-native fault injection

fuss tests unmodified distributed system binaries under reproducible network and process faults on a laptop or in standard CI, without root, iptables, Docker-in-Docker, or a JVM/Clojure setup.

It does not replace a full-stack deterministic hypervisor like [Antithesis](https://antithesis.com/) (target goroutines, clocks, and disk I/O remain non-deterministic), nor does it replace multi-host [Jepsen](https://github.com/jepsen-io/jepsen) clusters. Instead, fuss gives you a single static Go binary for seeded, reproducible black-box fault injection with built-in [Porcupine](https://github.com/anishathalye/porcupine) linearizability checking and failure bundles.

### What fuss provides

- **Zero-root L4 chaos proxy** (`proxy/`): Routes peer-to-peer and client-to-node (`client_via_proxy: true`) TCP traffic in userspace using PID-attributed sockets (`per_node_owned`). Supports reset (close + refuse), blackhole (discard bytes so peers hit read deadlines, closing dirty sockets on Heal()), and degraded (seeded one-way latency, jitter, and chunk drops) with independent direction (`both`, `inbound`, `outbound`) and byte flow (`both`, `a_to_b`, `b_to_a`).
- **Composable YAML nemesis:** Runs a seeded schedule (warmup → weighted `isolate_node`, `isolate_client`, `partition_halves`, `cut_link`, `kill_node` + restart, `power_cut` on Linux rootless FUSE, `pause_node`, `heal_all` → mandatory `heal_all` + `quiet_period` + ready re-probe) while concurrent `http_kv`, `resp_kv` (native Redis/RESP2), or `exec_op` workers hammer the cluster.
- **Unified histories and [Porcupine](https://github.com/anishathalye/porcupine) traces:** Records client operations (`ok`, `fail`, and open-ended `info` timeouts) in `history.jsonl` and Jepsen-compatible `history.edn` on the same monotonic `scheduleStart` clock as `nemesis_events.json`. Any `NONLINEARIZABLE` or checker-timeout run automatically emits `porcupine.html`.
- **Property telemetry (ALWAYS / EVENTUALLY / SOMETIMES)** enforces safety (`porcupine`, `set`, `bank`) and post-recovery liveness (`eventually_available` with consecutive streak `n` and/or total successes `min_ok`, and opt-in `all_nodes_ready: true`, which requires every node in `topology.nodes` to pass `topology.ready` with `FUSS_NODE_ID` set before the recovery deadline; a node that is still unready fails the trial and names that node). A run reports `UNMET_SOMETIMES` when a required observation falls short of `min_hits`.
- **CI-ready failure bundles:** `-save-failed-bundle <dir>` captures `history.jsonl`, `history.edn`, `nemesis_events.json`, `porcupine.html`, `target.log`, `scenario.yaml`, `bundle.json`, and `triage.json` under `<dir>/seed-<seed>/` for any non-PASS trial, ready for `-replay-bundle`. `triage.json` is also written for a failing `-save-bundle` and for shrink output. Its `replay_command` is `fuss -replay-bundle .`, run from that bundle directory. The schema is in `skills/fuss/CONFIG.md`. `-save-bundle` still records one seed, so `-n` must be 1.

### Verified runs on real systems

| Target | Scenario | Faults exercised | Fuss verdict | What it showed |
| --- | --- | --- | --- | --- |
| [etcd v3.7.4](https://github.com/etcd-io/etcd) | `etcd-serializable.yaml` | blackhole and reset (`client_via_proxy`) | `NONLINEARIZABLE` (`porcupine.html`) | Documented stale reads on a partitioned minority under a serializable range |
| [etcd v3.7.4](https://github.com/etcd-io/etcd) | `etcd-linearizable.yaml` | blackhole and reset (`client_via_proxy`) | `PASS` | Linearizable reads block or time out (`info`) rather than returning stale data |
| [etcd v3.7.4](https://github.com/etcd-io/etcd) | [`etcd-power-cut.yaml`](examples/etcd/etcd-power-cut.yaml) (`scope: all`, `-n 3`, Linux FUSE) | simultaneous 3-node `power_cut` (`--wal-dir` on `crashfs`) | 3/3 `PASS` | `1,083` / `1,073` / `1,091` `acks`; `dropped_files=3`, `dropped_bytes=0` per cluster cut (`fsync`ed WAL preserved every acknowledged write) |
| [nats-server v2.15.3](https://github.com/nats-io/nats-server) JetStream KV | [`nats-kv-power-cut.yaml`](examples/nats-kv/nats-kv-power-cut.yaml) (`scope: all`, `-n 3`, Linux FUSE) | simultaneous 3-node `power_cut` (`allow_direct: false`, default 2m `sync_interval`) | 3/3 `NONLINEARIZABLE` | Reproduces NATS's known default 2-minute `sync_interval` behavior (Jepsen / [nats-server#7564](https://github.com/nats-io/nats-server/issues/7564)), not a new bug. `88` `acks` before cut 1; cut 1 dropped 37 dirty files / 37.8–41.6 KB (47.5–51.2 KB total per seed), losing acknowledged writes across the cluster outage (`porcupine` 0/3, `set` 0/3; single-node `power_cut` passed 3/3 via surviving 2-node quorum) |
| [otoolep/hraftd](https://github.com/otoolep/hraftd) | `hraftd.yaml` (`-n 5`) | blackhole, `partition_halves`, `kill_node` | 3× `NONLINEARIZABLE`, 2× `UNKNOWN` (`nodes_not_ready`) | Uncoordinated local GET stale reads, and a follower `-join` restart that is not ready when node 0 is down |
| [rqlite v10.7.4](https://github.com/rqlite/rqlite) | `rqlite-http.yaml` | `kill_node` (`fault_during_inflight` hit) | `PASS` | The seed recovered and the HTTP history stayed linearizable |
| [rqlite v10.7.4](https://github.com/rqlite/rqlite) | `rqlite-stress.yaml` (`-n 50`) | blackhole `isolate_node`, degraded isolate, `partition_halves`, `pause_node`, `kill_node` | 49 `PASS`; seed 9 `UNAVAILABLE` | `acks` 18531. `porcupine` 50/50, `set` 50/50, `eventually_available` 49/50. `fault_during_inflight` 50/50, `isolate_node` 49/50, `pause_node` 43/50, `kill_node` 40/50 |
| [rqlite v10.8.1](https://github.com/rqlite/rqlite) | [`rqlite-membership.yaml`](examples/rqlite/rqlite-membership.yaml) (`-n 5`) | `run_command` `POST /demote` then `POST /promote` | 5/5 `PASS` | `acks` 3936 in 221.82s. Seeds 1–5: `788`, `727`, `847`, `788`, `786`. `porcupine` 5/5, `set` 5/5, `eventually_available` 5/5, `fault_action_fired_run_command` 5/5 |
| [nats-server v2.15.3](https://github.com/nats-io/nats-server) JetStream KV | `nats-kv.yaml` (`-n 5`) | `isolate_node` blackhole, `partition_halves` reset, `kill_node` | seeds 1, 2, 4 `PASS`; seeds 3, 5 `NONLINEARIZABLE` | Default `AllowDirect`. `porcupine` hits 3, `passed` false. Repro for [nats-server#6557](https://github.com/nats-io/nats-server/issues/6557) |
| [nats-server v2.15.3](https://github.com/nats-io/nats-server) JetStream KV | `nats-kv-no-direct.yaml` (`-n 5`) | same | seeds 1, 3, 4, 5 `PASS`; seed 2 `UNAVAILABLE` | `allow_direct: false`. `porcupine` hits 5, `passed` true. `eventually_available` hits 4, `passed` false |
| [nats-server v2.15.3](https://github.com/nats-io/nats-server) JetStream KV | `nats-kv-no-direct-isolate.yaml` (`-n 10`) | `isolate_node` blackhole only | 5 `PASS`, 3 `UNAVAILABLE`, 2 `NONLINEARIZABLE` | `acks` 3025. `porcupine` hits 8, `passed` false. `set` 10/10. Same `#6557` isolate |
| [oxia v0.18.0](https://github.com/oxia-db/oxia) | `oxia.yaml` | `cut_link`, `isolate_node`, `kill_node`, `pause_node` | seed 4 (`warn`) `NONLINEARIZABLE`; seeds 1–10 at `info` `PASS`; seed 20 (`info`) `NONLINEARIZABLE` | Stale `get` from an unfenced old leader after the new term's leader had committed a newer `put`. Warn seed 4: `acks` 288. Info seeds 11–30: 17 `PASS`, seed 20 `NONLINEARIZABLE`, seeds 18 and 29 `UNAVAILABLE` |
| [Nomad v2.1.1](https://github.com/hashicorp/nomad) | [`nomad-vars`](examples/nomad-vars/nomad-vars.yaml) (`-n 10`) | `cut_link`, `isolate_node`, `kill_node`, `pause_node`, `heal_all` | 10/10 `PASS` | 4,049 `acks`, `porcupine` 10/10, `set` 10/10 |
| [Dgraph HA](https://github.com/dgraph-io/dgraph) | [`dgraph-ha`](examples/dgraph/dgraph-ha.yaml) (`-n 10`) | `cut_link`, `isolate_node`, `kill_node`, `pause_node`, `heal_all` | 10/10 `PASS` | 2,577 `acks`, `porcupine` 10/10, `set` 10/10 |
| [OpenBao v2.7.3](https://github.com/openbao/openbao) | [`openbao-forward`](examples/openbao/openbao-forward.yaml) (`-n 30`) | `cut_link`, `isolate_node`, `kill_node`, `pause_node`, `heal_all` | 23 `PASS`, 7 `UNAVAILABLE`, 0 `NONLINEARIZABLE`, 0 `LOST WRITE` | 6,160 `acks`, `porcupine` 29/30 (seed 11 timed out), `set` 30/30 |
| [openraft raft-kv-rocksdb v0.10.2](https://github.com/databendlabs/openraft) | `openraft-rocksdb.yaml` (`-n 10`) | `cut_link`, `isolate_node`, `kill_node` | 10 `PASS` | `porcupine` 10/10, `set` 10/10. Writes use `POST /write`. Reads use `POST /linearizable_read` |
| [SeaweedFS](https://github.com/seaweedfs/seaweedfs) `weed` 4.55 | `seaweedfs.yaml` (`-n 5`) | `isolate_client` on the filer, `kill_node` and `pause_node` on the other masters and volumes | seeds 1, 3, 4, 5 `PASS`; seed 2 `UNKNOWN` | One filer on node 0, volume replication `001`. `set` hits 5, `passed` true. `porcupine` hits 4, `passed` false |
| [cache-cat](https://github.com/nasuiyile/cache-cat) | [`cache-cat.yaml`](examples/cache-cat/cache-cat.yaml) (`-n 10`) | `pause_node`, `kill_node`, `heal_all` | 10/10 `PASS` | 1,245 `acks`, `porcupine` 10/10, `set` 10/10, `eventually_available` (`min_ok: 5`) 10/10 |
| [Minikv v2.0.2](https://github.com/whispem/minikv) | [`minikv.yaml`](examples/minikv/minikv.yaml) (`-n 10`) | `cut_link`, `isolate_node`, `kill_node`, `pause_node`, `heal_all` | 10/10 `PASS` | 2,214 `acks`, `porcupine` 10/10, `set` 10/10 |
| [Uhaha kvdb](https://github.com/tidwall/uhaha) | [`uhaha.yaml`](examples/uhaha/uhaha.yaml) (`-n 10`) | `cut_link`, `isolate_node`, `kill_node`, `pause_node`, `heal_all` | 10/10 `porcupine` & `set` | 745 `acks`, `porcupine` 10/10, `set` 10/10 |

These results cover the listed scenarios, seeds, and faults. The etcd serializable result reproduces documented stale reads. The NATS and Oxia runs reproduce previously reported behavior. [nats-server#6557](https://github.com/nats-io/nats-server/issues/6557), [nats-server#7564](https://github.com/nats-io/nats-server/issues/7564), [oxia#1458](https://github.com/oxia-db/oxia/issues/1458), [oxia#1909](https://github.com/oxia-db/oxia/issues/1909)

The hraftd counts come from a five-seed sweep. In the `rqlite-http.yaml` trial, `kill_node` fired and `isolate_node` was not drawn. The NATS five-seed runs used the quiet recheck with `${port_monitor}`. The Oxia warn run covered seeds 1–10. The info runs covered seed 4 alone, then seeds 1–10 and 11–30. OpenBao seed 11 returned `UNAVAILABLE` and its linearizability check remained undecided. SeaweedFS saved a Porcupine trace for seed 2's `UNKNOWN` verdict.

## Trophy Case

The 10/10 `-replay-bundle` gate applies from [IceFireDB#1082](https://github.com/IceFireDB/IceFireDB/issues/1082) onward. [netsy#12](https://github.com/netsy-dev/netsy/issues/12) was filed before bundle replay existed and has no recorded replay count, so it stays in this table without one. A later finding that does not replay 10 of 10 stays out.

| Target | Scenario | What it showed |
| --- | --- | --- |
| [netsy](https://github.com/netsy-dev/netsy) revision `91a4e41`, [netsy#12](https://github.com/netsy-dev/netsy/issues/12) | [`netsy-partition-kill.yaml`](examples/netsy/netsy-partition-kill.yaml) | `isolate_node` blackhole and `kill_node` with a 25s restart delay. `WaitForFirstElection` overwrote the Elector's `PeerAdvertiseAddr` with its HTTPS election address, so follower peer gRPC heartbeats failed with HTTP 404. |
| [IceFireDB 1.0.0-rc.1](https://github.com/IceFireDB/IceFireDB) (`55ef6acf`), [IceFireDB#1082](https://github.com/IceFireDB/IceFireDB/issues/1082) — fixed in [PR #1083](https://github.com/IceFireDB/IceFireDB/pull/1083) | [`icefiredb-p1-single.yaml`](examples/icefiredb/icefiredb-p1-single.yaml), [`icefiredb-powercut-all.yaml`](examples/icefiredb/icefiredb-powercut-all.yaml) | Missing parent-directory `fsync` on Raft storage initialization dropped unsynced directory entries under `crashfs` power cuts (`NONLINEARIZABLE`, `dropped_dir_ops=9` on `55ef6acf`, wiping the Raft store back to `index=0 servers=[]`). Fixed in merged [PR #1083](https://github.com/IceFireDB/IceFireDB/pull/1083) (`fb09fa23`) by [@BlockCraftsman](https://github.com/BlockCraftsman); verified 10/10 `-replay-bundle` `PASS` against the baseline failure bundle, 5/5 `PASS` single-node (`1,384` acks), and 5/5 `PASS` 3-node correlated all-node power cuts (`510` acks). |
| [OpenBao v2.7.3](https://github.com/openbao/openbao) (`0439ef58`, unpatched on `main` `ea93649`), [openbao#4690](https://github.com/openbao/openbao/issues/4690) (filed) | [`openbao-powercut-all.yaml`](examples/openbao/openbao-powercut-all.yaml) | Missing parent-directory `fsync` in Integrated Storage (`internal/physical/raft`) drops newly created Raft directories and `bbolt` entries on power cut (`dropped_files=0`, `dropped_dir_ops=5`/node), resetting `bao operator init` clusters to `HTTP 501` / `initialized: false` and triggering 10/10 split-brain (`cluster_id` fork, `HTTP 404 {"errors":[]}`) under declarative `initialize`. Filed upstream. |

## Other upstream reports

[t4 v1.7.0](https://github.com/t4db/t4) leader disk loss is not in the Trophy Case. Replay diverged at 6/10. The write-up is [notes/t4-leader-wipe-findings.md](notes/t4-leader-wipe-findings.md), filed as [t4#484](https://github.com/t4db/t4/issues/484).

## Found in the wild

- **[dagucloud/dagu#3295](https://github.com/dagucloud/dagu/pull/3295)**: Crash testing with `fuss` surfaced admission rollback and leftover run-lock handling issues under failure. Addressed in PR #3295 with a rollback guard on acknowledged admissions, skipping the run lock when an admission is already acknowledged, and updated retry messaging for leftover locks.
- **[nats-server#7564](https://github.com/nats-io/nats-server/issues/7564)** (reproduction): `power_cut` (`scope: all`, Linux FUSE as `nobody`) reproduced NATS's known default 2-minute `sync_interval` behavior (3/3 `NONLINEARIZABLE` on `nats-server` v2.15.3), contrasting with `etcd` v3.7.4 (`--wal-dir`, 3/3 `PASS`, 0 B dropped).
- **[oxia-db/oxia#1909](https://github.com/oxia-db/oxia/issues/1909)** (reproduction): Internal gRPC `blackhole` partitions (`cut_link`, `isolate_node`, `kill_node`, `pause_node` in [oxia.yaml](examples/oxia/oxia.yaml)) produced `NONLINEARIZABLE` on `oxia` v0.18.0 (seed 4 at `warn`, seed 20 at `info`), where an unfenced old leader served a stale `get` (`v3-88`) 35 ms after a newer `put` (`v3-91`) returned `ok` on the new term leader (related to [oxia#1458](https://github.com/oxia-db/oxia/issues/1458); see [deposed-leader stale reads](docs/deposed-leader-stale-reads.md)).

## Faults Fuss can inject

### Network faults

Network actions affect TCP traffic routed through Fuss proxies. Enable `topology.peers.via_proxy` for peer links or `topology.client_via_proxy` for client links.

| Action | Effect |
| --- | --- |
| `isolate_node` | Faults the peer links to and from one node, as selected by `direction`. |
| `isolate_client` | Faults the client proxy for one node and leaves its peer links up. |
| `isolate_object_store` | Faults one node's proxy in front of `topology.object_store.upstream`. Peer links and client links stay up. |
| `partition_halves` | Splits the nodes into a seeded minority and the remaining nodes, then faults peer links between the groups. |
| `cut_link` | Faults the selected peer paths between `from` and `to`. Other peer and client links stay up. Use `per_pair` or `per_node_owned` for pair selection. |
| `heal_all` | Restores healthy forwarding on all peer and client proxies. Healing closes sockets that discarded bytes during a blackhole. |

- **`mode`** selects the behavior. A two-way `reset` closes open sockets and refuses new ones. `blackhole` discards bytes while leaving sockets open. `degraded` applies latency, seeded jitter, or seeded drops of forwarded byte chunks.
- **`direction`** selects which peer links receive the fault. For `cut_link`, `outbound` picks `from` → `to`, `inbound` picks `to` → `from`, and `both` picks both links.
- **`flow`** selects the byte direction on each chosen link. `a_to_b` is dialer to upstream, `b_to_a` is upstream to dialer, and `both` is the default. On a shared `per_node_owned` proxy, a source-specific `reset` closes and refuses whole sockets for that source. Use `blackhole` or `degraded` for a one-way fault there.

### Process faults and file triggers

| Action or trigger | Effect |
| --- | --- |
| `kill_node` | Sends `SIGKILL` to one node and restarts it after `restart_delay`. Omit the delay for an immediate restart. |
| `pause_node` | Sends `SIGSTOP` to the targeted node process group(s) (`-pgid`, `scope: single`, `majority`, or `all`) to simulate GC pauses or VM stalls, and schedules `SIGCONT` after `pause_duration` (default `2s`). `heal_all`, end-of-schedule recovery, and teardown resume paused nodes immediately. |
| `fault.after.file` | Waits until a file matches the configured glob and contains the marker, then applies the one-shot `fault.isolate` or `fault.pause`. |
| `kill.at: file` | Uses the matching file and marker to time the trial's `SIGKILL`. For a topology, this ends the runner's hold process so the trial can enter its check. Use `kill.at: delay` for a seeded delay. |

For node-targeted nemesis actions, set `target` to an explicit index such as `"0"` or `node_0`, use `random` for a seeded draw, or use `leader` with a `node_file` on the action or nemesis. `cut_link` takes these selectors in `from` and `to`. A one-shot isolate can use a fixed `node` or read the target from `node_file` when its trigger fires.

### Membership commands

`run_command` execs `cmd` directly (no shell unless `cmd` starts one). `target` is `random`, `none`, or a node id such as `node_1`. The default `on_error` is `record`: a non-zero exit is stored on the nemesis event and the trial continues. `fail_trial` aborts the nemesis. `timeout` defaults to `10s`.

`heal_cmd` requires `duration` greater than zero. Fuss runs `heal_cmd` for the same target after that hold. Replay fires the recorded inject and heal in order. Shrink drops or keeps that pair together.

The process receives `FUSS_PHASE` (`inject` or `heal`), `FUSS_TARGET_ID`, `FUSS_TARGET_INDEX`, `FUSS_TARGET_CLIENT_ADDR`, `FUSS_TARGET_CLIENT_PROXY_ADDR`, `FUSS_TARGET_PEER_ADDR`, `FUSS_TARGET_DATA_DIR`, `FUSS_ALL_CLIENT_ADDRS`, `FUSS_OTHER_CLIENT_ADDRS`, and `FUSS_OTHER_CLIENT_ADDR`. Client lists are direct client addresses in node-index order. `FUSS_OTHER_*` omits the target. `target: none` leaves the target fields empty.

```yaml
nemesis:
  actions:
    - type: run_command
      name: rqlite_demote_promote
      target: random
      duration: 4s
      timeout: 5s
      on_error: record
      cmd: ["/bin/sh", "-c", "curl -fsS -XPOST http://$FUSS_OTHER_CLIENT_ADDR/demote"]
      heal_cmd: ["/bin/sh", "-c", "curl -fsS -XPOST http://$FUSS_OTHER_CLIENT_ADDR/promote"]
```

The rqlite scenario loops `FUSS_OTHER_CLIENT_ADDRS` and follows a follower `301` with `curl -L --post301 --post302`, so the POST body reaches the leader. A bare `301` is not a successful demote.

[`rqlite-partition.yaml`](examples/rqlite/rqlite-partition.yaml) isolates a node. [`rqlite-membership.yaml`](examples/rqlite/rqlite-membership.yaml) uses the same cluster and workload and demotes one voter, then promotes it. Five seeds from seed 1 against `examples/rqlite/rqlited` v10.8.1 (local v0.9.1 re-run): exit 0, 221.82s, 5 `PASS`, summary `acks` 3936.

### Durability faults (Linux, rootless FUSE)

Enable `topology.crash_fs: true` to mount a per-node rootless FUSE crash filesystem (`/dev/fuse` + `fusermount3`/`fusermount`, no `sudo`) at each node's `${data_dir}`. See [internal/crashfs/README.md](internal/crashfs/README.md) for full semantics.

| Action | Effect |
| --- | --- |
| `power_cut` | Freezes the targeted mount(s), kills and drains each targeted node's process group, discards unsynced regular-file writes and truncations (bytes not persisted via `fsync`/`fdatasync` or `O_SYNC`/`O_DSYNC`), unfreezes, and restarts the node(s) after `restart_delay`. Opt-in `torn_writes: true` instead persists a seeded prefix of unsynced dirty sectors (`sector_size`, default 4096) and reports `torn_files` and `torn_bytes` when they are non-zero. |

- **`scope`** selects blast radius: `single` (default, one node via `target`), `majority` (`floor(N/2)+1` running nodes simultaneously), or `all` (all running nodes simultaneously, simulating a rack/cluster power outage).
- **Caveats (stated plainly):**
  - Unsynced directory entries roll back on a cut. Sync the parent directory after creating, replacing or removing a name. See the [crashfs model](internal/crashfs/README.md).
  - Cached write-through FUSE supports shared mappings and local file locks. A power cut drains the affected process groups, unmounts each old session, rolls back offline, and remounts before restart. See [crashfs](internal/crashfs/README.md) for mmap accounting.

### Not supported yet

Disk I/O errors (`EIO` injection), silent disk corruption, and writeback reordering are outside Fuss's fault model. Torn writes are opt-in on `power_cut` (`torn_writes: true`) for POSIX `write`/`fsync` WAL and block-file engines. Network faults are limited to the TCP traffic routed through its proxies.

## Which promise, which scenario

Pick a scenario that exercises the documented promise on the fault you care about. The last column shows what the check reports when it detects the indicated failure.

| Promise | Scenario | Check | Verdict on failure |
| --- | --- | --- | --- |
| An acknowledged write survives isolation of the leader. | [repkv planted bug](examples/repkv/repkv-bug.yaml) | Read the key from the surviving leader after a verified cut. See the [scenario walkthrough](examples/repkv/README.md#reading-repkv-bugyaml). | `LOST WRITE` |
| A linearizable read from a partitioned minority cannot return stale data. | [etcd linearizable reads](examples/etcd/etcd-linearizable.yaml) | Run Porcupine on the read and write history. | `NONLINEARIZABLE` |
| An old leader cannot serve stale reads after a new leader commits a write. | [Oxia](examples/oxia/oxia.yaml) | Run Porcupine across operations on the old and new leaders. | `NONLINEARIZABLE` |
| Operations succeed again after faults heal and nodes recover. | [rqlite stress](examples/rqlite/rqlite-stress.yaml) | Require the configured streak of successful calls during `quiet_period`. | `UNAVAILABLE` |
| An acknowledged write survives a process crash and restart. | [toykv process crash](examples/toykv/toykv.yaml) | Read each acknowledged key after restart. | `LOST WRITE` |
| A completed human task resumes its workflow exactly once. | [Dagu human task](examples/dagu/human.yaml) | Count downstream starts and check the run's status and queue entry. | `DOUBLE-RESUME`, `STRANDED`, or `NO-RESUME` |
| An acknowledged write survives a storage device error or corruption. | n/a | n/a | n/a |
| An acknowledged write survives sudden power loss (unsynced writes discarded, Linux FUSE). | [etcd WAL control](examples/etcd/etcd-power-cut.yaml) / [NATS JetStream KV](examples/nats-kv/nats-kv-power-cut.yaml) | Run Porcupine and `set` after `power_cut` (`scope: single`, `majority`, or `all`). | `NONLINEARIZABLE` or `LOST WRITE` |

## Verdicts

Each seed gets a verdict for its configured check. `UNKNOWN` means the trial could not establish the result.
See the [verdict reference](docs/verdicts.md) for meanings, reason codes, precedence, and `UNMET_SOMETIMES`.

## Quick example

```bash
# Run 5 seeded trials in parallel, save failing bundles, and auto-shrink the first correctness failure
./fuss -target-config examples/hraftd/hraftd.yaml -n 5 -seed 1 -jobs 4 -auto-shrink -save-failed-bundle ./runs/hraftd

# Inspect any failing seed's Porcupine timeline
open ./runs/hraftd/seed-1/porcupine.html

# Replay a saved or minimized bundle.
# Exit 0 means the replay matched the saved verdict. A fix that now
# returns PASS against a saved NONLINEARIZABLE bundle exits 1:
# "verdict PASS (), bundle NONLINEARIZABLE".
./fuss -replay-bundle ./runs/hraftd/seed-1

# Shrink a failure bundle to the smallest nemesis schedule that still fails.
# The source bundle is left unchanged. Output defaults to <bundle-dir>-shrunk.
# fuss shrink -attempts defaults to 3. -attempts=1 is one replay per candidate.
# Exit 0 writes the shrunk bundle, 1 means the baseline verdict did not reproduce,
# 2 is a setup error (-attempts less than 1, or the bundle cannot be loaded).
# SIGINT/SIGTERM exit 130/143 after cleanup (same as live multi-seed runs).
# -shrink-attempts is the top-level flag for -shrink-bundle and -auto-shrink.
./fuss shrink ./runs/hraftd/seed-1
./fuss shrink ./runs/hraftd/seed-1 -attempts=1 -out ./runs/hraftd/seed-1-min
./fuss -shrink-bundle ./runs/hraftd/seed-1 -shrink-attempts=1
```

Window of the seed-1 hraftd trace (`notes/runs/hraftd-seed1/porcupine.html`). Fuss verdict `NONLINEARIZABLE`. The red mark is Porcupine's first illegal linearization point.

![hraftd seed 1 Porcupine trace, first illegal linearization point](docs/hraftd-seed1-porcupine.png)

## Three nodes

repkv is a small replicated key-value store in this repository. Correct mode acknowledges a write only after a follower has it. Bug mode acknowledges first and replicates later.

```bash
git clone https://github.com/kriyanshii/fuss.git
cd fuss
go build -o fuss .
go build -o examples/repkv/repkv ./examples/repkv

./fuss -target-config=examples/repkv/repkv.yaml -seed=1 -n=10 -json
./fuss -target-config=examples/repkv/repkv-bug.yaml -seed=1 -n=10 -json
```

Correct mode prints `"verdict":"PASS"`. The check read the value from the surviving leader after Fuss applied the partition. Bug mode prints `"verdict":"LOST WRITE"`. That read succeeded, and the value was missing.

On this machine, seeds 1 to 10: correct mode 10 PASS, bug mode 10 LOST WRITE. Each trial's `-json` line carries `evidence.isolate` for the cut and `evidence.check.out` for the read. A correct-mode read looks like:

```
PASS read_from=node_1 leader=self after_cut=yes
```

A bug-mode read looks like:

```
LOST WRITE read_from=node_1 leader=self after_cut=yes value_missing=yes
```

`read_from` is `node_1` or `node_2`, the leader that remains after `node_0` is cut. A failed read is `UNKNOWN` with a reason (`examples/repkv/repkv-read-error.yaml`, 10 UNKNOWN on this machine, `reason=read_error`).

Replay the saved bug-mode failure from a clean checkout:

```bash
./examples/repkv/replay.sh
```

The command rebuilds Fuss and repkv, runs the saved scenario and seed, and prints the acknowledgement, the applied partition, and the read:

```
ack: key=1-0
cut: target=node_0 direction=both links_cut=4 trigger_fired=true
read: key=1-0 read_from=node_1 status=ok found=false
verdict: LOST WRITE
```

That block is a replay on this machine. Exit 0 means the new run showed those three facts, the read named the same key as the acknowledgement, and the verdict matched. repkv pins `node_0`, so the cut target must be the same node. An etcd scenario that writes the leader into `node_file` prints `saved=` and `replay=` targets. A different index still passes when that index was the leader before the cut.

## The same file, on rqlite and etcd

rqlite and etcd use the same shape: three processes, one acknowledged write, a symmetric partition, then a read from a new leader. rqlite cuts `node_0` after that node has reported itself leader. etcd writes the elected leader's name to `${dir}/leader_node` and Fuss cuts that member. Fuss writes `${dir}/isolate_applied.json` when the cut is applied. The scenario reads only after that file names the intended member with `trigger_fired` true and `links_cut` greater than 0. A timeout, a failed query, or a malformed body is `UNKNOWN` with a reason. `LOST WRITE` requires a successful read that shows the value is missing. If etcd's leader changes between the acknowledgement and the cut, the verdict is `UNKNOWN` and there is no post-cut read.

```bash
./fuss -target-config=examples/rqlite/rqlite.yaml -seed=1 -n=1 -json
./fuss -target-config=examples/etcd/etcd.yaml -seed=1 -n=1 -json
```

rqlite v10.7.4, seed 1, on this machine: `PASS read_from=node_2 raft_state=Leader after_cut=yes`. The write body was checked before the acknowledgement. Replaying `examples/rqlite/bundles/pass` printed `ack: key=1-0`, a 4-link cut of `node_0`, and `read: key=1-0 read_from=node_1 status=ok found=true`.

The checked example is [`examples/rqlite`](examples/rqlite). The live result and the control both read `${home}/result.txt`. A planted LOST WRITE line must be judged LOST WRITE, and a missing result file is UNKNOWN. Raft listens on `${addr_raft}` through the proxy. HTTP listens on `${addr_http}` and is not proxied.

etcd v3.7.4, seeds 1 to 4 on this machine, all PASS. The cut target was `node_0`, `node_0`, `node_1`, and `node_2`. Each read came from a different member and included that leader's id (`leader_id`) and the cut target (`cut_target`). `links_cut` was 4 and `trigger_fired` was true. A saved seed-1 run is `examples/etcd/bundles/pass`.

Save a run and replay it with the same bundle format:

```bash
./fuss -target-config=examples/rqlite/rqlite.yaml -seed=1 -n=1 -save-bundle=/tmp/rqlite-bundle
./examples/rqlite/replay.sh /tmp/rqlite-bundle
```

The bundle stores the scenario, the Fuss revision, the target version and checksum, the seed, the acknowledgement, the cut, and the read.

## What Fuss has shown so far

- repkv, seeds 1 to 10 on this machine: correct mode 10 PASS, bug mode 10 LOST WRITE, read-error mode 10 UNKNOWN. The PASS and LOST WRITE trials had an applied partition and a read from the surviving leader.
- rqlite v10.7.4, seed 1: PASS after a strong read from `node_2`, with the cut applied (`links_cut=4`).
- etcd v3.7.4, seeds 1 to 4: PASS after cutting the elected leader and reading the value from a survivor.

Limits, stated plainly:
- The rqlite fault is a symmetric isolate of `node_0` after that node has reported itself leader. rqlite still advertises one Raft address per node; `per_node_owned` tags the source process, so node 0's outbound heartbeats are refused and nodes 1 and 2 keep talking. There is no pause.
- The etcd fault is a symmetric isolate of whichever member acknowledged the write. Fuss reads that name from `${dir}/leader_node` when the trigger fires. The member id in the result is the id etcd assigned at startup.
- A `PASS` means the configured checks passed for the faults exercised in that trial.
- See [Found in the wild](#found-in-the-wild) for upstream issues surfaced or reproduced with Fuss.

Fuss is also a skill for Claude Code, Cursor, Codex, and Gemini CLI. The skill runs this same loop. People pick the promise and approve the check. Verdicts come from Fuss. See [Why the AI never judges](#why-the-ai-never-judges).

## Five minutes

Install needs Go 1.27.2 or newer.

```bash
go install github.com/kriyanshii/fuss@v1.0.0
```

Prebuilt Linux and macOS binaries, plus `checksums.txt`, are on the [GitHub Releases](https://github.com/kriyanshii/fuss/releases) page.

```bash
git clone https://github.com/kriyanshii/fuss.git
cd fuss
go build -o fuss .
go build -o toykv ./examples/toykv
```

Default toykv returns 200 before the write is on disk. `-adapter=toykv` loads
`examples/toykv/toykv.yaml`.

```bash
./fuss -adapter=toykv -seed=1 -n=10 -json
```

Each trial prints `"verdict":"LOST WRITE"` (exit 1). The `lost-write` control
must show `"ok":true` first.

Same binary with fsync on, so a 200 means the write is on disk
(`examples/toykv/toykv-fsync.yaml` passes `-fsync`):

```bash
./fuss -target-config=examples/toykv/toykv-fsync.yaml -seed=1 -n=10 -json
```

Each trial prints `"verdict":"PASS"` (exit 0).

Your binary: copy one YAML and point `-target` at it.

```bash
cp examples/toykv/toykv.yaml my.yaml
# edit args, health, workload, and check
./fuss -target-config=my.yaml -target=/path/to/your-binary -seed=1 -n=10 -json
```

Do not write into the target's data dir. Fuss does not. The demo server is
`examples/toykv/README.md`.

## In CI

Other repos can call this composite action from a workflow. Pin the release: `kriyanshii/fuss@v1.0.0` automatically downloads and SHA256-verifies the prebuilt GoReleaser binary on Linux and macOS (no Go toolchain needed, with `go build` fallback on branches/SHAs):

```yaml
    - uses: kriyanshii/fuss@v1.0.0
      with:
        config: path/to/your.yaml
        target: ./your-binary
        seed: "1"
        n: "10"
```

Every trial's `verdict` must match `expected-verdict` (default `PASS`). Set it
to lock in a known failure such as toykv's `LOST WRITE`.

The repository workflow also runs repkv on Linux and macOS: correct mode, bug mode, and a read that is forced to fail. The job checks the verdict, that the partition landed, and that a PASS or LOST WRITE read came from the surviving leader. The failed read must be UNKNOWN.

## Why the AI never judges

An agent running the skill can suggest promises to test, draft code and draft
reports. It never decides whether the target passed or failed. Every verdict
comes from Fuss's own check, printed in its `-json` output:

- **A verdict has to replay.** A seed replays the same fault, and the check
  reads the same evidence the same way each time. A model's answer can change
  between two runs on the same input, so it cannot be replayed or audited.
- **A check is proven before it is trusted.** Each check must first catch a
  known broken state (a control). If a control fails, Fuss runs no seeds and
  exits 3. There is no such test for a model's judgement.
- **Models misread logs with confidence.** A wrong count or an overstated
  claim reads just as convincingly as a right one. The check counts the log
  the same way every time.

People pick which promise to test and approve each check. The model helps
with the work around them; the code decides.

## Running

```bash
# Build
go build -o fuss .

# Test the fake adapter (no external binary needed)
./fuss -adapter=fake -n=5

# Harness controls (zombie and stranded) with no target binary
./fuss -self-check

# Three-node repkv (correct, then the lost-write bug)
./fuss -target-config=examples/repkv/repkv.yaml -n=10 -seed=1 -json
./fuss -target-config=examples/repkv/repkv-bug.yaml -n=10 -seed=1 -json

# Replay the saved repkv failure
./examples/repkv/replay.sh

# Test rqlite (YAML fixture; needs rqlited v10.7.4, see examples/rqlite)
./fuss -target-config=examples/rqlite/rqlite.yaml -n=1 -seed=1 -json

# Test etcd (YAML fixture; needs etcd v3.7.4, see examples/etcd)
./fuss -target-config=examples/etcd/etcd.yaml -n=1 -seed=1 -json

# Run tests
go test ./...
```

Add `-json` for one JSON line per trial, control and summary (seed, mode,
where the fault landed, verdict, evidence, trial dir) instead of the human
output. Without it, the output is unchanged.

`-junit-xml <path>` (v1.1.0) writes a JUnit XML report for GitHub Actions, GitLab, or Jenkins. Stdout and `-json` stay the same. The file is still written when fuss exits 1.

```bash
./fuss -target-config yours.yaml -n 10 -seed 1 -json -junit-xml junit.xml
```

### Docker (Linux FUSE / macOS)

The published multi-arch (`linux/amd64`, `linux/arm64`) image bundles `fuss` with `fuse3`/`fusermount3` and shell utilities (`bash`, `curl`, `jq`, `procps`):

```bash
# Quick harness self-check
docker run --rm --device /dev/fuse --cap-add SYS_ADMIN ghcr.io/kriyanshii/fuss:v1.1.0 -self-check

# Run a scenario with a bind-mounted workspace/binary and JUnit XML output
docker run --rm --device /dev/fuse --cap-add SYS_ADMIN -v "$PWD:/work" ghcr.io/kriyanshii/fuss:v1.1.0 -target-config /work/target.yaml -n 5 -junit-xml /work/report.xml
```

`--device /dev/fuse --cap-add SYS_ADMIN` is required only for `crashfs` `power_cut` scenarios, and lets macOS users run Linux `crashfs` power-cut tests inside Docker without native Linux FUSE.

To run the loop through an agent, see `skills/fuss/SKILL.md` and
`skills/fuss/INSTALL.md` (Claude Code: `/fuss <target and what to test>`).

Without `-target`, a YAML scenario uses `binary.default` or `binary.extra`
and stops with an error if that binary is not found. It prints the binary it
resolved to stderr at startup (`fuss: <target> = … (from …)`), so a run never
silently uses the wrong one. With no `-target-config` and no `-adapter`,
`-self-check` (the default) runs the zombie and stranded controls on the
built-in fake adapter and does not look up a target binary.

## Testing your own program

Copy `examples/toykv/toykv.yaml`, edit it with `skills/fuss/CONFIG.md`, and run:

```bash
./fuss -target-config yours.yaml -json
```

Or type `/fuss` in Claude Code and let it draft the config.

`kill.signal` is accepted in YAML and not read yet. Kills stay SIGKILL
(see `skills/fuss/CONFIG.md`). Optional scenarios live under `examples/`.

`notes/friction.md` records what real targets forced. `docs/war-stories.md` is the short account of the etcd splice and the repkv dirty read. A prediction written before a run stays local (`notes/*-prediction.md` is gitignored) unless an example README already links to one in the tree. The architecture notes are in `docs/roadmap.md`.

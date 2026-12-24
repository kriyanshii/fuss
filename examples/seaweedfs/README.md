# SeaweedFS

Three-node SeaweedFS cluster. Not run in CI. Install the `weed` binary and leave it unmodified.

```sh
# https://github.com/seaweedfs/seaweedfs
# Put the binary on PATH, or at examples/seaweedfs/weed.
go build -o fuss .
./fuss -target-config=examples/seaweedfs/seaweedfs.yaml -n=5 -seed=1 -save-failed-bundle /tmp/seaweedfs-runs -json
```

`-save-bundle` records one seed, so `-n` must be 1. `-save-failed-bundle <dir>` writes each non-PASS seed to `<dir>/seed-<seed>/`.

## What each node is given

The start command is `examples/seaweedfs/start-node.sh`. It writes two port files under the trial directory, creates `${data_dir}/volume` and `${data_dir}/master`, then `exec`s `weed server`. The shell is replaced, so the process Fuss starts is `weed`.

There is no `filer.toml`. With no store configured, `weed server` creates an embedded `leveldb2` at `${data_dir}/master/filerldb2`. That directory is per process. Three filers would be three metadata stores that subscribe to each other (`meta_aggregator`), not one shared backend. This file starts the filer only on node 0. Nodes 1 and 2 are `-filer=false`. The workload uses `${client_addr_0}`, that filer's HTTP proxy.

`peers.via_proxy` is not set. `per_node_owned` is refused unless peer traffic goes through the proxy, and master Raft does not. `proxy_mode` stays the default.

| Setting | Value |
| --- | --- |
| `-ip`, `-ip.bind` | `127.0.0.1`. `-ip` is the advertised host. `-ip.bind` is only the bind host. |
| `-master.port` | `${port_master}`. This is the HTTP listen port and the port in the membership address. |
| `-master.port.grpc` | `${port_master_grpc}`. This is the gRPC listen port and the gRPC port peers dial. |
| `-master.peers` | `127.0.0.1:${port_master}.${port_master_grpc}` for all three nodes. The `.grpc` suffix is how `weed` carries a gRPC port that is not derived from the HTTP port. |
| `-master.dir` | `${data_dir}/master`. Raft state and the embedded filer store live here. |
| `-master.defaultReplication` | `001` (one extra copy). An empty value is a single copy. |
| `-master.telemetry` | `false`. The default reports anonymous statistics to `master.telemetry.url`. |
| `-dir` | `${data_dir}/volume`. |
| `-volume.port`, `-volume.port.grpc` | `${port_volume}`, `${port_volume_grpc}`. Volume servers register these bind addresses with the master. |
| `-filer` | `true` on node 0, `false` on nodes 1 and 2. |
| `-filer.port` | `${client_port}` on node 0. Clients use `client_via_proxy` and `${client_addr_0}`. |
| `-filer.port.grpc` | `${port_filer_grpc}`. |
| `-filer.localSocket` | `${data_dir}/filer.sock`. |
| `-s3` | Not set. The filer HTTP handler is plain HTTP, not the S3 gateway. |

`-master.port` and `-master.port.grpc` are each a bind port and an advertise port. On `127.0.0.1`, splitting `-ip` from `-ip.bind` does not change the port other masters dial. After the cluster commits membership, masters dial the address stored from `-ip` and those ports, not a proxy listen address. Volume servers register the same way, and a filer fetches chunks from that volume URL. `isolate_node` and `partition_halves` are not in this file. They act on peer proxies and do not cut those dials.

The nemesis is what sits on the scored path. `isolate_client` (`blackhole` and `reset`) targets node 0, the filer HTTP proxy. `kill_node` (`restart_delay: 2s`) and `pause_node` (`pause_duration: 2s`) target nodes 1 and 2, the other master and volume processes. They do not restart the filer. `heal_all` is included. `properties.sometimes` watches `fault_action_fired` for `kill_node`.

Three masters are required: `weed` rejects an even peer count. Each process also runs a volume server, so replication `001` still has a second copy when one of nodes 1 or 2 is down.

Ready is `examples/seaweedfs/ready.sh`. Every node requires `GET /cluster/status` to contain `"Leader"` and `GET /vol/status` to list all three volume ports. Node 0 also requires filer `GET /healthz` to return 200. `/cluster/status` returns 200 before a leader exists and omits `Leader` until one is known. `/cluster/healthz` is 503 until then. The volume check is there so replication `001` has somewhere to place both copies before the workload starts.

## HTTP

The workload uses the filer file API. `/kv/${key}` is a path. It is not the filer gRPC KV service and not a bucket.

| Call | Request |
| --- | --- |
| Write | `PUT /kv/${key}` with the plain value as the body. A stored file is HTTP 201. |
| Read | `GET /kv/${key}`. The body is the file bytes, so the get has no `value_from`. |

A missing path is HTTP 404 (`ErrNotFound` in `GetOrHeadHandler`). `http_kv` records that get as `ok` with an empty value. Any other 4xx or 5xx on get is `fail`. A 5xx on put is `info`. A 4xx on put is `fail`.

`eventually_available` takes `n`, not `consecutive_ok`. `n: 5` is the quiet-window streak of `ok` operations. `rate: 20` is the same pace as the other `http_kv` examples.

## Limits

- The start script creates `${data_dir}/volume` and `${data_dir}/master` and writes port files under the trial directory before `exec`. It does not write those directories after `weed` is running. `weed` then creates `filerldb2` under node 0's master directory.
- Master and volume advertise addresses are the bind addresses. `kill_node` and `pause_node` target nodes 1 and 2. `isolate_client` targets node 0.
- A five-seed run of the earlier file, where every node ran a filer and clients used `${client_addrs}`, exited 1. Seed 2's verdict was `LOST WRITE` (evidence `acks` 36). **Reading:** `history.jsonl` does not record which filer accepted a call. The only `ok` put of `k0` was `v3-7` at return 12.2s. `kill_node` of node 0 was at 19.0s. Every later `ok` get of `k0`, including the three read-backs, returned `v4-2`. That value's put was `info`, and it returned at 2.4s. The read-backs were not HTTP 404. Seed 1's verdict was `NONLINEARIZABLE`. Its final read-backs matched the latest `ok` puts. Mid-history gets in `porcupine.html` are `<absent>`, which is the filer 404. That run's log shows three `filerldb2` directories, one per node.
- One `-n 5` from seed 1 of this file, `-save-failed-bundle /tmp/seaweedfs-runs-2`, exited 1. Seeds 1, 3, 4, and 5 were `PASS`. Seed 2 was `UNKNOWN`, evidence `acks` 121. Summary `acks` 125, `fail` 1, `pass` 4. `set` and `eventually_available` hits 5, `passed` true. `porcupine` hits 4, `passed` false. `porcupine.html` is `/tmp/seaweedfs-runs-2/seed-2/porcupine.html`. The `PASS` seeds printed evidence `acks` 1, the placeholder for a trial whose properties passed.
- No claim that a read of this single filer is linearizable, or that killing a volume server must produce a lost write. Porcupine scores the recorded history. Quote Fuss's `-json` verdict.

## Three-filer `meta_aggregator` convergence

[`seaweedfs-3filer.yaml`](seaweedfs-3filer.yaml) starts `weed master`, `weed volume`, and `weed filer` on `node_0`, `node_1`, and `node_2`. Each filer keeps a local `leveldb2` and subscribes to the other filers through `meta_aggregator`. `seaweedfs.yaml` is unchanged: that file still runs the filer only on node 0.

Build the stdlib worker before a live run. YAML load does not require that binary. Convergence and mid-run probes go through [`scripts/verify-convergence.sh`](scripts/verify-convergence.sh), which `exec`s it.

```sh
go build -o examples/seaweedfs/bin/seaweedworker ./examples/seaweedfs/worker
./fuss -target-config=examples/seaweedfs/seaweedfs-3filer.yaml -n=5 -seed=1 -strict-exit -json -save-failed-bundle /tmp/seaweedfs-3filer-failed
```

[`scripts/start-3filer.sh`](scripts/start-3filer.sh) writes `master_$i`, `volume_$i`, and `filer_$i` under the trial directory, waits until all three nodes have published those files, then `exec`s `weed server` with `-filer=true` and `-master.peers` listing all three HTTP.gRPC pairs. `peers.via_proxy` stays off: `-master.port` is both the bind port and the advertised Raft peer address. Client `pipe_kv` traffic uses `${client_addrs}`, the three filer HTTP proxies.

[`scripts/ready-3filer.sh`](scripts/ready-3filer.sh) requires a master `"Leader"`, all three volume ports in `/vol/status`, and that node's filer `GET /healthz`.

The worker records each acknowledged write as `<key> <value>` in `${dir}/acked_kv.txt`. A PUT is `ok` only on HTTP 2xx. HTTP 4xx is `fail`. HTTP 5xx, timeout, and disconnect are `info`. Ambiguous writes are not retried. CAS is GET then PUT, with the same outcome rules. `pipe_kv` read-back still uses the HTTP `workload.get` template.

`kill_node` (`restart_delay: 2s`) targets `"0"`, `"1"`, and `"2"`. `pause_node` (`pause_duration: 2s`) and `isolate_client` (`blackhole` on 0 and 1, `reset` on 2) target each filer endpoint. `properties.eventually` requires `all_nodes_ready: true`. `properties.sometimes` requires `fault_action_fired` for `kill_node`, `pause_node`, and `isolate_client`. There is no `porcupine` check.

Post-heal `check.convergence` runs the verifier against `${dir}/acked_kv.txt` and `${client_addr_0},${client_addr_1},${client_addr_2}`. The verifier reads every acknowledged key from all three filer HTTP endpoints. It exits non-zero when the ack log is empty, a key is missing on any filer, or payloads differ. Exit 0 prints per-filer key counts and SHA-256 digests. A mid-run `run_command` uses the same probe with `-allow-empty-acks`, because `run_command` argv is not template-expanded and the ack log may still be empty.

### Live findings

`weed` 4.55 was present at `examples/seaweedfs/weed`. One `-seed 1 -n 5 -strict-exit -json -save-failed-bundle /tmp/seaweedfs-3filer-sweep2` exited 1.

| Seed | Verdict | Label | Evidence `acks` | Convergence |
| --- | --- | --- | --- | --- |
| 1 | `FAIL` | `before-start` | 38 | `probe_failed` |
| 2 | `UNAVAILABLE` | `before-start` | 130 | `converged` |
| 3 | `PASS` | `before-start` | 128 | `converged` |
| 4 | `UNAVAILABLE` | `before-start` | 199 | `converged` |
| 5 | `PASS` | `before-start` | 180 | `converged` |

Summary `acks` 675, `fail` 3, `pass` 2, `inconclusive` 1. `set` hits 4. `eventually_available` hits 2. `all_nodes_ready` hits 5. `fault_action_fired` hits: `kill_node` 5, `pause_node` 4, `isolate_client` 5.

Seed 1 `check_reason` was `no_acknowledged_writes`. Triage: `set: no write succeeded`, and `eventually_available: quiet streak 2 (n=5), total ok 6`. The empty ack log made the post-heal probe fail for 30s.

Seeds 2 and 4 failed `eventually_available` after heal. Seed 2 quiet streak 1 (`n=5`), total ok 5. Seed 4 quiet streak 1, total ok 1. Both trials still converged: all three filers returned the same digest for the acknowledged keys.

An earlier five-seed run with `-save-failed-bundle /tmp/seaweedfs-3filer-failed` also wrote non-PASS bundles for seeds 1, 2, and 4. Seed 1 was `FAIL` / `no_acknowledged_writes`. Seeds 2 and 4 were `UNAVAILABLE` / `eventually_available`, with post-heal convergence `converged`.

`go run . shrink /tmp/seaweedfs-3filer-failed/seed-2` reduced the schedule to `kill_node` of `node_0` plus recovery `heal_all`. Shrink verification `repro_rate` 3/3. `go run . -replay-bundle /tmp/seaweedfs-3filer-failed/seed-2-shrunk -repeat 10 -json` reported verdict `UNAVAILABLE`, label `before-start`, `repro_rate` `10/10`. The same shrink and 10-replay of seed 4 also kept only `kill_node` of `node_0`, verdict `UNAVAILABLE`, label `before-start`, `repro_rate` `10/10`. Seed 1 shrink kept `kill_node` `node_0`, `pause_node` `node_2`, and `kill_node` `node_1`. Shrink verification was `0/3`. The 10-replay of that shrunk bundle was `0/10` (`PASS` 7, `UNAVAILABLE` 3).

### `seed-2-shrunk` `UNAVAILABLE`

`/tmp/seaweedfs-3filer-failed/seed-2-shrunk` is the recorded 10/10 trial. `summary.txt` is `UNAVAILABLE`. Triage failed check: `eventually_available: quiet streak 1 (n=5), total ok 1 (min_ok=0)`. `convergence.json` is `converged`: all three filers returned SHA-256 `a154a42316fb674fdb39e8b1f89358751d2a3401b1c239f618cacd8d8107a699` (264 bytes). Bundle topology marks every node `ready: true`. The only failed eventually check in triage is `eventually_available`.

The shrunk schedule is one `kill_node` of `node_0` at 25.036s (`restart_delay=2s`) and recovery `heal_all` at 29.001s. `eventually_available` scores calls whose start falls in `[heal, heal+5s)`, here `[29.001s, 34.001s)`. After heal, `pipe_kv` still uses `${client_addrs}`: filer proxies `127.0.0.1:23583` (`node_0`), `127.0.0.1:23585` (`node_1`), and `127.0.0.1:23587` (`node_2`). That quiet window has 23 calls: 1 `ok`, 17 `info`, 5 `fail`. All 11 puts in the window are `info`. The single `ok` is `GET k2` on `127.0.0.1:23587` at 29.614s. `node_0` proxy calls first return `connection reset by peer`, then `host op_timeout`. Surviving filer proxies `23585` and `23587` return `host op_timeout` (the 2s workload timeout). Process 0 read-backs at 36.262–36.407s succeed on all three filers for `k0`, `k1`, and `k2`.

`node_0` was the initial leader: `127.0.0.1:23565.23566 becomes leader` at 16:55:18.351. At 16:55:43.772, `node_1` and `node_2` see `masterClient failed to receive from 127.0.0.1:23565: ... EOF`. From 16:55:44.775 through 16:55:53.820, surviving volumes keep logging `Volume Server found a new master newLeader: 127.0.0.1:23565` and then `heartbeat to 127.0.0.1:23565 error: rpc error: code = Unknown desc = raft.Server: Not current leader`. Restarted `node_0` starts its master at 16:55:45.875 and its filer at 16:55:50.085. Until election, that filer's master client also logs `raft.Server: Not current leader`. `node_2` filer logs `.filer WaitUntilConnected still waiting for master connection (attempt 100)...` at 16:55:53.046 and 16:55:54.014. Node logs in this window do not contain `No free volumes`.

At 16:55:54.182, `node_1` logs `leader change event: 127.0.0.1:23565.23566 =>`. At 16:55:54.216, `127.0.0.1:23571.23572 becomes leader`. At 16:55:54.820 the new leader registers volumes `23573` and `23579`. At 16:55:54.947 it registers restarted volume `23567`. Trial shutdown begins at 16:55:55.695. The 5s quiet window therefore ends while the cluster is still following advertised leader `23565` and heartbeats still return `Not current leader`. Leader election and volume re-registration happen after that window. The later process-0 reads and the convergence probe run after election.

[`scripts/ready-3filer.sh`](scripts/ready-3filer.sh) waits until `GET /cluster/status` contains `"Leader"`, `GET /vol/status` lists all three volume ports, and that node's filer `GET /healthz` returns 200. It does not probe a successful volume heartbeat. Restart after `kill_node` does not wait for that ready command. Heal records recovery, then the 5s quiet window runs, then `all_nodes_ready` is rechecked. On this trial `all_nodes_ready` passed and `eventually_available` failed. The harness was left unchanged so the 10/10 `UNAVAILABLE` after `SIGKILL` of leader `node_0` stays visible.

`/tmp/seaweedfs-3filer-failed/seed-4-shrunk` shows the same post-`SIGKILL` sequence: `node_0` master restart at 17:50:29.401, filer `WaitUntilConnected` on `node_1` and `node_2`, and `127.0.0.1:20766.20767 becomes leader` at 17:50:39.935.

Filed as [seaweedfs#14305](https://github.com/seaweedfs/seaweedfs/issues/14305). Quote Fuss's `-json` verdict.

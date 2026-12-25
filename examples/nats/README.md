# nats (`pipe_kv` + JetStream KV)

Zero-dependency NATS wire-protocol `pipe_kv` worker and 3-node [`nats-server`](https://github.com/nats-io/nats-server) JetStream `R=3` scenarios. Leave the server binary unmodified. Not run in CI.

This harness is separate from [`examples/nats-kv`](../nats-kv/README.md), which drives the same server with the `nats` CLI and `exec_op`.

## Components

- [`worker/`](worker/): Pure Go standard-library `pipe_kv` `protocol: 1` worker. It speaks the NATS client protocol over TCP (`INFO` / `CONNECT` / `PING` / `PONG`, `SUB` / `PUB` / `HPUB` / `MSG` / `HMSG`) and keeps one multiplexed inbox subscription (`_INBOX.<rand>.*`). Server `PING` frames are answered with `PONG` in the reader loop.
  - Writes publish to `$KV.<bucket>.<key>` and wait for a JetStream `PubAck`. Compare-and-set sends `HPUB` with `Nats-Expected-Last-Subject-Sequence`. JetStream `err_code` `10071` is `"fail"`.
  - `-read-mode leader` (default) reads through `$JS.API.STREAM.MSG.GET.KV_<bucket>` on the stream Raft leader. `-read-mode direct` uses `$JS.API.DIRECT.GET.KV_<bucket>.$KV.<bucket>.<key>`. A missing key, `KV-Operation: DEL`/`PURGE`, or direct `Status: 404` is `"ok"` with `"found": false`.
  - Socket EOF, deadline exceeded, `503` no-responders, and JetStream quorum timeouts (`10008` / `10023` / `10077`) close the connection, fail over across `-endpoints`, and return `"info"`. Ambiguous writes are not retried.
  - `-ping` checks the handshake and `$JS.API.INFO`. `-verify-convergence` reads `/jsz?streams=true&raft=true` on all three monitors and every `-ack-log` key on all three client endpoints. An empty ack log, disagreeing stream leaders, an offline replica, a leader view that is not fully current, or a missing/divergent value exits non-zero. Every monitor must report a non-empty `meta_cluster.leader` and `meta_cluster.cluster_size` of 3. `meta_cluster.replicas` is checked only when present, because nats-server 2.12.1 followers omit that array. nats-server JSZ is observer-dependent: the stream leader reports every peer `current`, while a follower reports the leader `current` and may report the other follower as not current.
- Scenarios:
  - [`scenario_nats_partition.yaml`](scenario_nats_partition.yaml): `peers.via_proxy: true`, `proxy_mode: per_node_owned`, asymmetric `cut_link` (`blackhole`, `direction: outbound` and `both`) plus `pause_node`, linearizable `pipe_kv` (`-read-mode leader`), `porcupine`, and post-heal `check.convergence`.
  - [`scenario_nats_faults.yaml`](scenario_nats_faults.yaml): `kill_node` (including `node_0`) with restart, `pause_node`, and post-heal `check.convergence`.
  - [`scenario_nats_crashfs.yaml`](scenario_nats_crashfs.yaml): Linux `/dev/fuse` `crashfs` (`write_through`, `power_cut` + `torn_writes: true`, `sector_size: 4096`) plus `kill_node` on file-backed JetStream storage.
- Scripts:
  - [`scripts/start-node.sh`](scripts/start-node.sh): Writes per-node `nats.conf` and `exec`s `nats-server`.
  - [`scripts/ready.sh`](scripts/ready.sh): Worker `-ping`, then node 0 `-ensure-bucket` and the other nodes `-wait-bucket`.
  - [`scripts/verify-convergence.sh`](scripts/verify-convergence.sh): Post-heal probe. Convergence argv uses `${dir}`. NATS client ports and monitor ports come from `${dir}/nats_<i>` and `${dir}/monitor_<i>`, written by the start script, because `check.convergence` does not expand `${port_nats_<j>}` or `${port_monitor_<j>}`. `${client_addr_*}` is the HTTP read-back bridge, not the NATS port.

## Peer proxy: `cluster.listen` vs `cluster.advertise`

Each node binds `cluster.listen` on `127.0.0.1:${port_cluster}`. That port is the peer-proxy upstream (`peers.port_name: cluster`, `via_proxy: true`). The node advertises `${node_proxy_addr_i}`, its inbound `per_node_owned` proxy, so other servers dial through Fuss. `cluster.routes` lists the non-empty `${peer_addr_j}` proxy addresses.

`cut_link` selects a pair by source PID on that inbound proxy. The partition scenario uses `blackhole` so a one-way cut drops bytes and leaves the shared Raft sockets open.

NATS clients listen on `127.0.0.1:${port_nats}`. `${client_port}` is a stdlib HTTP bridge (`GET /kv/<key>`) used only for Fuss `set`/`porcupine` read-back, because `pipe_kv` workers are stopped before that HTTP read and the engine read-back path is HTTP. `client_via_proxy` fronts the bridge. The monitor port `${port_monitor}` is not proxied.

## Prerequisites

Install unmodified `nats-server` (this tree was written against v2.15.3) on `PATH` or pass `-target /path/to/nats-server`.

Build the worker from the repository root:

```sh
go build -o examples/nats/bin/natsworker ./examples/nats/worker
```

Remove the compiled binary after local runs:

```sh
rm -rf examples/nats/bin
```

## Running the scenarios

```sh
./fuss -target-config=examples/nats/scenario_nats_partition.yaml -n=5 -seed=1 -strict-exit -json -save-failed-bundle /tmp/nats-failed
./fuss -target-config=examples/nats/scenario_nats_faults.yaml -n=5 -seed=1 -strict-exit -json -save-failed-bundle /tmp/nats-failed
```

`-save-bundle` records one seed, so `-n` must be 1. Quote Fuss's `-json` verdict.

## Live findings

`nats-server` v2.15.3 was present at `/usr/local/bin/nats-server`. Partition and faults each ran `-seed 1 -n 5 -strict-exit -json`. Crashfs was not run on Darwin.

### Partition

`./fuss -target-config=examples/nats/scenario_nats_partition.yaml -seed 1 -n 5 -strict-exit -json -save-failed-bundle /tmp/nats-failed-partition` exited 1.

| Seed | Verdict | Evidence `acks` | Convergence |
| --- | --- | --- | --- |
| 1 | `NONLINEARIZABLE` | 277 | `converged` |
| 2 | `UNAVAILABLE` | 186 | `converged` |
| 3 | `PASS` | 270 | `converged` |
| 4 | `UNAVAILABLE` | 377 | `converged` |
| 5 | `PASS` | 296 | `converged` |

Summary `acks` 1406, `fail` 3, `pass` 2, `inconclusive` 0. `porcupine` hits 4. `set` hits 5. `eventually_available` hits 2. `all_nodes_ready` hits 5. `fault_action_fired` hits: `cut_link` 5, `pause_node` 5.

Seed 1 triage: `porcupine: history is not linearizable`, and `eventually_available: quiet streak 4 (n=5), total ok 14`. `summary.txt` first illegal op is process 21 `get` of `k1` returning `v22-52` after process 22 `put` of `v22-51` succeeded. The same history records process 22 `cas` of `k1` to `v22-52` as `fail` with `wrong last sequence: 56`. `./fuss -shrink-bundle /tmp/nats-failed-partition/seed-1 -json` wrote `/tmp/nats-failed-partition/seed-1-shrunk`. `./fuss -replay-bundle /tmp/nats-failed-partition/seed-1-shrunk -repeat 10 -json` reported `repro_rate` `0/10` (`PASS` 10). `./fuss -replay-bundle /tmp/nats-failed-partition/seed-1 -repeat 10 -json` also reported `repro_rate` `0/10` (`PASS` 10).

Seeds 2 and 4 failed `eventually_available: quiet streak 0 (n=5), total ok 0`. Both trials still converged. Shrink of each original schedule missed `UNAVAILABLE` in 3 attempts, so no shrunk bundle was written. `./fuss -replay-bundle /tmp/nats-failed-partition/seed-2 -repeat 10 -json` reported `repro_rate` `4/10` (`UNAVAILABLE` 4, `PASS` 6). The same 10-replay of seed 4 also reported `repro_rate` `4/10` (`UNAVAILABLE` 4, `PASS` 6).

### Faults

`./fuss -target-config=examples/nats/scenario_nats_faults.yaml -seed 1 -n 5 -strict-exit -json -save-failed-bundle /tmp/nats-failed-faults` exited 0.

| Seed | Verdict | Evidence `acks` | Convergence |
| --- | --- | --- | --- |
| 1 | `PASS` | 371 | `converged` |
| 2 | `PASS` | 437 | `converged` |
| 3 | `PASS` | 169 | `converged` |
| 4 | `PASS` | 389 | `converged` |
| 5 | `PASS` | 280 | `converged` |

Summary `acks` 1646, `fail` 0, `pass` 5, `inconclusive` 0. `porcupine`, `set`, `eventually_available`, and `all_nodes_ready` hits 5. `fault_action_fired` hits: `kill_node` 5, `pause_node` 5. Seed 2 `took_ms` was 36533, while wall clock from the first node start to the last restart was about 40 minutes.

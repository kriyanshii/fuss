# Oxia

Three-node [Oxia](https://github.com/oxia-db/oxia) cluster (v0.18.0) with one coordinator and one shard, replication factor 3, namespace `default`. Not run in CI. Leave the `oxia` binary unmodified.

```sh
# Source tag v0.18.0: https://github.com/oxia-db/oxia/releases/tag/v0.18.0
# CGO_ENABLED=0 go build -tags disable_trap -ldflags "-X main.version=0.18.0" -o examples/oxia/oxia ./cmd
# oxia version should print 0.18.0.
# Put the binary on PATH, or at examples/oxia/oxia.
go build -o fuss .
./fuss -target-config=examples/oxia/oxia.yaml -n=10 -seed=1 -save-failed-bundle /tmp/oxia-10 -json
```

Run that from the repository root. The start, ready, and `exec_op` commands use paths relative to the current directory.

`-save-bundle` records one seed, so `-n` must be 1. `-save-failed-bundle <dir>` writes each non-PASS seed to `<dir>/seed-<seed>/`.

## What the cluster is given

`examples/oxia/start-node.sh` writes `${dir}/coordinator/cluster.yaml` and `${dir}/coordinator/coordinator.yaml` on node 0, starts `oxia coordinator --sconfig` that file, and then `exec`s `oxia server` on every node. The shell is replaced so the data server owns its internal sockets (`per_node_owned`).

| Setting | Value |
| --- | --- |
| `--public-addr` | `127.0.0.1:${client_port}`. Clients use `client_via_proxy` and `${client_addrs}`. |
| `--internal-addr` | `127.0.0.1:${port_internal}`. `peers.port_name: internal` and `via_proxy: true`, so this is the peer-proxy upstream. |
| cluster `public` | `${client_addr_j}`, the client proxy. The coordinator publishes this as the address clients dial for that server. |
| cluster `internal` | `${node_proxy_addr_j}`, the inbound peer proxy. The coordinator and the other data servers dial this for fencing, term, and replication RPCs. |
| `--metrics-addr` | `127.0.0.1:0` on each data server, so three servers do not share port 8080. |
| `--data-dir` / `--wal-dir` | `${data_dir}/db` and `${data_dir}/wal`. `--wal-sync-data` stays at its default, `true`. |
| `--db-cache-size-mb` | `16`. |
| coordinator `metadata.file` | `${dir}/coordinator`, `configName: cluster.yaml`. Status is `cluster-status.json` in that directory. Coordinator metrics are disabled. Its own public and internal binds are `127.0.0.1:0`. |
| namespace | `default`, `initialShardCount: 1`, `replicationFactor: 3`. |

`proxy_mode` is `per_node_owned`. The data server binds the real internal port. Everything that dials the cluster `internal` address enters that node's peer proxy.

**Reading:** the coordinator sends `NewTerm`, `BecomeLeader`, `AddFollower`, and health RPCs to `DataServerIdentity.internal`. A leader opens its replication stream to `AddFollower.follower`, and that name is the member's `internal` address. Those dials are not the process's bind address. Pointing `internal` at `${node_proxy_addr_i}` while `--internal-addr` is the proxy upstream is the split the flags and the cluster file already have. A local check of v0.18.0 with TCP proxies on both `public` and `internal` accepted `oxia client put` and `oxia client get`.

The coordinator process is not a topology pid. Its connections on the peer proxy are untagged. `cut_link` blackholes only the tagged source, so a data server's replication to its peer is cut and the coordinator's dial to that same proxy stays up. `isolate_node` with `direction: both` applies the fault to the whole inbound proxy, so the coordinator's dials to that node are blackholed too, and the isolated node's own outbound dials are cut by source tag.

Node 0 is the only node that starts a coordinator. The script holds a fifo write end open across `exec`. When node 0's process exits, the reader kills the coordinator pid. `kill_node` of node 0 therefore stops the coordinator as well, and the restart starts a new coordinator on the same `cluster-status.json`. `pause_node` stops the data server only. The coordinator keeps running.

## Workload

`exec_op` runs `examples/oxia/kv-op.sh`, which calls `oxia client` with `--request-timeout 1500ms`:

| Op | Command |
| --- | --- |
| Put | `oxia --log-level error client --request-timeout 1500ms -a ${target} put ${key} ${value}` |
| Get | `oxia --log-level error client --request-timeout 1500ms -a ${target} get ${key}` |

`applyExecOp` maps a zero exit to `ok`. An empty get stdout is an absent value. A non-zero exit is `fail`. A command cancelled by the workload timeout is `info`.

The wrapper keeps that mapping for the outcomes the CLI does not already separate:

- `Error: key not found` exits 0 with an empty stdout, so Porcupine sees an absent read.
- A connection, timeout, or leader-unavailable error on `put` (`context deadline exceeded`, `context canceled`, `connection refused`, `connection reset`, `broken pipe`, `i/o timeout`, `timeout`, `no route to host`, `unavailable`, `node is not leader`, `not initialized`, `failed to retrieve the initial list of shard assignments`, `server preface`, `resource unavailable`, `transport is closing`) sleeps until Fuss cancels the process, so the status is `info`. The write may already be in the log.
- The same errors on `get` exit 1, so the status is `fail`.
- Any other non-zero exit stays `fail`.

Ready is a `put` of `fuss-ready` / `READY` and a `get` of that key through `${client_proxy}`. Fuss retries until the output contains `READY` or the 60s timeout.

`eventually_available` takes `n`, not `consecutive_ok`. `n: 5` is the quiet-window streak of `ok` operations.

## Nemesis

`cut_link` and `isolate_node` act on the peer proxies, which is the internal gRPC path (term fencing and replication). `cut_link` with `direction: both` drops both directions of one pair and leaves the third node reachable. `direction: outbound` drops only `from -> to`. `kill_node` (`restart_delay: 2s`) starts the data server again. On node 0 it also starts the coordinator again. `pause_node` is `pause_duration: 2s`. `heal_all` restores the links.

`properties.sometimes` watches `fault_during_inflight`, `info_ops_observed`, and `fault_action_fired` for `cut_link`, `isolate_node`, and `kill_node`.

## Ten seeds

`oxia` v0.18.0 at `examples/oxia/oxia`, from seed 1:

```sh
./fuss -target-config=examples/oxia/oxia.yaml -n=10 -seed=1 -save-failed-bundle /tmp/oxia-10 -json
```

Exit 1. Summary `pass` 9, `fail` 1, `acks` 3521. `porcupine` hits 9, `passed` false. `eventually_available` hits 9, `passed` false. `set` hits 10, `passed` true. `fault_during_inflight` and `info_ops_observed` each hit 10. `fault_action_fired_cut_link` hits 10. `fault_action_fired_isolate_node` and `fault_action_fired_kill_node` each hit 9. All three `sometimes` properties `passed` true (`min_hits` 1).

| Seed | Verdict | Acks |
| --- | --- | --- |
| 1 | `PASS` | 393 |
| 2 | `PASS` | 258 |
| 3 | `PASS` | 466 |
| 4 | `NONLINEARIZABLE` | 288 |
| 5 | `PASS` | 423 |
| 6 | `PASS` | 286 |
| 7 | `PASS` | 339 |
| 8 | `PASS` | 269 |
| 9 | `PASS` | 315 |
| 10 | `PASS` | 484 |

Seed 4 is the only non-PASS seed. Its `summary.txt` is at `/tmp/oxia-10/seed-4/summary.txt`. The first illegal operation is `get` `k0` `v4-78` `target=127.0.0.1:63846` `call_ns=30334225958` `return_ns=30362344792` `status=ok`. The newer `put` `k0` `v4-83` to `127.0.0.1:63848` had already returned `ok` at `return_ns=30019592042`. Quote the `-json` verdict.

## Limits

- The start script writes `cluster.yaml`, `coordinator.yaml`, and `coordinator.log` under the trial directory, and `coordinator.pid` there. It does not write the data-server WAL or database. The server creates `${data_dir}/db` and `${data_dir}/wal`.
- The coordinator is tied to node 0's process lifetime, as described above. A `kill_node` of node 0 is also a coordinator restart.
- Coordinator dials of the peer proxy are untagged. `cut_link` does not blackhole them. `isolate_node` does, because it faults the whole inbound proxy.
- No primary-source claim that reads stay linearizable under this nemesis, or that they must not. Porcupine scores the recorded history. Quote Fuss's `-json` verdict.

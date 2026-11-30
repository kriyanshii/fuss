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

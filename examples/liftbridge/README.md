# Liftbridge

Three-node [Liftbridge](https://github.com/liftbridge-io/liftbridge) cluster on `master` commit `f11b439570c315b0f81bf6b71c8a89babbc84741` (`fix(server): a server that lost its data doesn't vote until it has caught up`, 2026-12-02). One stream per key, replication factor 3, `min.insync.replicas` 2. Not run in CI. Leave the `liftbridge` binary unmodified.

The client is a separate module so Liftbridge is not added to the repository `go.mod`. Build it from a checkout of that same commit:

```sh
git clone https://github.com/liftbridge-io/liftbridge.git /tmp/liftbridge
git -C /tmp/liftbridge checkout f11b439570c315b0f81bf6b71c8a89babbc84741
cd /tmp/liftbridge
CGO_ENABLED=0 go build -o /tmp/liftbridge-bin .
cd examples/liftbridge/cmd/liftcli   # from the repository root, after the server build
go build -o /tmp/liftcli .
```

`go.mod` in that checkout says `go 1.27.4`. `examples/liftbridge/cmd/liftcli/go.mod` replaces `github.com/liftbridge-io/liftbridge/client/v3` with `/tmp/liftbridge/client`.

Run from the repository root. The start, ready, and `exec_op` commands use paths relative to the current directory.

```sh
go build -o fuss .
./fuss -target=/tmp/liftbridge-bin -target-config=examples/liftbridge/liftbridge-partition.yaml \
  -seed 1 -n 5 -save-failed-bundle /tmp/liftbridge-part-bundles \
  -junit-xml /tmp/liftbridge-part-junit.xml -json
```

`-save-bundle` records one seed, so `-n` must be 1. `-save-failed-bundle <dir>` writes each non-PASS seed to `<dir>/seed-<seed>/`.

Linux `crashfs` power cuts need `/dev/fuse`. The local image is `fuss-boltcache-fuse:local`. The macOS binary does not run in that container; build a Linux `fuss` and a Linux `liftbridge` (and `liftcli`) first. `GOARCH` below is `arm64`; use `amd64` on an amd64 Docker VM.

```sh
cd /tmp/liftbridge
CGO_ENABLED=0 GOOS=linux GOARCH=arm64 go build -o /tmp/liftbridge-linux .
cd /Users/kriyanshi/fuss
CGO_ENABLED=0 GOOS=linux GOARCH=arm64 go build -o /tmp/fuss-linux .
cd examples/liftbridge/cmd/liftcli
CGO_ENABLED=0 GOOS=linux GOARCH=arm64 go build -o /tmp/liftcli-linux .
docker run --rm --device /dev/fuse --cap-add SYS_ADMIN \
  -v "$PWD:/work" -v /tmp:/tmp -w /work \
  -e LIFTCLI=/tmp/liftcli-linux \
  fuss-boltcache-fuse:local \
  /tmp/fuss-linux -target=/tmp/liftbridge-linux \
  -target-config=/work/examples/liftbridge/liftbridge-powercut.yaml \
  -seed 1 -n 5 -save-failed-bundle /tmp/liftbridge-powercut-bundles \
  -junit-xml /tmp/liftbridge-powercut-junit.xml -json
```

## Durability, from the source

**Reading**, not a Fuss verdict. Commit `f11b439570c315b0f81bf6b71c8a89babbc84741`.

`AckPolicy_ALL` acks after every ISR replica has the message and the leader has advanced the high watermark. It does not fsync the segment or the high-watermark file before that ack. `documentation/ha_and_consistency_configuration.md` says the ack is sent once the ISR replicas have written the message to their logs. `server/partition.go` `commitLoop` calls `SetHighWatermark` and then `sendAck` for `AckPolicy_ALL`. `SetHighWatermark` keeps the watermark in memory; a comment there asks whether the watermark should be flushed and does not flush it.

`server/commitlog/commitlog.go` fsyncs on a timer. `FlushInterval` 0, the default, flushes on the high-watermark checkpoint interval, which defaults to 5s (`defaultHWCheckpointInterval`). A shorter `streams.flush.interval` only shortens that timer. Appends do not wait for the flush (`TestFlushDoesNotBlockAppends`). The active segment log is synced when it changed, then `replication-offset-checkpoint` is written with `atomic.WriteFile`. A lower watermark also fsyncs the directory. Closing a segment syncs its log before the index. The index is a `MAP_SHARED` mmap (`server/commitlog/index.go`).

`clustering.min.insync.replicas` defaults to 1. This harness sets it to 2 in the config file, and each workload stream is created with replication factor 3 and `MinISR(2)`. With `AckPolicy_ALL`, a commit needs two replicas in the ISR. The docs describe that combination as the message being written on at least two replicas, not as an fsync.

The metadata Raft log is `raft/raft.db` via `raft-boltdb` (`server/raft.go`). That store fsyncs its own writes. It is not the stream commit log.

`server/server.go` `recoverAndPersistState` reads `$data_dir/liftbridge` and, when the bytes unmarshal, replaces `--id` with `ServerState.ServerID`. It then writes that file back with `os.WriteFile` (truncate, write, close, no fsync and no rename). An empty file unmarshals as an empty id. `createRaftNode` subscribes the Raft transport to `<namespace>.raft.metadata.<id>.accept`. An empty id is the subject `liftbridge-default.raft.metadata..accept`, which NATS rejects as `nats: invalid subject`, and `main` panics with `failed to start Raft node`. The power-cut bundles do not contain the data directories, so the zero-byte file itself is not in `seed-1`.

A `power_cut` can drop an acknowledged publish that has not reached the 5s checkpoint. That matches the flush interval. It is not, by itself, evidence the ack waited for a sync that did not happen. A publish whose high watermark was already checkpointed, then comes back missing, is outside that interval. `kill_node` and `pause_node` do not drop bytes the process has already written; the page cache keeps them.

`liftbridge-powercut.yaml` uses `crash_fs_io_mode: write_through` because the commit-log index and the bbolt Raft store both require `MAP_SHARED`.

## What each node is given

`examples/liftbridge/start-node.sh` writes `${dir}/liftbridge-node${i}.yaml` and then `exec`s `liftbridge`. The shell is replaced so the server owns its route sockets.

| Setting | Value |
| --- | --- |
| `--id` | `node_0`, `node_1`, `node_2`. Stored in the data directory after the first start. |
| `--data-dir` | `${data_dir}` (`FUSS_DATA_DIR`). |
| `--port` | `${client_port}`. `host` in the config file is `127.0.0.1`, so metadata tells clients to dial that port directly. |
| `--clustering-listen` | `127.0.0.1:${port_cluster}`. `peers.port_name: cluster` and `via_proxy: true`, so this is the proxy upstream. |
| `--clustering-advertise` | `${node_proxy_addr_i}`. Other nodes dial the inbound peer proxy. |
| `--clustering-seeds` | The other nodes' `${peer_addr_j}` proxy addresses. |
| `--clustering-secret` | `fuss-liftbridge-dev`. Required once seeds are set, including on loopback. |
| `--raft-bootstrap-peers` | `node_0,node_1,node_2` on every start. Used only when `raft/raft.db` has no state. |
| `--level` | `info`, so a partition trial records leader changes and epoch updates. |
| `telemetry.enabled` | `false`. There is no telemetry flag. The default is on, and the endpoint is hardcoded. |
| `clustering.min.insync.replicas` | `2`. There is no flag for this setting. |

`proxy_mode` is `per_node_owned`. `isolate_node` blackholes the route proxies. `direction: both` cuts the isolated node's outbound dials and its inbound proxy. `direction: inbound` cuts only the inbound proxy. Client traffic uses the real listen port after the first metadata response, and the client proxies stay up across a peer isolate.

The partition window is warmup 4s, duration 30s, interval 3s (10 draws), quiet 8s. Weights are 3, 2, 2, 3, 2 for `isolate_node` both, `isolate_node` inbound, `pause_node`, `kill_node`, and `heal_all`. A 20s window at interval 4s with `kill_node` weight 2 drew no `kill_node` across five seeds, so that action's `fault_action_fired` check was unmet.

## Workload

`exec_op` runs `examples/liftbridge/kv-op.sh`, which execs `/tmp/liftcli` (`LIFTCLI` overrides that path). Each key is its own stream, `fuss-<key>`, one partition, replication factor 3, minimum ISR 2.

| Op | Call |
| --- | --- |
| Put | `Publish` with `AckPolicyAll`. Exit 0 only when that ack arrives. |
| Get | `FetchPartitionMetadata` on the partition leader (`doResilientLeaderRPC`; a follower returns `FailedPrecondition`), then `Subscribe` from `StartAtOffset(highWatermark)` through `StopAtOffset(highWatermark)`. The high watermark is the last committed offset, inclusive. `StartAtLatestReceived` starts at `NewestOffset()` (`partition.getStartOffset`), the log end, which can be past the watermark. Each get that reached partition metadata writes `leader=<id> isr=<id,id> hw=<n> newest=<n> got_offset=<n>` to stderr (`got_offset=-1` when no message was returned). Fuss stores that stderr on the history record only when the process exits non-zero. Set `LIFTCLI_TRACE` to a file path to append the same line for every such get, including exit 0. |

`applyExecOp` maps exit 0 to `ok`. An empty get stdout is an absent value. Exit `${FUSS_INFO_EXIT_CODE:-120}` on a put is `info`. Any other non-zero exit is `fail`. A put whose create or publish was rejected before an ack (`InvalidArgument`, `NotFound`, `FailedPrecondition`, `ErrReadonlyPartition`) exits 1. A put whose ack does not arrive (`ErrAckTimeout`, `ErrBrokerUnavailable`, `ErrNoBrokers`, deadline, `Unavailable`) exits 120. A get that cannot be confirmed exits 1, including a timeout, `NotFound` on the leader, metadata that does not yet list `fuss-ready`, and a high watermark that is still unset while the log is not empty. A missing key stream exits 0 with an empty stdout only when two brokers list `fuss-ready` and both omit that stream.

Ready dials `FUSS_CLIENT_ADDR` with a 2s context. It fetches metadata, requires three brokers including `FUSS_NODE_ID`, creates `fuss-ready` with the same replication settings, and requires that this node's id is in that partition's ISR and that the partition has a leader. Fuss retries until the output contains `READY` or the 90s timeout. `all_nodes_ready` runs that same probe on every node after the quiet period.

## Limits

- The start script writes `${dir}/liftbridge-node${i}.yaml` outside the node data directory. It creates the data directory and does not write the Raft store or the commit log. The server creates `${data_dir}/raft` and the stream logs.
- The clustering secret is the fixed local string above. Route traffic is not wrapped in TLS. The nodes share a loopback proxy.
- `AckPolicy_ALL` is not an fsync, as described above. Quote Fuss's `-json` `verdict` for a trial. Do not treat a power-cut loss of an ack that was still inside the 5s checkpoint interval as a missed fsync.

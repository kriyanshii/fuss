# LavinMQ (`pipe_kv` + builtin Raft)

Zero-dependency AMQP 0-9-1 `pipe_kv` worker and 3-node LavinMQ `v2.13.0-beta.1` scenarios with `backend = builtin`. Leave the broker binary unmodified. Not run in CI.

Promise under test: before sending an AMQP publisher confirm, the leader waits for every in-sync follower to synchronize the affected files and acknowledge the write.

## Components

- [`cmd/lavinmqworker`](cmd/lavinmqworker): Pure Go standard-library worker. It speaks AMQP 0-9-1 (`Connection.Start`/`Tune`/`Open`, `Channel.Open`, `Confirm.Select`, durable `Queue.Declare`) and publishes persistent messages (`delivery-mode=2`) whose payload is `<key>:<seq>:<val>`.
  - `Basic.Ack` is `"ok"`. `Basic.Nack` is `"fail"`. EOF, timeout, or reset is `"info"`. Ambiguous writes are not retried.
  - `get` and `cas` scan the classic queue with `Basic.Get` (`no-ack=false`) and requeue with `Basic.Nack`.
  - `-verify-convergence` reads `StatusOK` put/cas writes from `FUSS_HISTORY_PATH`, scans the queue, and requires a fresh confirmed publish. `-lock-file` takes an exclusive `syscall.Flock` so concurrent per-node probes do not share unacked `Basic.Get` deliveries.
- Scenarios:
  - [`scenario_lavinmq.yaml`](scenario_lavinmq.yaml): zero-fault macOS/Linux base (`crash_fs: false`, `heal_all` only).
  - [`scenario_lavinmq_partition.yaml`](scenario_lavinmq_partition.yaml): `cut_link` blackhole on the clustering port plus `pause_node`.
  - [`scenario_lavinmq_crashfs.yaml`](scenario_lavinmq_crashfs.yaml): Linux `/dev/fuse` `crashfs` with `power_cut` and `kill_node`.
  - [`scenario_lavinmq_crashfs_eio.yaml`](scenario_lavinmq_crashfs_eio.yaml): Linux `/dev/fuse` `crashfs` with `disk_error` `eio` on `write` and `fsync`.
- Scripts:
  - [`scripts/start-node.sh`](scripts/start-node.sh): Writes `lavinmq-${i}.ini` in the trial directory, outside `$data_dir`, so a follower full-resync cannot delete it. Starts `lavinmq` with stdout/stderr left on Fuss `node_${i}.log`. Runs `bootstrap_cluster` / `join_cluster` only while `cluster_status` reports `pending`. LavinMQ writes `.raft_state` before bootstrap, so that file is not used as the membership check. Control sockets are `/tmp/lmq-<8hex>-n<i>.sock`. MQTT listeners stay disabled so three local nodes do not collide on port 1883.
  - [`scripts/ready.sh`](scripts/ready.sh): Metrics plus AMQP queue declare.
  - [`scripts/verify-confirmed-messages.sh`](scripts/verify-confirmed-messages.sh): Resolves `lavinmqworker` relative to the script directory and passes `-lock-file $trial_dir/.verify.lock`. On failure it appends a timestamped reason to `$trial_dir/verify-errors.log`, because Fuss discards convergence stderr.

Each node binds clustering on `${port_cluster}` and advertises `${node_proxy_addr_i}` so Raft and ISR traffic traverse Fuss. AMQP clients use `${client_addrs}`. Followers forward AMQP to the leader's advertised bind port. The dedicated `fuss` user is required because `default_user_only_loopback` stays at its default and forwarded connections are not loopback.

## Prerequisites

Install unmodified LavinMQ `v2.13.0-beta.1` (`lavinmq` and `lavinmqctl`). Place both binaries in [`bin/`](bin/) next to `lavinmqworker`, or on `PATH`. The scenarios resolve `./examples/lavinmq/bin/lavinmq` first.

macOS:

```sh
brew install cloudamqp/cloudamqp/lavinmq-prerelease
lavinmq -v
```

Linux release tarball or Docker:

```sh
# https://github.com/cloudamqp/lavinmq/releases/tag/v2.13.0-beta.1
docker pull cloudamqp/lavinmq:2.13.0-beta.1
```

Build the worker from the repository root:

```sh
go build -o examples/lavinmq/bin/lavinmqworker ./examples/lavinmq/cmd/lavinmqworker
```

## Running the scenarios

Zero-fault trial:

```sh
./fuss -target-config=examples/lavinmq/scenario_lavinmq.yaml -n=1 -seed=1 -json
```

Partition sweep:

```sh
./fuss -target-config=examples/lavinmq/scenario_lavinmq_partition.yaml -n=5 -seed=1 -strict-exit -json -save-failed-bundle /tmp/lavinmq-failed
```

Quote Fuss's `-json` verdict. `-save-bundle` records one seed, so `-n` must be 1. A failed convergence probe writes `$trial_dir/verify-errors.log`.

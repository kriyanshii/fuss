# cache-cat

This scenario exercises the Redis-compatible `SET key value` and `GET key`
interface of upstream [cache-cat](https://github.com/nasuiyile/cache-cat) at
commit `3ac15576ecc59bef537092ea109bc1236c5561b7`. From the Fuss repo root,
build the unmodified server and the RESP client shared with Uhaha.

```sh
git clone https://github.com/nasuiyile/cache-cat.git /tmp/cache-cat
(cd /tmp/cache-cat && git checkout 3ac15576ecc59bef537092ea109bc1236c5561b7 &&
  cargo build --locked --release -p cache_cat --bin cache_cat)
cp /tmp/cache-cat/target/release/cache_cat examples/cache-cat/cache-cat
go build -o examples/uhaha/resp-client ./examples/uhaha
go build -o fuss .
./fuss -target-config=examples/cache-cat/cache-cat.yaml -n=10 -seed=1 \
  -save-failed-bundle /tmp/cache-cat-10 -json
```

## Read consistency

> Cache-cat already uses lease reads to optimize read performance, so this design assumes bounded clock drift.

The logical-clock design also requires failover time to exceed the offset
between node clocks. `GET` requests an OpenRaft `LeaseRead` linearizer and
waits for its read position to be applied before accessing the state
machine. The Redis read path uses the lease policy throughout. In the
locked OpenRaft version, an expired lease returns an error. [Cache-cat design](https://github.com/nasuiyile/cache-cat/blob/3ac15576ecc59bef537092ea109bc1236c5561b7/docs/logic_clock_design_en.md#basic-assumptions-and-background) · [Read path](https://github.com/nasuiyile/cache-cat/blob/3ac15576ecc59bef537092ea109bc1236c5561b7/cache_cat/src/raft/application/cluster.rs#L180) · [OpenRaft lease check](https://github.com/databendlabs/openraft/blob/dfee06ca9a8193f061149ce784caa6bcbe92a0c4/openraft/src/core/raft_core.rs#L357)

The default `--election-timeout` is 699 ms and the effective minimum is
clamped to at least 500 ms. The defaults give a 233 ms heartbeat,
a 699–999 ms election timeout range, and a 999 ms quorum lease. OpenRaft
sets the lease duration to the maximum election timeout. The scenario
uses a three-second process pause so an election can fit within the
pause. It exercises same-host failover with plain `SET` and `GET`.
[Node timing](https://github.com/nasuiyile/cache-cat/blob/3ac15576ecc59bef537092ea109bc1236c5561b7/cache_cat/src/node/raft_node.rs#L38) · [Raft lease timing](https://github.com/databendlabs/openraft/blob/dfee06ca9a8193f061149ce784caa6bcbe92a0c4/openraft/src/engine/engine_config.rs#L56)

## Listeners and startup

`--address host:port` (`raft.address`) binds Raft. `--advertise-host host`
(`advertise-host`) changes the advertised host and retains the Raft bind
port. `--redis-bind-address` and `--redis-port` bind the separate RESP
listener. Standard Fuss peer proxies listen on a different port, so this
scenario puts only RESP behind per-node client proxies. Raft traffic
uses direct loopback sockets. [CLI](https://github.com/nasuiyile/cache-cat/blob/3ac15576ecc59bef537092ea109bc1236c5561b7/cache_cat/src/cfg/cli_arg.rs) · [Advertised endpoint](https://github.com/nasuiyile/cache-cat/blob/3ac15576ecc59bef537092ea109bc1236c5561b7/cache_cat/src/node/parsed_config.rs#L68)

The first node bootstraps with `--single true`. Fresh followers use
`--single false --join <bootstrap-raft-address>`. Restarts reopen the
same `--log-path` with the same `--node-id` and use the persisted Raft
configuration. Readiness checks `PING`, membership via `INFO raft`, and
a successful read through one of the RESP proxies. It records progress in
Fuss's trial directory alongside the node data directories.

## RESP outcomes

`SET key value` returns `+OK`. `GET key` returns a bulk string or
`$-1` for a missing key. Followers return ordinary RESP errors that
begin with `ERR write failed:` or `ERR read failed:` and contain the
Raft forwarding error. The wrapper uses the Uhaha script for both
operations. It records server errors as failed calls and leaves a
write with a transport error waiting for Fuss to cancel it and record
`info`. The workload samples all three proxies so a paused former
leader can receive requests when it resumes. The availability check
requires five total successes in the quiet window.
[GET implementation](https://github.com/nasuiyile/cache-cat/blob/3ac15576ecc59bef537092ea109bc1236c5561b7/cache_cat/src/protocol/string/get.rs) · [SET implementation](https://github.com/nasuiyile/cache-cat/blob/3ac15576ecc59bef537092ea109bc1236c5561b7/cache_cat/src/protocol/string/set.rs) · [RESP error mapping](https://github.com/nasuiyile/cache-cat/blob/3ac15576ecc59bef537092ea109bc1236c5561b7/cache_cat/src/error.rs#L477)

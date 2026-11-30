# OpenRaft raft-kv-rocksdb

Three-node key-value cluster from [openraft](https://github.com/databendlabs/openraft) `examples/raft-kv-rocksdb` at tag `v0.10.2` (`949610b8add14d9509fcdfa52089da21144272d4`). Not run in CI. Leave the binary unmodified.

```sh
git clone --depth 1 --branch v0.10.2 https://github.com/databendlabs/openraft.git
cargo build --release -p raft-kv-rocksdb --bin raft-key-value-rocks
cp target/release/raft-key-value-rocks /path/to/fuss/examples/openraft-rocksdb/
cd /path/to/fuss
go build -o fuss .
./fuss -target-config=examples/openraft-rocksdb/openraft-rocksdb.yaml -n=10 -seed=1 -save-failed-bundle /tmp/openraft-rocksdb-10 -json
```

The binary is gitignored. `binary.extra` finds `./examples/openraft-rocksdb/raft-key-value-rocks`.

## Bind address and proxy address

`--api-addr` and `--raft-addr` are the ports the process binds. `network-v2-http` dials the `raft_addr` stored in the membership, not the bind address.

`POST /init` with `[]` records this process's own `--raft-addr`. A non-empty body is the membership instead. `ready.sh` sends node 0 explicitly:

```json
[[0, {"raft_addr": "<node_proxy_addr_0>", "data": "<client_addr_0>"}]]
```

`/add-learner` takes its own `raft_addr`. The script sends `${node_proxy_addr_1}` and `${node_proxy_addr_2}`. Raft RPCs are HTTP to those proxies, and `per_node_owned` forwards them to `${port_raft}`. `data` is the client address stored beside the Raft address. It is not the listen port.

## HTTP

| Call | Request | Body |
| --- | --- | --- |
| Write | `POST /write` | `{"Set":{"key":"...","value":"..."}}` |
| Linearizable read | `POST /linearizable_read` | `"key"` |

Both answers are HTTP 200 and a serde `Result`: `{"Ok":...}` or `{"Err":...}`. `error_from: [Err]` marks an `Err` object as `fail`. A successful read is `{"Ok":{"value":{"value":"...","version":N}}}` or `{"Ok":{"value":null}}` when the key is absent. `value_from: Ok.value.value` reads the string. A null value is an absent read.

`GET /readiness` is this node's metrics. It does not authorize a linearizable read. `POST /linearizable_read` on a node that is not leader returns `Err`.

A 5xx on `put` is `info`. A 4xx on `put`, and any 4xx or 5xx on `get`, is `fail`.

## Bootstrap

`ready.sh` on node 0 waits until nodes 1 and 2 answer `/readiness`, then calls `/init`, `/add-learner`, and `/change-membership` with ids `0,1,2`. It writes `${data_dir}/fuss-bootstrapped` after the leader is visible. A later ready call, including a `kill_node` restart, does not send `/init` again. Nodes 1 and 2 only wait until `/readiness` names a leader.

## Limits

- The ready script writes `fuss-bootstrapped` in the trial data directory. It does not write the RocksDB log or state machine.
- The example does not claim that every HTTP 500 from this binary is a committed write. Fuss records a 5xx `put` as `info`.
- Quote the `verdict` field from `./fuss -json`.

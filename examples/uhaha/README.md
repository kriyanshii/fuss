# Uhaha kvdb

This scenario exercises the upstream Uhaha `examples/kvdb` example through
RESP. Build the unmodified server and the workload client from the Fuss
repository root. The inspected Uhaha revision is
[`a2e1459c`](https://github.com/tidwall/uhaha/tree/a2e1459c3a91382f235977e59bd8c7a8ad03258c).

```sh
git clone https://github.com/tidwall/uhaha /tmp/uhaha
fuss_root=$(pwd)
(cd /tmp/uhaha && git checkout a2e1459c3a91382f235977e59bd8c7a8ad03258c &&
  go build -o "$fuss_root/examples/uhaha/uhaha-kvdb" ./examples/kvdb)
go build -o examples/uhaha/resp-client ./examples/uhaha
go build -o fuss .
./fuss -target-config=examples/uhaha/uhaha.yaml -n=10 -seed=1 \
  -save-failed-bundle /tmp/uhaha-10 -json
```

## Cluster wiring

Uhaha multiplexes Raft and RESP on one listener per node. The bind flag is
`-a`; `--addr` is absent from the upstream flag definitions. The startup
helper sets `--advertise` to the node's owner-aware proxy, `-n` to its
stable node ID, and `-d` to its Fuss trial data directory. Fresh followers
join the first node's proxy with `-j` (also accepted as `--join`), one at a
time. Restarts use the persisted Raft configuration. `--localtime` keeps
startup independent of external time servers, and `--noopenreads` keeps
follower reads closed. [Uhaha CLI and transport source](https://github.com/tidwall/uhaha/blob/a2e1459c3a91382f235977e59bd8c7a8ad03258c/uhaha.go)

Readiness requires `PING` to return `PONG` on the node and a successful
`GET fuss-ready` through one of the three proxies. With `--noopenreads`,
only a leader that has applied a Raft tick can serve that read. The
startup probe uses the read because Uhaha can report an empty
`RAFT LEADER` when its bind and advertise addresses differ.
Readiness markers live next to the node data directories, in the Fuss
trial directory. Workload requests also dial the shared proxies. Fuss
uses socket ownership to apply Raft peer cuts and isolation to connections
from the topology processes. [Uhaha read barrier](https://github.com/tidwall/uhaha/blob/a2e1459c3a91382f235977e59bd8c7a8ad03258c/uhaha.go#L3467)

## Workload outcomes

`kv-op.sh` prefers `redis-cli`, then `valkey-cli`, and otherwise uses its
Go helper's RESP client. `SET` returns `+OK`. `GET` returns a bulk string,
or `$-1` for a missing key, displayed as `(nil)` by interactive clients.
The script emits empty stdout for a missing key. [Upstream kvdb commands](https://github.com/tidwall/uhaha/blob/a2e1459c3a91382f235977e59bd8c7a8ad03258c/examples/kvdb/main.go)

The script records explicit server errors as failed operations. Uhaha
normally sends `-MOVED 0 <addr>` for a known leader, and upstream's
`--try-errors` setting can send `-TRY <addr>` on a follower. The script
does not follow either redirect. The workload samples all three endpoints
and the availability check requires five total successes in the quiet
window. Uhaha can also use `MOVED` when leadership changes
during a request. [Uhaha redirect handling](https://github.com/tidwall/uhaha/blob/a2e1459c3a91382f235977e59bd8c7a8ad03258c/uhaha.go#L1494)

Each RESP request has a one-second client deadline. Connection failures,
EOF, and timeouts fail reads. For writes they leave the script waiting
until Fuss cancels it at two seconds, which records `info`.

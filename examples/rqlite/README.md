# rqlite (v0 isolate)

Three-node rqlite cluster exercised through Fuss userspace proxies. Pin
**rqlited v10.7.4** (the patch release before v10.7.5) on `PATH`, then:

```sh
# build or install rqlited v10.7.4 so `rqlited -version` prints v10.7.4
go build -o fuss .
./fuss -target-config=examples/rqlite/rqlite.yaml -n=10 -seed=1 -json
```

CI does not install or run rqlite; this example is local-only.

## Promises (write the verdict first)

| Fact | Pin | Source |
| --- | --- | --- |
| Version | **v10.7.4** | [Release v10.7.4](https://github.com/rqlite/rqlite/releases/tag/v10.7.4) |
| Peer / advertise flags | `-raft-addr` (real listen), `-raft-adv-addr` (what peers dial), `-http-addr` (client API, direct) | [Configuring rqlite](https://rqlite.io/docs/guides/config/) |
| Write ack | Non-queued `POST /db/execute` is accepted only after a **Raft majority commit** (do not use `?queue`) | [FAQ](https://rqlite.io/docs/faq/) · [Queued Writes](https://rqlite.io/docs/api/queued-writes/) |
| Read level | **`level=strong`** for the post-isolate check (default is `weak`) | [Read Consistency](https://rqlite.io/docs/api/read-consistency/) |
| Election defaults | Heartbeat **1s**, election **1s**, commit **50ms**; leader lease flag `0s` → Raft default **500ms**. Scenario waits up to **10s** for a new leader. | [flags.toml @ v10.7.4](https://github.com/rqlite/rqlite/blob/v10.7.4/cmd/rqlited/flags.toml) · [hashicorp/raft DefaultConfig](https://github.com/hashicorp/raft/blob/v1.8.0/config.go) |
| Expected verdict | **PASS** when node 0 was leader, the execute body acknowledged the row, and a `strong` read on the new leader returns it after the cut. A failed or unparseable read is **UNKNOWN**. A successful read with no row is **LOST WRITE**. | Derived from the sources above |

**v0 limits:** rqlite advertises one Raft address per node. `per_node_owned`
still uses that one inbound proxy per node, and tags each accepted connection
with the source process. `direction: both` cuts connections where node 0 is
the source or the destination and leaves 1↔2 up, so the leader’s outbound
heartbeats stop without `fault.pause`. See
[Configuring rqlite](https://rqlite.io/docs/guides/config/) (`-raft-adv-addr`)
and Fuss `topology.proxy_mode` / `fault.isolate.direction` in
`skills/fuss/CONFIG.md`.

## Scenario

1. Node 0 bootstraps; nodes 1 and 2 `-join` its Raft/mux address
   (`host:port` of node 0’s proxy, not an `http://` URL). Fuss assigns
   `${addr_raft}` and `${addr_http}` per node. Raft is the proxied listener.
   HTTP is direct. The scenario does not pick those ports itself.
2. Wait until node 0’s `/status` reports `Leader`. If it does not, the
   verdict is `UNKNOWN reason=leader_not_node_0` and nothing is acknowledged.
3. Create a table and `POST` one row to node 0 **without** `?queue`. HTTP 200
   is not enough: the JSON body must be a `results` entry with no `error`,
   and the insert must report `rows_affected` of at least 1. Only then is
   the write acknowledged.
4. Isolate `node_0` with `direction: both`. No pause. The driver waits for
   `${dir}/isolate_applied.json` (`trigger_fired` true, `links_cut` > 0,
   `target` `node_0`) before it reads. If that file does not appear, the
   verdict is `UNKNOWN reason=cut_not_applied`.
5. Poll `/status` on nodes 1 and 2 for up to 10s until one reports
   `store.raft.state == Leader`.
6. `GET /db/query?level=strong` for that row from the new leader.

A query is a verdict only when it returns HTTP 200 and a `results` entry
with `columns` or `values` and no `error`. Row present →
`PASS read_from=node_1|node_2 raft_state=Leader after_cut=yes`. Row absent →
`LOST WRITE read_from=... raft_state=Leader after_cut=yes value_missing=yes`.
Timeout (`http` code `000`) → `UNKNOWN reason=read_timeout`. Any other HTTP
status → `UNKNOWN reason=read_failed`. A statement `error` →
`UNKNOWN reason=read_error`. Unparseable JSON → `UNKNOWN reason=read_malformed`.
Check rules require the full PASS or LOST WRITE line. Trial JSON
`evidence.check.out` carries that line. The line is written to
`${home}/result.txt` (`${dir}/home/result.txt`). A control plants the same
path: `examples/rqlite/fixture-lost/result.txt` is a LOST WRITE line and must
be judged `LOST WRITE`. A control with no planted file must be judged
`UNKNOWN` with `reason=result_absent`. Fuss runs those controls before any
seed.

## http_kv

`rqlite-http.yaml` uses `http_kv` against `POST /db/execute?redirect` and `GET /db/query?level=strong`. The value is `results.0.values.0.0`. The nemesis is a reset isolate of node 2 or a kill of node 1, two draws. Seed 1 on this machine, rqlited v10.7.4, drew `kill_node` twice. Fuss `-json` verdict was `PASS`. `fault_during_inflight` hits were 1. Bundle: `notes/runs/rqlite-http-seed1`.

```sh
./fuss -target-config=examples/rqlite/rqlite-http.yaml -n=1 -seed=1 -json
```

Save the run and replay it with the same bundle format as repkv:

```sh
./fuss -target-config=examples/rqlite/rqlite.yaml -seed=1 -n=1 -save-bundle=/tmp/rqlite-bundle
./examples/rqlite/replay.sh /tmp/rqlite-bundle
```

## Stress soak

`rqlite-stress.yaml` is the same rqlited v10.7.4 binary and `http_kv` calls, with a nemesis that draws blackhole `isolate_node`, a degraded isolate, `partition_halves`, `pause_node`, and `kill_node`. Fifty seeds from seed 1:

```sh
./fuss -target-config=examples/rqlite/rqlite-stress.yaml -n=50 -seed=1 -json
```

49 `PASS`, seed 9 `UNAVAILABLE`. Summary `acks` 18531. `porcupine` 50/50, `set` 50/50, `eventually_available` 49/50. `fault_during_inflight` 50/50, `isolate_node` 49/50, `pause_node` 43/50, `kill_node` 40/50.

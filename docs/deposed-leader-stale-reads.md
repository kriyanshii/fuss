# Catching Deposed-Leader Stale Reads in NATS JetStream KV and Oxia Without Root

## The Problem

Disabling follower or direct reads still leaves a question: how does the server know it is still the leader when it answers a read? Linearizable reads require either a quorum confirmation round-trip (such as Raft ReadIndex or a leader heartbeat check) or a bounded leader lease. Serving reads from local leadership state alone leaves an unbounded stale-read window until heartbeat expiry or a fencing RPC (`NewTerm`) reaches the deposed leader. A partition can cut a leader off from its peers or coordinator while leaving its client port reachable, allowing the old leader to return an older value after a new leader has acknowledged a write to the same key.

Fuss checks these histories with Porcupine. Each operation is recorded as a `[call_ns, return_ns]` real-time interval on a shared monotonic clock, and indeterminate (`info`) operations remain open-ended (they may or may not take effect after `call_ns`). When a `put` returns `ok` strictly before a `get` starts (`return_ns < call_ns`) with no intervening or concurrent `put` writing the older value again, real-time precedence forbids linearizing the stale `get` before the newer `put`.

## Case 1: NATS JetStream KV

The three-node scenario runs `nats-server v2.15.3` with a three-replica bucket, `fuss_kv`. The ready script sets `allow_direct: false` on the bucket's stream through `$JS.API.STREAM.UPDATE.KV_fuss_kv` and asserts that the response contains the new setting. The KV client derives its Direct Get setting from that stream config. The workload uses ordinary CLI calls through the selected client endpoint. [Scenario notes](../examples/nats-kv/README.md)

```sh
nats --server=nats://${target} kv put fuss_kv ${key} ${value}
nats --server=nats://${target} kv get fuss_kv ${key} --raw
```

Direct Get is enabled by default for KV, and the NATS documentation explains that a replica can answer a direct request with stale data. Jepsen's NATS 2.12.1 analysis exercised a JetStream stream and checked delivery and message loss, without checking linearizability or KV Direct Get. Faultline reported zero violations with Direct Get disabled. In its setup, a client request through a partition-isolated node could wait on an internal forward to the leader for longer than the fault itself. [Direct Get docs](https://docs.nats.io/learn/jetstream/get-direct) · [Jepsen's NATS 2.12.1 report](https://jepsen.io/analyses/nats-2.12.1) · [Building Faultline](https://builder.aws.com/content/3JCX8XbSW5ueIW45GEy8Z0bQ1IG/building-faultline-a-reusable-chaos-injection-and-linearizability-checking-harness)

Fuss ran ten seeds of `nats-kv-no-direct-isolate.yaml`, with a nemesis limited to peer blackholes via `isolate_node` and recovery via `heal_all`. The run recorded 3,025 acknowledgments, five `PASS` verdicts, three `UNAVAILABLE` verdicts, and two `NONLINEARIZABLE` verdicts on seeds 1 and 9. Porcupine passed eight histories. [Per-seed results](../examples/nats-kv/README.md#workload)

Seed 1's `summary.txt` records the conflicting operations (excerpted from the failure window):

```text
NONLINEARIZABLE key=k2
first illegal: process=4 op=get key=k2 value=v4-13 target=127.0.0.1:52990 call_ns=8457374125 return_ns=8521950416 status=ok
```

```text
   4        put  k2   v4-24  127.0.0.1:52988  8310193500  8382879000   ok
*  4        get  k2   v4-13  127.0.0.1:52990  8457374125  8521950416   ok
```

At `8.383s` (`return_ns=8382879000`), process 4 got an acknowledgment for `v4-24` through node1's client proxy. Strictly afterward at `8.457s` (`call_ns=8457374125`), it called `get` through `127.0.0.1:52990`, the client proxy that node2 advertised. Node2's routes were blackholed in both directions, and the server logs show node0 taking stream leadership after node2. The read from node2 succeeded with `v4-13`. An omitted concurrent `info` write in the full `summary.txt` (`put k2 v2-23`, `status=info`) wrote a different value and cannot explain `v4-13`. Because the completed write finished before the read began (`return_ns < call_ns`) with no intervening or concurrent `put` of `v4-13`, Porcupine rejects the history as `NONLINEARIZABLE`. [Seed 1 evidence](../examples/nats-kv/README.md#workload)

```mermaid
sequenceDiagram
    participant P as Process 4
    participant N0 as node0
    participant N2 as node2
    Note over N2: Peer routes blackholed
    Note over N0: Becomes stream leader
    P->>N0: PUT k2 via node1
    N0-->>P: v4-24 committed
    P->>N2: GET k2
    N2-->>P: v4-13
```

This reproduces the known window discussed in the NATS issues. A maintainer explains that disabling Direct Get can still leave an old stream leader able to answer a read. The discussion points to ADR-56. [nats-server#7281](https://github.com/nats-io/nats-server/issues/7281) · [nats-server#6557](https://github.com/nats-io/nats-server/issues/6557) · [ADR-56](https://github.com/nats-io/nats-architecture-and-design/blob/main/adr/ADR-56.md)

## Case 2: Oxia

The Oxia `v0.18.0` scenario runs three data servers, one coordinator, and one shard with replication factor three. On the data path, the coordinator elects shard leaders without Raft. It sends `NewTerm` to fence servers and `BecomeLeader` to install the next leader after a quorum responds. An old leader can miss that term change while the other two servers proceed. [Oxia scenario](../examples/oxia/README.md) · [CNCF Sandbox project](https://www.cncf.io/projects/oxia/)

In `leaderController.Read`, the status check is local. An ordinary get then reaches the local database without a lease or quorum check. The two lines below are excerpts from that path. [v0.18.0 source](https://github.com/oxia-db/oxia/blob/v0.18.0/oxiad/dataserver/controller/lead/leader_controller.go#L996-L1034)

```go
err := checkStatusIsLeader(lc.status)
```

```go
response, err = lc.db.Get(get)
```

The `Next` relation in `tlaplus/OxiaReplication.tla` includes election, fencing, replication, and the following `Write` action. It has no client `Read` action, so this read path falls outside the model. [TLA+ specification](https://github.com/oxia-db/oxia/blob/v0.18.0/tlaplus/OxiaReplication.tla#L1094-L1115)

```tla
    \/ Write                                      \* a client writes an entry to the leader
```

Seed 20, run with `--log-level info`, produced this `summary.txt` excerpt (showing the conflicting pair from the failure window):

```text
NONLINEARIZABLE key=k0
first illegal: process=3 op=get key=k0 value=v3-88 target=127.0.0.1:54547 call_ns=29734184917 return_ns=29766716000 status=ok
```

```text
   3        put  k0   v3-91  127.0.0.1:54545  29667822584  29698754875  ok
*  3        get  k0   v3-88  127.0.0.1:54547  29734184917  29766716000  ok
```

Process 3's write returned `ok` at `29.699s` (`return_ns=29698754875`), strictly before its read started at `29.734s` (`call_ns=29734184917`) and returned `v3-88` at `29.767s`. An omitted concurrent `info` write in the full `summary.txt` (`put k0 v4-78`, `status=info`) wrote a different value and cannot explain `v3-88`, so real-time precedence forbids linearizing the stale `get` before the newer `put`. The write's recorded target (`127.0.0.1:54545`) is the CLI's bootstrap address, node0's public proxy: `oxia client -a` fetches shard assignments from the bootstrap node and routes the `PUT` to the new term-3 leader, node2. The subsequent `GET` via node1's public proxy (`127.0.0.1:54547`) hit node1, the unfenced term-1 leader. In seed 20's `nemesis_events.json`, `heal_all` fired at `29.002s` before both operations, so the stale read occurred during recovery before fencing reached node1. Those are elapsed workload times. The server logs use wall-clock time and show the fencing gap: node2 started leading term 3 at `21:15:38.139071`, and node1 received `NewTerm` at `21:15:39.530646`, about 1.39 seconds later.

```mermaid
sequenceDiagram
    participant P as Process 3
    participant N2 as node2
    participant N1 as node1
    Note over N2: Starts term 3
    Note over N1: Unfenced for 1.39 s
    P->>N2: PUT k0 v3-91
    N2-->>P: ok
    P->>N1: GET k0
    N1-->>P: v3-88
    Note over N1: Receives NewTerm
```

The earlier Maelstrom report describes the same stale-read behavior after failover. The Fuss README also references issue #1909. [oxia-db/oxia#1458](https://github.com/oxia-db/oxia/issues/1458) · [oxia-db/oxia#1909](https://github.com/oxia-db/oxia/issues/1909)

## Why a Userspace Proxy Caught Both (and How to Reproduce in CI)

Both examples use `topology.client_via_proxy: true` for client traffic and `topology.peers.via_proxy: true` for the internal path. Fuss can blackhole NATS cluster routes or Oxia internal gRPC without root. Oxia's whole-node peer isolation also catches coordinator RPCs to that node, including fencing traffic; and as seed 20 shows, a stale-read window can remain open even after `heal_all` restores links during recovery until `NewTerm` fences the old leader. A container kill removes the process that would answer the read. A full network isolation removes the client's path to it. Separating the paths lets the checker see the successful stale response.

Run from the Fuss checkout root so the scenario scripts resolve. Use `nats-server v2.15.3`, the `nats` CLI, `curl`, and `python3` for NATS, and `oxia v0.18.0` for Oxia. Each sweep emits JSON and saves a bundle with `summary.txt` for each non-PASS seed. `OXIA_LOG_LEVEL=info` enables the server events needed to compare term changes with the client history. [NATS setup](../examples/nats-kv/README.md) · [Oxia setup](../examples/oxia/README.md)

```sh
go install github.com/kriyanshii/fuss@v1.0.0

fuss -target-config=examples/nats-kv/nats-kv-no-direct-isolate.yaml \
  -n=10 -seed=1 -save-failed-bundle /tmp/nats-runs-no-direct-isolate -json

OXIA_LOG_LEVEL=info fuss -target-config=examples/oxia/oxia.yaml \
  -n=20 -seed=11 -save-failed-bundle /tmp/oxia-info-20 -json
```

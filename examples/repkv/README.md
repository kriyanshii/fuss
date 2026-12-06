# repkv

Tiny three-node replicated KV for Fuss scenarios. Stdlib only.

- Client HTTP: `PUT /k/{key}`, `GET /k/{key}`, `GET /leader`
- Peer TCP through Fuss proxies when `topology.peers.via_proxy` is set
- `-mode=correct`: the leader acks a PUT only after every follower has stored it
- `-mode=bug`: the leader acks a PUT before replication. The isolate fixture holds replication behind a file gate.
- `-mode=stale`: the leader acks a PUT after a majority and keeps serving its local value after it is isolated
- `-mode=nofsync`: the process acknowledges a value by writing its data file without `fsync`

`repkv.yaml` and `repkv-bug.yaml` are the isolate scenarios CI runs: one acknowledged write, a cut of `node_0`, then a read from a surviving leader. `repkv-http.yaml` and `repkv-http-bug.yaml` drive the same binaries with the core `http_kv` workload, one isolate nemesis, and the core `porcupine` and `eventually_available` checkers.

## Reading `repkv-bug.yaml`

The [bug scenario](repkv-bug.yaml) plants an early acknowledgement. Node 0 returns success before its followers have stored the write. The driver holds replication until Fuss has cut the leader's links, so the surviving leader can take over without the acknowledged value.

1. `topology` starts three nodes with proxied peer links. The driver waits for `node_0` to be leader and sends a PUT for `${seed}-0`.
2. After HTTP 200, the driver records `ack <key>` in `runs.txt` and writes `NOW` to `cut_now`.
3. `fault.after.file` matches that marker and `fault.isolate` cuts the peer links to and from `node_0`. The driver waits for `isolate_applied.json` before releasing the replication gate. Its `drive_done` marker lets the trial leave the hold process and enter the check.
4. `check.command` runs `repkv -verify`. It checks the applied cut, finds a surviving node that reports itself leader, and reads the key from that node.

The rules map the verifier's output to a verdict. Fuss also requires evidence that the isolate took effect.

| Verifier output | Rule verdict |
| --- | --- |
| `LOST WRITE` with `read_from=node_1` or `node_2`, `leader=self`, `after_cut=yes`, and `value_missing=yes` | `LOST WRITE` |
| `PASS` with `read_from=node_1` or `node_2`, `leader=self`, and `after_cut=yes` | `PASS` |
| Output containing `UNKNOWN`, such as `UNKNOWN reason=read_error` | `UNKNOWN` |
| Output matching none of those rules | `FAIL` |

`fault:` gives this scenario one cut tied to the acknowledgement marker. A `nemesis:` runs a seeded schedule of actions and ends with recovery and a quiet period. The HTTP history scenarios use that schedule. The configuration accepts one form per scenario.

Run both isolate scenarios from the repository root with the same seeds:

```sh
go build -o examples/repkv/repkv ./examples/repkv
go build -o fuss .
./fuss -target-config=examples/repkv/repkv.yaml -n=10 -seed=1 -json
./fuss -target-config=examples/repkv/repkv-bug.yaml -n=10 -seed=1 -json
```

In [correct mode](repkv.yaml), the leader waits for every follower before acknowledging. The expected result is `PASS` and exit 0. In bug mode, the expected result is `LOST WRITE` and exit 1. Compare `evidence.isolate` for the cut and `evidence.check.out` for the read. See the [verdict reference](../../docs/verdicts.md).

CI also runs two planted failures. [repkv-stale.yaml](repkv-stale.yaml) isolates the old leader after `v2` commits on the new one. The old leader still serves `v1`, the verdict is `NONLINEARIZABLE`, and fuss exits 1. [repkv-power-cut.yaml](repkv-power-cut.yaml) acknowledges a value without `fsync` and then takes `power_cut`. That step runs on Linux when `/dev/fuse` is present. The verdict is `LOST WRITE` and fuss exits 1. Both failure bundles include `triage.json`. The correct-mode run is the passing baseline.

## Replay

`examples/repkv/bundles/lost-write` is one saved bug-mode run. It holds the
scenario, the Fuss revision, the repkv version and checksum, the seed, the
acknowledged write, the applied partition, and the read. From a clean checkout:

```sh
./examples/repkv/replay.sh
```

That rebuilds Fuss and repkv, runs the saved scenario and seed, and prints:

```
ack: key=1-0
cut: target=node_0 direction=both links_cut=4 trigger_fired=true
read: key=1-0 read_from=node_1 status=ok found=false
verdict: LOST WRITE
```

Exit 0 means the new run showed those three facts, the read named the same key as the acknowledgement, and the verdict matched. The
target's own exit status for bug mode is 1, because the verdict is LOST WRITE.

`-adapter=repkv` loads `examples/repkv/repkv.yaml`. Prefer `-target-config` so
the path is explicit.

## Client history

To generate bundles with the core HTTP workload and history checkers, run:

```sh
./fuss -target-config=examples/repkv/repkv-http.yaml -n=1 -seed=1 -json -save-bundle=/tmp/repkv-ok
./fuss -target-config=examples/repkv/repkv-http-bug.yaml -n=1 -seed=1 -json -save-bundle=/tmp/repkv-bug
```

The HTTP bug bundle contains `history.jsonl`, `nemesis_events.json`, `history.edn`, and `porcupine.html`.

`history.sh` runs the existing after-ack scenario once and writes a JSONL
history. Each client operation is two lines with the same `id`: `phase` `start`
immediately before the request, and `phase` `end` when the client sees `ok`,
`timeout`, `rejected`, or `error`. `rejected` is an HTTP error from the server:
the client records that the write did not take effect. repkv's PUT returns
503 before it stores the key when it is not leader or replication fails, and
that response is `rejected`. `error` is a transport failure with no HTTP
response, so the write may still have taken effect and the checker treats it
like a timeout. A successful read's end line includes `value`. The cut
line is Fuss's `isolate_applied.json` (`target`, `cut_time`), not a time the
driver guessed.

```sh
./examples/repkv/history.sh /tmp/repkv-history.jsonl
```

The value in this scenario is `v`, and the key is `1-0`. A run whose write
finished before the partition and whose read started after it renders as:

```text
w1 starts: write 1-0=v
w1 completes: ok
Fuss applies partition: node_0
r1 starts: read 1-0 from node_1
r1 completes: value=v
```

`node_1` may be `node_2`. The verdict line is unchanged. `observe` is only
what the client saw. Whether a timed-out write took effect is a separate fact.

`repkv -check-history` reads that JSONL offline. It ignores `kind` `cut`.
The key starts at `-initial` (default `0`). A completed write has to sit
in the order. A timed-out write may be omitted, or placed at or after its
start. Exit 0 prints one legal order. Exit 1 prints why none exists.

```sh
./examples/repkv/repkv -check-history examples/repkv/testdata/histories/timeout-then-new.jsonl
./examples/repkv/repkv -check-history /tmp/repkv-inflight-history.jsonl -initial 0
```

The same JSONL files are the controls for a Porcupine register. A timed-out
write has two assumptions, and they are named separately. The effect is
`none` (the write did not happen), `required` (it must take effect), or
`optional` (it may be omitted). The bound is `timeout` (if it takes effect,
it does so by the client timeout) or `open` (it may take effect later).

`required` and `timeout` together reject a later read of the old value,
because the write is required to take effect, not only because the timeout
is a bound. `optional` and `timeout` still allow that read by omitting the
write, and reject a read of the old value followed by a read of the new one
(`timeout-late-write.jsonl`). Leaving the bound `open` accepts that late
write. A timed-out write of `1` followed by reads of `1` then `0`
(`timeout-then-revert.jsonl`) is illegal under every combination: one
ordering still has to explain the whole history. Overlapping writes are
legal when every later read matches one order, and illegal when the reads
require two (`overlap-agree.jsonl`, `overlap-disagree.jsonl`).

`repkv-inflight.yaml` feeds its recorded JSONL to Porcupine with
`effect=optional` and `bound=open`. The check prints `history legal` or
`history illegal`. That line is the history verdict. Fuss still verifies the
cut on its own. If the cut cannot be verified, the experiment verdict is
`UNKNOWN` even when the history is legal. The trial JSON keeps the history
line in `evidence.check.out` and the cut in `evidence.isolate`.

`schedules.sh` runs that same write and post-cut read at three gates.
`before` writes `cut_now` and waits for the applied cut before the client
invokes the write. `pending` invokes the write, waits until it has replicated,
then cuts while the response is still held. `after` waits until the client
observes success, then cuts. Each run saves `history.jsonl` and `cut.json`.
The experiment is `PASS` only when the requested window occurred, Porcupine
says the history is legal, and a read started after the cut. A missing
post-cut read keeps the history line and the experiment is `UNKNOWN`.

```sh
./examples/repkv/schedules.sh
./examples/repkv/schedules.sh pending
```

`go test -run TestFussRefusesTheWrongScheduleExperiment` is the outer check
that a legal history is not enough. Withholding the cut leaves the history
legal and the Fuss verdict `UNKNOWN`. Requesting `pending` when the cut is
after the acknowledgement is `UNKNOWN` even though the cut landed and the
read succeeded. An acknowledged write, the right cut, and a stale read is
`ILLEGAL`.

`repkv-read-error.yaml` is the same cluster and cut. The check dials a closed
port after the new leader is known, and the verdict is `UNKNOWN reason=read_error`.

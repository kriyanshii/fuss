# Test Your Own Distributed Binary in 5 Minutes

Point fuss at your binary, a 3-node YAML file, and a seed. The same seed replays the same faults. Verdicts come from fuss.

## Install

```bash
go install github.com/kriyanshii/fuss@v0.6.0
```

Prebuilt Linux and macOS binaries, plus `checksums.txt`, are on the [GitHub Releases](https://github.com/kriyanshii/fuss/releases) page.

From a checkout of this repo: `go build -o fuss .`

## One prerequisite

`isolate_node` and `partition_halves` put fuss proxies on the peer path. Bind peers on `127.0.0.1:${port}` and advertise `${node_proxy_addr_i}`. That variable is set when `peers.via_proxy` is true and `proxy_mode` is `per_node` or `per_node_owned` (`per_node` `isolate_node` needs `direction: inbound`; `per_node_owned` keeps the default `both`). The default `per_pair` mode has no single advertise address: node `i` dials `${peer_addr_j}`, which is empty when `j` is `i`.

A process that only binds and advertises one `127.0.0.1` port can still take `isolate_client` (requires `client_via_proxy: true`), `kill_node`, `pause_node`, and (on Linux with `/dev/fuse` and `topology.crash_fs: true`) `power_cut` (`scope: single`, `majority`, or `all`).

## Minimal `fuss.yaml`

Save this as `fuss.yaml`. The `start` list is your process's argv. Rename the flags and keep the `${...}` values. `${binary}`, `${i}`, `${dir}`, `${data_dir}`, and `${port}` are filled per node. Workers call `${client_addrs}` (the client proxies). The node binds `${client_port}`. Inside `put` and `get`, `${target}`, `${key}`, and `${value}` are that call's target, key, and value.

`value_from` and `error_from` are dotted JSON paths (`kvs.0.value` indexes an array). `error_from` may be one path or a list; the first present value is the error. `info_on_error_contains` is a list of substrings that record that error as `info` instead of `fail`. On a 2xx GET, `value_from` is the returned value; a missing path is an absent read. A present `error_from` (non-empty string, finite number, true, or a non-empty array or object) records `fail` on 2xx as well, unless a substring matches. Null, `""`, false, or a missing path leaves the call ok. A raw body omits `value_from`. An HTTP `5xx` on a write is `info`. A `4xx` on a write, and any `4xx` or `5xx` on a read, is `fail`.

`cut_link` faults one peer link. `direction: outbound` with `flow: a_to_b` is an asymmetric cut; `direction: both` is a bridge. A non-PASS seed's `summary.txt` names the illegal operation's `target`.

`duration` and `interval` are required once `actions` is set. Fuss draws those actions, then always heals and waits `quiet_period`. `eventually_available` accepts consecutive streak `n` and/or total quiet-window successes `min_ok` (allowing interleaved follower rejections). `fault_during_inflight: {}` counts across the `-n` run (`min_hits` defaults to 1). Zero hits prints `UNMET_SOMETIMES` and exits 1.

For a Redis/RESP2 server, set `driver: resp_kv` with `targets` (plus optional `workers`, `rate`, `keyspace`, `timeout`, and `info_on_error_contains`): Fuss natively speaks `SET` and `GET` over TCP without spawning a helper binary.

For a binary with no HTTP or RESP2 API, set `driver: exec_op` and use argv instead of URLs: `exec.put` and `exec.get` are lists, with the same `${target}`, `${key}`, and `${value}`. `porcupine` and `set` need `exec.get`, or a shared `exec.command`.

```yaml
name: mykv
binary: {default: mykv}
topology:
  nodes: 3
  client_via_proxy: true
  data_dir: "${dir}/node${i}"
  ports: {base: 0}
  proxy_mode: per_node_owned
  peers: {via_proxy: true}
  start: ["${binary}", "--data-dir=${data_dir}", "--listen-peer=127.0.0.1:${port}", "--advertise-peer=${node_proxy_addr_${i}}", "--peers=${node_proxy_addr_0},${node_proxy_addr_1},${node_proxy_addr_2}", "--listen-client=127.0.0.1:${client_port}"]
  ready: {file: "${data_dir}/ready", timeout: 10s}
nemesis:
  duration: 8s
  interval: 2s
  quiet_period: 2s
  actions:
    - {type: isolate_node, target: random, mode: blackhole}
    - {type: kill_node, target: random, restart_delay: 1s}
    - {type: heal_all}
workload:
  driver: http_kv
  workers: 3
  timeout: 500ms
  targets: "${client_addrs}"
  put: {method: PUT, url: "http://${target}/kv/${key}", body: "${value}"}
  get: {method: GET, url: "http://${target}/kv/${key}", value_from: value, error_from: error}
properties:
  always:
    - porcupine: {timeout: 8s}
    - set: {}
  eventually:
    - eventually_available: {n: 1}
  sometimes:
    - fault_during_inflight: {}
```

## Run locally

```bash
fuss -target-config=fuss.yaml -n=5 -seed=1 -save-failed-bundle ./runs
```

`-target-config` is the file. `-seed` is the first seed (default 1) and `-n` is how many seeds to run from there. `-save-failed-bundle` writes each non-PASS seed to `./runs/seed-<N>/`. `-target /path/to/your-binary` overrides `binary` when the program is not on `PATH`.

Use `-jobs=4` to run up to four seeds concurrently. The default is one job. Trial results are printed in seed order either way. Use ephemeral topology ports (`base: 0` and `client_base: 0`) for parallel topologies. Trials that need the same fixed ports take turns.

Use `-auto-shrink` to minimize the first correctness failure in seed order. Fuss writes the minimized bundle under `minimized/` in that trial's retained directory and prints a replay command in the summary. The original run still exits with its failure status. Use `-shrink-attempts` to set the number of replays per candidate schedule.

| Exit | Meaning |
| --- | --- |
| 0 | Every trial verdict is `PASS`, and every sometimes property met `min_hits`. |
| 1 | A trial verdict is not `PASS`, or a sometimes property printed `UNMET_SOMETIMES`. |
| 2 | Setup failed (the YAML, the binary, or the flags). The message starts with `fuss:`. |
| 3 | A `controls` entry failed. No seeds ran. |

See the [verdict reference](verdicts.md) for trial verdicts, `UNKNOWN` diagnostics, and `UNMET_SOMETIMES`.

On a failure, open `./runs/seed-<N>/summary.txt` (the nonlinearizable slice, present when the verdict is `NONLINEARIZABLE`), then `porcupine.html` (also written when Porcupine times out), then `history.jsonl` and `nemesis_events.json` (one clock). Replay that directory:

```bash
fuss -replay-bundle ./runs/seed-<N>
```

## Bank workload

Use the bank workload in a scenario with a topology and nemesis schedule. Initialize the same accounts in the database before the workload starts. In this example, create accounts `a0` through `a4` with 100 units each.

```yaml
workload:
  driver: exec_op
  targets: "${client_addrs}"
  workers: 4
  rate: 15
  timeout: 2s
  exec:
    mode: bank
    transfer_cmd: ["./bank-client", "transfer", "${target}", "${from}", "${to}", "${amount}"]
    read_all_cmd: ["./bank-client", "read_all", "${target}"]
properties:
  always:
    - type: bank
      accounts: 5
      initial_balance: 100
      allow_negative: false
```

Supply a client for your database. The transfer command debits and credits the two accounts in one transaction and exits nonzero if the transfer is rejected. With `allow_negative: false` (the default), the transaction should reject an overdraft. The read command takes one snapshot through the given target and prints an object of integer balances such as `{"a0":100,"a1":100,"a2":100,"a3":100,"a4":100}`.

Workers alternate transfers and snapshot reads. After the quiet period, Fuss reads each configured target again and compares the final snapshots. See [bank verdicts](verdicts.md#bank-reasons) for the failure reasons and bundle contents.

## GitHub Actions

`kriyanshii/fuss@v0.6.0` automatically downloads and SHA256-verifies the prebuilt GoReleaser binary on Linux and macOS, so non-Go repositories (Rust, C++, Python) do not need a Go toolchain. When pinned to a branch or commit SHA (or if a release asset is unavailable), the action falls back to `go build`.

`action.yml` inputs are `config` (required), `seed` (default `"1"`), `n` (default `"10"`), `target` (optional; passed as `-target`), `expected-verdict` (default `PASS`), and `version` (optional `v*` release tag override). The action runs `-target-config`, `-seed`, `-n`, and `-json`. Exit 2 or 3 fails the step. Any trial `verdict` other than `expected-verdict` fails it too.

`summary.txt` and `porcupine.html` are written by the CLI flag `-save-failed-bundle ./runs`. The action takes the inputs above and leaves `./runs` to a step that passes that flag. `if: failure()` still runs after exit 1:

```yaml
name: fuss
on: [push, pull_request]
jobs:
  fuss:
    runs-on: ubuntu-latest
    steps:
      - uses: actions/checkout@v4
      - uses: kriyanshii/fuss@v0.6.0
        with:
          config: fuss.yaml
          seed: "1"
          n: "5"
          target: ./mykv
          expected-verdict: PASS
      - if: failure()
        uses: actions/upload-artifact@v4
        with:
          name: fuss-runs
          path: |
            runs/**/summary.txt
            runs/**/porcupine.html
```

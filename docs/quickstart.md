# Test Your Own Distributed Binary in 5 Minutes

Point fuss at your binary, a 3-node YAML file, and a seed. The same seed replays the same faults. Verdicts come from fuss.

The copy-paste run below installs `fuss` and the 3-node `repkv` server, then runs five seeds. You do not need a checkout of this repo. The YAML field layout for an HTTP server of your own is further down, and it is not the file you save for that run.

## Prerequisites

Go **1.27.2** or newer (`go version`), and `curl`.

Every field in a scenario file is in the [YAML configuration reference](../skills/fuss/CONFIG.md). Trial verdicts, `UNKNOWN`, and `UNMET_SOMETIMES` are in the [verdict reference](verdicts.md).

## Install

From an empty directory:

```bash
mkdir -p bin
GOBIN="$PWD/bin" go install github.com/kriyanshii/fuss@v1.5.0
GOBIN="$PWD/bin" go install github.com/kriyanshii/fuss/examples/repkv@v1.5.0
export PATH="$PWD/bin:$PATH"
```

Prebuilt Linux and macOS binaries, plus `checksums.txt`, are on the [GitHub Releases](https://github.com/kriyanshii/fuss/releases) page.

From a checkout of this repo: `go build -o fuss .`

## One prerequisite for network faults

`isolate_node` and `partition_halves` put fuss proxies on the peer path. Bind peers on `127.0.0.1:${port}` and advertise `${node_proxy_addr_i}`. That variable is set when `peers.via_proxy` is true and `proxy_mode` is `per_node` or `per_node_owned` (`per_node` `isolate_node` needs `direction: inbound`; `per_node_owned` keeps the default `both`). The default `per_pair` mode has no single advertise address: node `i` dials `${peer_addr_j}`, which is empty when `j` is `i`. The `repkv` scenario below uses that default.

A process that only binds and advertises one `127.0.0.1` port can still take `isolate_client` (requires `client_via_proxy: true`), `kill_node`, `pause_node`, and (on Linux with `/dev/fuse` and `topology.crash_fs: true`) `power_cut` (`scope: single`, `majority`, or `all`).

## Scenario layout

This block is the field layout for an HTTP binary of your own. Do not save it as `fuss.yaml`. The file you save and run is the `repkv` scenario in the next section.

The `start` list is your process's argv. Rename the flags and keep the `${...}` values. `${binary}`, `${i}`, `${dir}`, `${data_dir}`, and `${port}` are filled per node. Workers call `${client_addrs}` (the client proxies). The node binds `${client_port}`. Inside `put` and `get`, `${target}`, `${key}`, and `${value}` are that call's target, key, and value.

`value_from` and `error_from` are dotted JSON paths (`kvs.0.value` indexes an array). `error_from` may be one path or a list; the first present value is the error. `info_on_error_contains` is a list of substrings that record that error as `info` instead of `fail`. On a 2xx GET, `value_from` is the returned value; a missing path is an absent read. A present `error_from` (non-empty string, finite number, true, or a non-empty array or object) records `fail` on 2xx as well, unless a substring matches. Null, `""`, false, or a missing path leaves the call ok. A raw body omits `value_from`. An HTTP `5xx` on a write is `info`. A `4xx` on a write, and any `4xx` or `5xx` on a read, is `fail`.

`cut_link` faults one peer link. `direction: outbound` with `flow: a_to_b` is an asymmetric cut; `direction: both` is a bridge. A non-PASS seed's `summary.txt` names the illegal operation's `target`.

`duration` and `interval` are required once `actions` is set. Fuss draws those actions, then always heals and waits `quiet_period`. `eventually_available` accepts consecutive streak `n` and/or total quiet-window successes `min_ok` (allowing interleaved follower rejections). `min_hits` is a field of the sometimes list item, next to `fault_during_inflight`, not a key inside that flag. Omitting `min_hits` counts as 1. The count is across the whole `-n` run. Zero hits prints `UNMET_SOMETIMES` and exits 1.

For a Redis/RESP2 server, set `driver: resp_kv` with `targets` (plus optional `workers`, `rate`, `keyspace`, `timeout`, and `info_on_error_contains`): Fuss natively speaks `SET` and `GET` over TCP without spawning a helper binary.

For a binary with no HTTP or RESP2 API, set `driver: exec_op` and use argv instead of URLs: `exec.put` and `exec.get` are lists, with the same `${target}`, `${key}`, and `${value}`. `porcupine` and `set` need `exec.get`, or a shared `exec.command`. The `repkv` run below is that driver. The contract is in [How `exec_op` works](#how-exec_op-works-the-3-way-contract).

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
      min_hits: 1
```

## Run repkv

`repkv` is a 3-node HTTP key-value server (`PUT` and `GET` `/k/<key>`, raw body, no JSON). In `correct` mode a non-leader answers `503` before the write is stored, and a failed replicate is rolled back before the `503`. A missing key is `404`. Save this client as `kvcli.sh`. It is the `exec_op` program. Swap the script for your own client when you point the scenario at your binary.

```sh
#!/bin/sh
# kvcli.sh put|get <target-host:port> <key> [value]
set -u
op=${1:?}
target=${2:?}
key=${3:?}
value=${4-}
url="http://${target}/k/${key}"

# Exit 120 (FUSS_INFO_EXIT_CODE) is indeterminate. Fuss sets that variable.
hang() {
  exit "${FUSS_INFO_EXIT_CODE:-120}"
}

case "$op" in
put)
  code=$(curl -sS -m 2 -o /dev/null -w '%{http_code}' -X PUT --data-binary "$value" "$url") || hang
  case "$code" in
    200) exit 0 ;;
    400|404|405|409|503) exit 1 ;;
    *) hang ;;
  esac
  ;;
get)
  body=$(mktemp)
  code=$(curl -sS -m 2 -o "$body" -w '%{http_code}' "$url") || { rm -f "$body"; hang; }
  case "$code" in
    200)
      cat "$body"
      rm -f "$body"
      exit 0
      ;;
    404)
      rm -f "$body"
      exit 0
      ;;
    400|405|409|503)
      rm -f "$body"
      exit 1
      ;;
    *)
      rm -f "$body"
      hang
      ;;
  esac
  ;;
*)
  echo "usage: kvcli.sh put|get target key [value]" >&2
  exit 2
  ;;
esac
```

```bash
chmod +x kvcli.sh
```

Save this as `fuss.yaml` in the same directory:

```yaml
name: repkv
binary: {default: repkv}
topology:
  nodes: 3
  client_via_proxy: true
  data_dir: "${dir}/node${i}"
  ports: {base: 0}
  peers: {via_proxy: true}
  start:
    - ${binary}
    - -id
    - ${i}
    - -data-dir
    - ${data_dir}
    - -peer-listen
    - 127.0.0.1:${port}
    - -peer-addrs
    - ${peer_addr_0},${peer_addr_1},${peer_addr_2}
    - -client
    - 127.0.0.1:${client_port}
    - -mode
    - correct
  ready:
    file: "${data_dir}/ready"
    contains: READY
    timeout: 5s
  stop_grace: 500ms
nemesis:
  warmup: 500ms
  duration: 8s
  interval: 400ms
  quiet_period: 2s
  actions:
    - {type: isolate_node, target: random, mode: reset}
    - {type: heal_all}
workload:
  driver: exec_op
  workers: 3
  rate: 40
  keyspace: 2
  timeout: 500ms
  targets: "${client_addrs}"
  exec:
    put: ["./kvcli.sh", "put", "${target}", "${key}", "${value}"]
    get: ["./kvcli.sh", "get", "${target}", "${key}"]
properties:
  always:
    - porcupine: {timeout: 8s}
    - set: {}
  eventually:
    - eventually_available: {n: 1}
  sometimes:
    - fault_during_inflight: {}
      min_hits: 1
```

```bash
fuss -target-config=fuss.yaml -n=5 -seed=1
```

The run takes about a minute. A passing run prints `5/5 PASS` and exits 0. `min_hits` is on the sometimes item, beside `fault_during_inflight`.

## How `exec_op` works (the 3-way contract)

`driver: exec_op` runs one process per operation. Fuss records one of three statuses: `ok`, `fail`, or `info`. The process exit that produces each status is in [STABILITY.md](../STABILITY.md#exec_op-status-exit-codes-additive).

**Arguments.** `exec.put`, `exec.get`, and `exec.cas` are the argv for that operation. An empty list falls back to `exec.command`. Fuss expands each argument. The call fills `${target}`, `${key}`, `${value}`, `${old}`, `${op}`, `${process}`, `${key_b64}`, `${value_b64}`, and `${old_b64}`. `${expected_version}` is set for `vcas`. Keys look like `k0`. Write values look like `v<process>-<seq>`. The `*_b64` forms are standard base64 of those strings. The process inherits fuss's environment, and fuss sets `FUSS_INFO_EXIT_CODE=120`. Trimmed stderr from a non-`ok` call is stored on the history row's `error` field. The working directory is the directory you launched fuss from, so `./kvcli.sh` is that file when it exists there. An empty argv is `fail`.

**Exit 0.** Definite success, status `ok`. On `get`, fuss keeps stdout and strips only trailing CR and LF. Empty stdout is a successful read of a missing key. Anything left is the value, as raw text, not JSON. On `put` and `cas`, stdout is ignored. A bank `read_all` keeps the full stdout, including a trailing newline, and that text must be a JSON object of integer balances.

**Exit 120.** Status `info` on a mutating operation (`put`, `cas`, `vcas`, `transfer`, `delete`). On a read (`get`, `read_all`), exit 120 is `fail`. Exit 120 as soon as the outcome is ambiguous. Do not sleep until the workload timeout.

**Any other non-zero exit.** Status `fail`, and stdout is discarded. Exit this way only when the operation definitely did not apply. `kvcli.sh` does that for a completed `400`, `404` on a write, `405`, `409`, or repkv's `503` (`not leader`, or `replicate failed` after the write was rolled back).

**Parent timeout or cancellation.** Status `info` on a mutating operation and `fail` on a read. Fuss SIGKILLs the process group. `workload.timeout` is 500ms in the scenario above and 200ms when `timeout` is omitted.

**A definite failure on an ambiguous write is a false `NONLINEARIZABLE`.** `fail` means the operation did not happen. If the leader committed the write and the response was then lost, and the wrapper exits non-zero, a later read of that value has no successful write in the history. Porcupine reports `NONLINEARIZABLE`. That report is about the wrapper, not the server. Exit 120 instead.

## Run locally

`-target-config` is the file. `-seed` is the first seed (default 1) and `-n` is how many seeds to run from there. `-save-failed-bundle ./runs` writes each non-PASS seed to `./runs/seed-<N>/`. `-target /path/to/your-binary` overrides `binary` when the program is not on `PATH`.

Use `-jobs=4` to run up to four seeds concurrently. The default is one job. Trial results are printed in seed order either way. Use ephemeral topology ports (`base: 0` and `client_base: 0`) for parallel topologies. Trials that need the same fixed ports take turns.

Use `-auto-shrink` to minimize the first correctness failure in seed order. Fuss writes the minimized bundle under `minimized/` in that trial's retained directory and prints a replay command in the summary. The original run still exits with its failure status. Use `-shrink-attempts` to set the number of replays per candidate schedule.

Trial exit codes are in [STABILITY.md](../STABILITY.md#exit-codes):

| Exit | Meaning |
| --- | --- |
| 0 | Every trial is `PASS`, and every sometimes check met its minimum. |
| 1 | A trial is not `PASS`, or a sometimes check is unmet. With `-strict-exit`, this is an unmatched correctness failure. |
| 2 | Setup failed (the YAML, the binary, or the flags). The message starts with `fuss:`. |
| 3 | A control is broken. No seeds ran. |
| 4 | `-strict-exit` only, when every non-PASS trial is inconclusive. |
| 130 / 143 | `SIGINT` / `SIGTERM` after cleanup. |

`-strict-exit` does not change `0`, `2`, `3`, `130`, or `143`. Precedence, replay, and known-bug cases stay in STABILITY.md.

On a failure, open `./runs/seed-<N>/summary.txt` (the nonlinearizable slice, present when the verdict is `NONLINEARIZABLE`), then `porcupine.html` (also written when Porcupine times out), then `history.jsonl` and `nemesis_events.json` (one clock). Replay that directory with `fuss -replay-bundle ./runs/seed-<N>`.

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

Supply a client for your database. The transfer command debits and credits the two accounts in one transaction and exits nonzero if the transfer is rejected. With `allow_negative: false` (the default), the transaction should reject an overdraft. The read command takes one snapshot through the given target and prints an object of integer balances such as `{"a0":100,"a1":100,"a2":100,"a3":100,"a4":100}`. The same three statuses apply. Exit 0 is `ok`. Exit 120 and a parent timeout are `info` for a transfer and `fail` for `read_all`. Any other non-zero exit is `fail`. The table is in [STABILITY.md](../STABILITY.md#exec_op-status-exit-codes-additive).

Workers alternate transfers and snapshot reads. After the quiet period, Fuss reads each configured target again and compares the final snapshots. See [bank verdicts](verdicts.md#bank-reasons) for the failure reasons and bundle contents.

## GitHub Actions

`kriyanshii/fuss@v1.5.0` automatically downloads and SHA256-verifies the prebuilt GoReleaser binary on Linux and macOS, so non-Go repositories (Rust, C++, Python) do not need a Go toolchain. When pinned to a branch or commit SHA (or if a release asset is unavailable), the action falls back to `go build`.

`action.yml` inputs are `config` (required), `seed` (default `"1"`), `n` (default `"10"`), `target` (optional; passed as `-target`), `expected-verdict` (default `PASS`), `save-failed-bundle` (optional directory passed as `-save-failed-bundle`), and `version` (optional `v*` release tag override). The action runs `-target-config`, `-seed`, `-n`, and `-json`, and appends the `fuss` install directory to `$GITHUB_PATH`. A non-zero `fuss` exit fails the step when `expected-verdict` is `PASS`, including `UNMET_SOMETIMES` when every trial verdict is still `PASS`. Exit 2 and 3 always fail the step. Any trial `verdict` other than `expected-verdict` fails it too. A non-PASS `expected-verdict` such as `LOST WRITE` still passes the step when every trial matches it.

`save-failed-bundle` is the directory for `-save-failed-bundle`. `summary.txt` and `porcupine.html` land under `<dir>/seed-<N>/`. `if: failure()` still runs after exit 1:

```yaml
name: fuss
on: [push, pull_request]
jobs:
  fuss:
    runs-on: ubuntu-latest
    steps:
      - uses: actions/checkout@v4
      - uses: kriyanshii/fuss@v1.5.0
        with:
          config: fuss.yaml
          seed: "1"
          n: "5"
          target: ./mykv
          expected-verdict: PASS
          save-failed-bundle: runs
      - if: failure()
        uses: actions/upload-artifact@v4
        with:
          name: fuss-runs
          path: |
            runs/**/summary.txt
            runs/**/porcupine.html
```

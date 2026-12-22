# Dkron

Three-node [Dkron](https://github.com/dkron-io/dkron) Raft cluster. Not run in CI. Leave the `dkron` binary unmodified.

Pinned target: `v4.2.1` (`9b84a539`, `github.com/distribworks/dkron/v4`). `(*GRPCClient).AgentRun` in `dkron/grpc_client.go` is identical on `main` (`3eff486`).

```sh
git clone --depth 1 --branch v4.2.1 https://github.com/dkron-io/dkron.git /tmp/dkron-v4.2.1
cd /tmp/dkron-v4.2.1
CGO_ENABLED=0 go build -o /tmp/dkron .
# Confirm: go version -m /tmp/dkron | grep 'mod\tgithub.com/distribworks/dkron/v4\tv4.2.1'

cd /path/to/fuss
go build -o /tmp/fuss .
/tmp/fuss -target-config examples/dkron/dkron-leader-pause.yaml \
  -target /tmp/dkron -n 5 -seed 1 \
  -save-failed-bundle /tmp/dkron-leader-pause-failed -json
```

Run that from the repository root. The start command uses a path relative to the current directory. `curl` and `python3` are required.

`-save-bundle` records one seed, so `-n` must be 1. `-save-failed-bundle <dir>` writes each non-PASS seed to `<dir>/seed-<seed>/`. Replay a saved failure with:

```sh
/tmp/fuss -replay-bundle /tmp/dkron-leader-pause-failed/seed-<seed> \
  -target /tmp/dkron -repeat 3 -json
```

## What each node is given

`examples/dkron/start-node.sh` `exec`s `dkron agent --server`. The shell is replaced so the server process owns its cluster sockets (`per_node_owned`).

| Setting | Value |
| --- | --- |
| `--http-addr` | `127.0.0.1:${client_port}`. Clients use `client_via_proxy`. |
| `--rpc-port` | `${port_cluster}`. `peers.port_name: cluster` and `via_proxy: true`. |
| `--advertise-rpc-port` | Port of `${node_proxy_addr_i}`. Peers dial this node's inbound proxy. |
| `--bind-addr` / `--advertise-addr` | Serf on `127.0.0.1:(cluster_port+1000)`, wrapping if that exceeds 65535. Serf stays off the proxy. |
| `--retry-join` | The other two Serf addresses. |
| `--data-dir` | `${data_dir}/data` |
| `--bootstrap-expect` | `3` |
| `--raft-multiplier` | `1` |
| `--tag` | `probe=1`. The job uses the same `probe:1:1` tags as the local leader-pause probe. |
| `--log-level` | `info` |

Later nodes sleep 3s and 6s before start so Serf member-join events are not missed.

## Scenario

`dkron-leader-pause.yaml` registers `forbid-slow` during ready and waits until that job has recorded at least one execution:

- `schedule`: `@every 2s`
- `concurrency`: `forbid`
- shell command: `sleep 1.5 && echo ok`
- tags: `probe:1:1`

Nemesis matches the local leader-pause probe that first showed `raft.Leader() == ""` at `ExecutionDone`: `pause_node` of `node_0`, `node_1`, or `node_2` for `12s`, interval `15s`, duration `45s`, then `heal_all`.

After heal, `check.convergence` asks every node at `${addr}` for `/v1/leader` and `/v1/jobs/forbid-slow/executions`. The trial fails when the leader is empty, when `forbid-slow` has no executions, or when an execution that started more than 10s ago still has an empty `finished_at`. A live 1.5s run is allowed to finish. The check does not fail on overlapping runs or later `concurrency: forbid` skip logs.

On unpatched `v4.2.1`, a completion that lands while `Leader()` is `""` dials an empty target (`received empty target in Build()`). That dial error is treated as non-retryable, so `finished_at` stays unset.

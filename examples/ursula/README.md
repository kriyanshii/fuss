# Ursula

Three-node [Ursula](https://ursula.tonbo.io/) cluster at commit `e5ed95fd2f197755854ad607282aae4b446d8fe1` (workspace version `0.13.0`). Leave the `ursula` binary unmodified. Not run in CI.

The promise under test is the linearizable leader read: `docs/web/src/content/docs/pages/concepts/durability-and-consistency.mdx:29-30` and the spec counterpart `docs/web/src/content/docs/pages/specs/extensions.mdx:695`.

## Build

```sh
# from a checkout of e5ed95fd2f197755854ad607282aae4b446d8fe1
cargo build --release -p ursula
mkdir -p examples/ursula/bin
cp /path/to/ursula/target/release/ursula examples/ursula/bin/ursula
go build -o examples/ursula/bin/ursulaworker ./examples/ursula/cmd/ursulaworker
```

## What each node is given

`examples/ursula/scripts/start-node.sh` writes `${dir}/ursula-node${i}.toml` outside the WAL directory, starts `ursulaworker -http-bridge` on `${client_port}`, then `exec`s `ursula server`. The shell is replaced so the process Fuss starts is `ursula`. Stdout and stderr stay attached for `node_*.log`.

| Setting | Value |
| --- | --- |
| `server.listen` | `127.0.0.1:${port_http}` |
| `server.cluster_listen` | `127.0.0.1:${port}` (peer-proxy upstream) |
| `server.admin_listen` | `127.0.0.1:${port_admin}` |
| `raft.wal.path` | `${data_dir}` |
| `raft.wal.fsync` | `never` (3-voter default) |
| `storage.cold.backend` | `none` |
| `raft.peers[].url` | `http://${node_proxy_addr_j}` |
| `raft.peers[].client_url` | `http://${client_addr_j}` |

## Workload

One stream per key: `/fusskv/${key}`. Each put appends `value\n`. A get uses `consistency=leader` and returns the last record. A `307` is followed. A timeout, `5xx`, or connection error is `info`. A `200` body is returned as `ok` even when it is stale, so Porcupine can catch it.

`check.convergence` reads every `StatusOK` put/cas from `FUSS_HISTORY_PATH` and requires exact membership on each node's local stream. Failures append to `${dir}/verify-errors.log`. Stdout is a SHA-256 of that node's stream dump.

## Limits

- The start script writes the TOML and `http_${i}` under the trial directory. It does not write Ursula's WAL.
- Convergence reads streams over HTTP. It does not open files under `${data_dir}`.
- `storage.cold.backend = "none"` is a documented option. Deploy docs also say shared S3 is required for a multi-node cluster that flushes cold chunks. This harness keeps payloads tiny so the hot window does not flush.
- Quote Fuss's `-json` `verdict` for a trial.

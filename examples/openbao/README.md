# OpenBao

Three-node [OpenBao](https://openbao.org/) cluster (v2.7.0 or newer) with integrated Raft storage and KV v2 at `secret/`. Not run in CI. Leave the `bao` binary unmodified.

```sh
# Release archives: https://github.com/openbao/openbao/releases
# bao version should print v2.7.x or newer.
# Put the binary on PATH, or at examples/openbao/bao.
go build -o fuss .
./fuss -target-config=examples/openbao/openbao-forward.yaml -n=10 -seed=1 -save-failed-bundle /tmp/openbao-forward-10 -json
./fuss -target-config=examples/openbao/openbao-no-standby.yaml -n=10 -seed=1 -save-failed-bundle /tmp/openbao-no-standby-10 -json
```

Run that from the repository root. The start command uses a path relative to the current directory. `curl` is required: the start script and the ready probe both call it.

`-save-bundle` records one seed, so `-n` must be 1. `-save-failed-bundle <dir>` writes each non-PASS seed to `<dir>/seed-<seed>/`.

## What each node is given

`examples/openbao/start-node.sh` writes `${data_dir}/bao.hcl` and then `exec`s `bao server -config` that file. The shell is replaced so the server process owns its cluster sockets (`per_node_owned`).

| Setting | Value |
| --- | --- |
| `listener.address` | `127.0.0.1:${client_port}`. Clients use `client_via_proxy` and `${client_addrs}`. `tls_disable = 1`. |
| `listener.cluster_address` | `127.0.0.1:${port_cluster}`. `peers.port_name: cluster` and `via_proxy: true`, so this is the peer-proxy upstream. |
| `cluster_addr` | `https://${node_proxy_addr_i}`. Raft dials this node's inbound peer proxy. The bytes are the cluster TLS session; the proxy is TCP and does not terminate it. |
| `api_addr` | `http://${client_proxy}`. Redirects and client advertise use the client proxy. |
| `storage.raft.path` | `${data_dir}/raft`, `node_id` `node_${i}`. |
| `retry_join` | `http://` plus each other node's `${client_addr_j}` (the client proxy). |
| `seal "static"` | A fixed 32-byte lab key baked into the script (`current_key_id` `fuss-openbao-lab`). Restarts unseal themselves. This key is not a production seal. |
| `disable_mlock` | `true`, so the process can start without `mlock` privileges. |

`openbao-forward.yaml` sets `consistency_missing_header_forward = true` on the listener. A read that sends neither `X-Vault-Index` nor `X-Vault-Inconsistent` is forwarded to the active node.

`openbao-no-standby.yaml` sets top-level `disable_standby_reads = true`. Standbys forward reads to the active node, including clients that do send a consistency header.

## Bootstrap

Only node 0's HCL has an `initialize` stanza. It mounts KV v2 at `secret/` and creates the fixed token `fuss-root-token` (`policies = ["root"]`, `no_parent = true`). Self-initialization runs once, on empty storage, and then revokes the generated root token. The workload token has no parent, so that revoke does not remove it.

Nodes 1 and 2 do not have `initialize`. On their first start, before a `raft` directory exists, the script polls node 0's client proxy at `/v1/sys/health?standbyok=true` until HTTP 200. That keeps `retry_join` from running while node 0 is still inside `initialize`, which is the split-cluster race in [openbao/openbao#2274](https://github.com/openbao/openbao/issues/2274). A restart that already has `raft` data does not wait.

Ready is `GET /v1/sys/health?standbyok=true` on the real client port. `standbyok=true` makes an unsealed standby return 200. The probe requires the body to contain `initialized`, and `curl -sf` rejects sealed (503) and uninitialized (501) responses. The crashfs power-cut scenarios use `examples/openbao/ready.sh`, which keeps that health check and also waits until `GET /v1/sys/storage/raft/configuration` lists all three nodes as voters. That keeps a cut from landing while followers are still non-voters.

## HTTP

The workload sends `X-Vault-Token: fuss-root-token`.

| Call | Request |
| --- | --- |
| Write | `POST /v1/secret/data/${key}` with body `{"data":{"v":"${value}"}}` |
| Read | `GET /v1/secret/data/${key}`, `value_from: data.data.v` |

A missing key is HTTP 404. `http_kv` records that get as `ok` with an empty value. `error_from: [errors]` marks a 2xx body whose `errors` array is non-empty as `fail`. OpenBao's Raft step-down and forwarding failures are HTTP 500 with that same `errors` array (`local node not active but active cluster node not found`, `error forwarding request`). A 500 on `put` is `info`, because the write may already be in the Raft log. A 500 on `get` is `fail`. A 4xx on `put` or `get` is `fail`. Timeouts, resets, and refused dials during `blackhole` are `info`.

`eventually_available` takes `n`, not `consecutive_ok`. `n: 5` is the quiet-window streak of `ok` operations.

## Nemesis

`proxy_mode` is `per_node_owned`. `cut_link` and `isolate_node` act on the peer proxies, which is the Raft path. `cut_link` with `direction: both` drops both directions of one pair and leaves the third node reachable. `direction: outbound` drops only `from -> to`. `kill_node` (`restart_delay: 2s`) comes back unsealed because of the static seal. `pause_node` is `pause_duration: 2s`. `heal_all` restores the links.

`properties.sometimes` watches `fault_during_inflight`, `info_ops_observed`, and `fault_action_fired` for `cut_link`, `isolate_node`, and `kill_node`.

## Limits

- The start script writes `bao.hcl` under the trial data directory. It does not write Raft state itself.
- The static seal key is in the script. Anyone with the key and the data directory can read the store.
- No primary-source claim that KV v2 reads stay linearizable under this nemesis, or that they must not. Porcupine scores the recorded history. Quote Fuss's `-json` verdict.

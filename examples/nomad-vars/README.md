# Nomad Variables

This example starts three local Nomad servers and uses the Variables API as a
key-value register. The servers bind to loopback with Nomad client mode
disabled, so the scenario runs without root or Docker. Use a Nomad binary
with Variables support and have `curl` on `PATH` for readiness checks.

## Run from the repository root

```sh
nomad -v
go build -o fuss .
./fuss -target-config=examples/nomad-vars/nomad-vars.yaml -n=10 -seed=1 -save-failed-bundle /tmp/nomad-vars-10 -json
```

If Nomad is outside `PATH`, add `-target /absolute/path/to/nomad`. For each
trial, read `verdict` and `evidence.acks` in the JSON output. The final
summary includes total `acks` and property hit counts. A non-PASS seed keeps
its bundle under `/tmp/nomad-vars-10/seed-<seed>/`, with `summary.txt` and
`porcupine.html` when the checker records a nonlinearizable history. See the
[Fuss verdict reference](../../docs/verdicts.md).

## How the cluster is wired

- **HTTP** binds to `${client_port}` and advertises `${client_proxy}`.
  The workload sends requests to `${client_addrs}`, the three HTTP proxies.
- **RPC and Raft** bind to `${port_rpc}` and advertise the node's
  `${node_proxy_addr_<i>}`. Nomad forms its server RPC address from the
  advertised Serf IP and advertised RPC port. Because both use loopback
  here, that address is the Fuss peer proxy. The `per_node_owned` proxy
  attributes outbound sockets to the PID that the launcher preserves with
  `exec`. [Nomad agent configuration](https://developer.hashicorp.com/nomad/docs/configuration)
- **Serf** binds and advertises `${port_serf}` on loopback. The three
  `retry_join` entries use those direct TCP and UDP addresses.
  [Nomad server join configuration](https://developer.hashicorp.com/nomad/docs/configuration/server_join)

Readiness queries `/v1/status/leader` through each HTTP proxy and accepts a
leader only when its quoted address matches one of the three Fuss RPC
proxies. During a live run, `GET /v1/status/peers` through a client proxy
also exposes the Raft peer addresses. They should match the three
`advertise.rpc` values in the generated `node*.hcl` files.
[Nomad status API](https://developer.hashicorp.com/nomad/api-docs/status)

## Workload and scope

Four workers send PUT and GET requests to `/v1/var/fuss/<key>`. PUT sets
`Items.v`, and GET extracts that field. The harness treats HTTP 404 as a
completed read of an absent key. Use test values only in this loopback
cluster, which uses Nomad's default disabled ACLs.
[Nomad Variables API](https://developer.hashicorp.com/nomad/api-docs/variables/variables)

The schedule blackholes selected peer links, isolates nodes, kills and
restarts servers, and pauses and resumes them. Porcupine checks
linearizability, `set` checks acknowledged writes by reading them back, and
`eventually_available` looks for five consecutive successful operations
during the quiet period. The `sometimes` properties report which fault
conditions occurred across the seed run. The launcher creates each HCL file
beside its node's data directory. The scenario checks Nomad through its API
and does not inspect or modify the node's persisted state.

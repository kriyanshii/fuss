# Dgraph

Both scenarios use the Dgraph v25 CLI and DQL HTTP API. From the Fuss
repository root, put an unmodified `dgraph` binary on `PATH` or at
`examples/dgraph/dgraph`. The startup helpers also use `curl`, `jq`, and `nc`.

- [`dgraph.yaml`](dgraph.yaml) runs one Zero and three Alphas for local
  development. Killing Alpha 0 also stops the only Zero, so `UNAVAILABLE`
  is an expected outcome for this topology, as seen on seed 3.
  [Dgraph basic cluster setup](https://docs.dgraph.io/v25.4/installation/single-host-setup/)
- [`dgraph-ha.yaml`](dgraph-ha.yaml) pairs one Zero and one Alpha on each
  of three nodes. A single node loss leaves two voters in both Raft groups.
  An `UNAVAILABLE` verdict here is a finding against the configured
  recovery check. Check the recorded fault sequence before attributing it
  to a single-node loss, since the schedule can combine faults.
  [Dgraph HA deployment pattern](https://docs.dgraph.io/installation/deployment-patterns/#ha-cluster)

```sh
dgraph alpha --help
go build -o fuss .
./fuss -target-config=examples/dgraph/dgraph.yaml -n=10 -seed=1 -save-failed-bundle /tmp/dgraph-10 -json
./fuss -target-config=examples/dgraph/dgraph-ha.yaml -n=10 -seed=1 -save-failed-bundle /tmp/dgraph-ha-10 -json
```

If you placed the binary in the example directory, use
`examples/dgraph/dgraph alpha --help` to see its CLI reference.

## Ports and lifecycle

Reserve loopback ports 5080 and 6080 for local-dev Zero, or 5080–5082 and
6080–6082 for the HA Zeros. Both scenarios use 7080–7082, 8080–8082, and
9080–9082 for Alphas. Run one Dgraph scenario at a time.

Each Alpha uses its node index as `--port_offset`, which sets its internal
gRPC, HTTP, and external gRPC listeners. It advertises
`--my=${node_proxy_addr_i}`, so other Alphas dial the `per_node_owned` proxy
in front of its internal gRPC listener. Fuss sends workload traffic to the
HTTP proxies in `${client_addrs}`. [Alpha CLI reference](https://docs.dgraph.io/cli/alpha/)

In the local-dev scenario, node 0 starts `dgraph zero --replicas=3`. Alpha holds a FIFO open across
`exec`. When Alpha exits or is killed, the supervisor sees EOF, terminates
Zero, and waits for it to exit. A node 0 restart opens the same Zero WAL
after the old process exits. A node 0 pause leaves Zero running. Zero's
listeners are direct, so Alpha-to-Zero traffic is outside peer link cuts.
Zero can also dial the advertised Alpha proxies. Fuss applies directional
peer faults by Alpha socket owner. [Zero CLI reference](https://docs.dgraph.io/cli/zero/)

In HA, every Alpha has its own FIFO supervisor and a Zero with its own WAL.
Zero Raft ID 1 bootstraps the group and IDs 2 and 3 join it with `--peer`.
Each Zero uses `--replicas=3` for the single Alpha group. Each Alpha's
`--zero` lists all three Zero addresses. Killing Alpha N closes its FIFO
and stops only the paired Zero. Pausing Alpha N keeps the FIFO open and its
Zero running. Alpha Raft and workload HTTP use the same Fuss proxies as in
the local-dev scenario. Zero Raft and Alpha-to-Zero RPC use direct loopback
connections. [Zero CLI reference](https://docs.dgraph.io/cli/zero/)

## DQL workload and checks

Readiness checks Zero's `/state` for a leader and the three advertised
Alpha addresses in group 1. Node 0 applies `k: string @index(exact) @upsert .`
and `v: string .` via `POST /alter`. Each Alpha then runs a DQL query through
its HTTP proxy. The schema marker lives in Fuss's trial directory alongside
the separate Dgraph state directories. [Cluster state reference](https://docs.dgraph.io/admin/admin-tasks/view-cluster-state/)

HA startup also checks for all three Zero Raft IDs and a Zero leader before
applying the schema. Both scenarios use the same workload, check deadlines,
fault schedule, and six-second quiet window.

- Writes use an RDF upsert at `POST /mutate?commitNow=true`. The query finds
  the UID by key, and the mutation creates or updates the corresponding node.
  `@upsert` makes concurrent inserts of the same key conflict. A successful
  response has `data.code` set to `Success` and `extensions.txn` carries the
  transaction metadata. [DQL upsert reference](https://docs.dgraph.io/dql/upserts/)
- Reads use `POST /query` and extract `data.q.0.v`. An empty `data.q` array
  is a successful read of an absent key. Both endpoints can report errors
  in a top-level `errors` array. A transaction abort is a failed write.
  The scenario marks matching leadership, timeout, and gRPC unavailability
  messages as indeterminate writes. [Raw HTTP reference](https://docs.dgraph.io/clients/raw-http/)

The schedule uses directional and bidirectional blackholes, node isolation,
kill and restart, pause and resume, and healing. Fuss checks per-key
linearizability, read provenance, and post-fault availability. It also records
coverage for in-flight faults, indeterminate operations, cuts, isolation,
and kills. Use the JSON `verdict` and `acks` fields for trial results and the
JSON summary for property hits. Nonlinearizable trials can include a
`summary.txt` in the failed bundle.

# Minikv

> Reads are linearizable on every coordinator (ReadIndex).

Minikv documents that a coordinator waits for the ReadIndex to be applied
locally before it reads metadata and fetches the blob from a volume. The
scenario checks that claim by sending reads to all three coordinator
proxies, including followers. [Minikv README](https://github.com/whispem/minikv/blob/6e5294a9801cc483a3cbabdc5b823187759c4f00/README.md#how-it-works)

## Build and run

Build the unmodified coordinator and volume binaries from Minikv
`2.0.2` at commit `6e5294a9801cc483a3cbabdc5b823187759c4f00`.
The Rust build uses `protoc`, a C/C++ toolchain, and libclang for
RocksDB's bindings. Run the example from the Fuss repository root
with `curl` and `jq` on `PATH`.

```sh
git clone https://github.com/whispem/minikv.git /tmp/minikv
(cd /tmp/minikv && git checkout 6e5294a9801cc483a3cbabdc5b823187759c4f00 &&
  cargo build --locked --release --bin minikv-coord --bin minikv-volume)
cp /tmp/minikv/target/release/minikv-coord /tmp/minikv/target/release/minikv-volume examples/minikv/
go build -o fuss .
./fuss -target-config=examples/minikv/minikv.yaml -n=10 -seed=1 \
  -save-failed-bundle /tmp/minikv-10 -json
```

## Cluster and faults

Each of the three Fuss nodes runs a metadata coordinator and a storage
volume. The coordinator binds HTTP with `--bind` and Raft gRPC with
`--grpc`. Each coordinator's `--peers` list independently specifies the
other two coordinators' gRPC addresses, so Fuss supplies their
`per_node_owned` proxy listeners. The coordinator's actual PID owns its
outbound Raft sockets. `cut_link` and `isolate_node` exercise those
links. The `client_via_proxy` listeners carry HTTP workload traffic
and volume heartbeats. Volume data RPCs use direct loopback.
[Coordinator CLI](https://github.com/whispem/minikv/blob/6e5294a9801cc483a3cbabdc5b823187759c4f00/src/bin/coord.rs) · [Volume CLI](https://github.com/whispem/minikv/blob/6e5294a9801cc483a3cbabdc5b823187759c4f00/src/bin/volume.rs)

The coordinator is the process Fuss pauses or kills. A pause leaves
its paired volume alive. A coordinator exit closes a FIFO held by the
startup helper, which stops the paired volume. A restart reopens the
same coordinator and volume state paths. Readiness requires a known
leader, three registered healthy volumes, and a successful read of
absence through the node's HTTP proxy. The system's `/health/ready`
endpoint supplies leader and volume status.
[Readiness handler](https://github.com/whispem/minikv/blob/6e5294a9801cc483a3cbabdc5b823187759c4f00/src/coordinator/http.rs#L655)

## HTTP workload

- `PUT /s3/fuss/<key>` sends raw bytes and returns `200` with the
  plain-text message `PUT S3 fuss/<key> committed via 2PC on <replicas> volume(s) (<size> bytes)`.
  A follower returns a plain-text `503` and includes
  `x-minikv-leader` when it knows the leader's ID. Fuss's HTTP driver
  records write-side `5xx` as `info`.
- `GET /s3/fuss/<key>` returns `200` with raw object bytes or `404`
  with `S3 object fuss/<key> not found` as plain text. Fuss records the latter
  as an empty successful read.

The quiet-window check requires three consecutive successful
operations. The workload targets all three coordinators, so follower
PUT responses can interrupt that streak. [S3 handlers](https://github.com/whispem/minikv/blob/6e5294a9801cc483a3cbabdc5b823187759c4f00/src/coordinator/http.rs#L437) · [HTTP error mapping](https://github.com/whispem/minikv/blob/6e5294a9801cc483a3cbabdc5b823187759c4f00/src/coordinator/http.rs#L210)

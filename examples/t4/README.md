# t4

## S3 leader lease

Three unmodified t4 v1.7.0 nodes share one local S3 endpoint. Each node dials that endpoint through its own proxy. `isolate_object_store` blackholes the proxy of the node named in `${dir}/leader_node`. Peer listeners and client listeners stay up. The workload is `put`, linearizable `range` (`serializable` false), and value `txn` against the JSON gateway.

`--leader-watch-interval-sec 2` is the documented minimum. The lock stays valid for 6 seconds. The handler is `examples/t4/s3handler`. It returns `409 ConditionalRequestConflict` when `If-None-Match: *` hits an existing key, and `412 PreconditionFailed` when `If-Match` does not match.

```sh
go build -o /tmp/fuss-t4-s3 examples/t4/s3handler/main.go
/tmp/fuss-t4-s3 -listen 127.0.0.1:19090
```

Leave that process up, then from the Fuss root:

```sh
git clone --depth 1 --branch v1.7.0 https://github.com/t4db/t4 /tmp/t4
(cd /tmp/t4 && test "$(git rev-parse HEAD)" = cc5d37955110ef175780bf4177c84d48291260fb &&
  CGO_ENABLED=0 go build -mod=readonly -o /tmp/fuss-t4-host ./cmd/t4)
go build -o /tmp/fuss-t4-runner .
/tmp/fuss-t4-runner -target /tmp/fuss-t4-host -target-config examples/t4/t4-s3-lease.yaml \
  -seed 1 -n 1 -jobs 1 -json -save-failed-bundle /tmp/t4-s3-lease-bundles
```

The leader file is written from each node's metrics HTTP endpoint. No file under a node's data directory is read.

## Local disk power cuts

Target [v1.7.0](https://github.com/t4db/t4/tree/cc5d37955110ef175780bf4177c84d48291260fb).
Three nodes use separate Pebble and WAL directories, loopback peer and
metrics listeners, and etcd v3 client listeners. They elect a leader
through conditional writes in one shared object-store prefix. Each trial
gets a fresh prefix. The scenarios use the GCS emulator version from
upstream Jepsen. Keep the emulator running across node restarts.

The local WAL syncs group commits. Segment growth uses WriteAt and Sync.
Pebble can apply batches with NoSync behind the durable WAL. The documented
default follower wait policy is quorum. There is no documented local WAL
no-fsync switch. The wal-sync-upload option controls single-node object
uploads. It cannot serve as the requested local negative control.
See [operations](https://github.com/t4db/t4/blob/v1.7.0/docs/operations.md)
and [configuration](https://github.com/t4db/t4/blob/v1.7.0/docs/configuration.md).

The [Jepsen suite](https://github.com/t4db/t4/blob/v1.7.0/jepsen/Makefile)
includes register, transaction and watch workloads with process kills,
pauses and partitions. Fuss additionally discards unsynced bytes in one
or two node directories while the object store remains available. The
readiness probe and workload use etcdctl linearizable reads. A timed-out
put stays indeterminate. Porcupine checks register history, set checks
final read-back, and availability requires successes in the quiet window.
Inspect the power-cut coverage property for dirty state actually dropped.

No target state files are read by the helpers. Both Pebble and t4's WAL
are inside crashfs. No required writable shared file mapping was identified
in t4's WAL. Pebble can request file preallocation, which crashfs does
not implement. Startup compatibility requires a real FUSE run.

## Build and baseline

From the Fuss root, use Go compatible with both modules, etcdctl v3 on
PATH, curl and Docker. Start a dedicated object store for these runs.

```sh
git clone --depth 1 --branch v1.7.0 https://github.com/t4db/t4 /tmp/t4
(cd /tmp/t4 && test "$(git rev-parse HEAD)" = cc5d37955110ef175780bf4177c84d48291260fb &&
 CGO_ENABLED=0 go build -mod=readonly -o /tmp/fuss-t4-host ./cmd/t4)
go build -o /tmp/fuss-t4-runner .
docker run -d --rm --name fuss-t4-gcs -p 127.0.0.1:4443:4443 \
  fsouza/fake-gcs-server:1.56.1 -scheme http -backend memory -port 4443
export FUSS_T4_GCS_ENDPOINT=http://127.0.0.1:4443
curl -fsS --retry 10 --retry-connrefused -H 'Content-Type: application/json' \
  -d '{"name":"fuss-t4"}' "$FUSS_T4_GCS_ENDPOINT/storage/v1/b"
/tmp/fuss-t4-runner -target /tmp/fuss-t4-host -target-config examples/t4/t4-baseline.yaml \
  -seed 1 -n 3 -jobs 1 -json > /tmp/t4-baseline.jsonl
pgrep -fl '^/tmp/fuss-t4-host run '  # Expect no matches (exit 1).
```

## Linux power cuts

These commands target an arm64 Linux Docker daemon. Use amd64 for an
x86-64 daemon. The runtime image needs fusermount3 and /dev/fuse. The
following builds a runner with etcdctl and procps. The container shares
the emulator's loopback network and keeps its writable files on Linux.

```sh
stage=$(mktemp -d)
CGO_ENABLED=0 GOOS=linux GOARCH=arm64 go build -o "$stage/fuss" .
(cd /tmp/t4 && CGO_ENABLED=0 GOOS=linux GOARCH=arm64 go build -mod=readonly -o "$stage/t4" ./cmd/t4)
mkdir -p "$stage/examples"
cp -R examples/t4 "$stage/examples/"
docker build -t fuss-t4-check:local -f - "$stage" <<'DOCKER'
FROM registry.k8s.io/etcd:3.6.5-0 AS client
FROM debian:trixie-slim
RUN apt-get update && apt-get install -y --no-install-recommends fuse3 procps
COPY --from=client /usr/local/bin/etcdctl /usr/local/bin/
COPY fuss t4 /usr/local/bin/
WORKDIR /work
COPY examples examples
RUN install -d -o nobody -g nogroup /tmp/fuss-tmp /results
USER nobody
ENV TMPDIR=/tmp/fuss-tmp FUSS_T4_GCS_ENDPOINT=http://127.0.0.1:4443
DOCKER
docker run -d --name fuss-t4-check --network container:fuss-t4-gcs \
  --device /dev/fuse --cap-add SYS_ADMIN --security-opt apparmor=unconfined \
  fuss-t4-check:local sleep infinity
```

Run the following function from the host. It captures Fuss's exit status,
checks processes and mounts before the next run, and retains the JSON and
bundles in the container for copying. Stop on a startup error or a safety
failure and inspect the retained files.

```sh
cut_check() {
  docker exec fuss-t4-check sh -c '
    name=$1
    status=0
    fuss -target /usr/local/bin/t4 -target-config "examples/t4/$name.yaml" \
      -seed 1 -n 3 -jobs 1 -json -save-failed-bundle "/results/$name-bundles" \
      > "/results/$name.jsonl" || status=$?
    cat "/results/$name.jsonl"
    if pgrep -ax t4 || grep -F fuss-crashfs /proc/self/mountinfo; then exit 99; fi
    exit "$status"
  ' check "$1"
}
cut_check t4-power-cut && cut_check t4-power-cut-majority
docker cp fuss-t4-check:/results/. "$stage/results"
```

For a non-PASS trial, use its JSON verdict verbatim. Inspect the saved
nemesis_events.json and summary.txt before attributing a failure. Preserve
the node stderr from the trial directory for any startup error. After
copying results, remove the runner and stop the in-memory emulator.

```sh
docker rm -f fuss-t4-check
docker stop fuss-t4-gcs
```

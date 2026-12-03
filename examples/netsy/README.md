# Netsy fault injection

These scenarios target Netsy revision [91a4e415](https://github.com/netsy-dev/netsy/tree/91a4e41599b461e18619cf07dd5c19b3b2035f8a). The checks exercise Netsy's documented acknowledgment guarantee: a write must be durable in object storage or on a replication quorum before Netsy acknowledges it. They also check whether reads through the etcd-compatible client API can be linearized with those writes. [Netsy goals](https://github.com/netsy-dev/netsy/blob/91a4e41599b461e18619cf07dd5c19b3b2035f8a/README.md#goals)

## Upstream development cluster

`make start NETSY_COUNT=3` checks ports, generates TLS certificates, builds `./cmd/netsy` with CGO and platform tags into `bin/netsy`, and starts one `go run ./cmd/dev-s3` and three Netsy instances under Overmind. The dev wrapper supplies environment variables for bind and advertise addresses, node ID, data directory, S3, and certificate paths. It uses `examples/config.jsonc` and supervises the binary in a restart loop. Fuss uses `exec` and manages restarts itself. [Makefile](https://github.com/netsy-dev/netsy/blob/91a4e41599b461e18619cf07dd5c19b3b2035f8a/Makefile) · [Dev launcher](https://github.com/netsy-dev/netsy/blob/91a4e41599b461e18619cf07dd5c19b3b2035f8a/scripts/dev/dev-netsy.sh)

| Listener | Development ports | Protocol |
| --- | --- | --- |
| Client API | 2378, 2388, 2398 | etcd-compatible gRPC with mutual TLS |
| Peer API | 2381, 2391, 2401 | Replication and peer RPCs over mutual TLS |
| Election | 18443, 18453, 18463 | s3lect HTTPS leadership probes |
| Health and metrics | 18080, 18090, 18100 | HTTP |

The client and peer APIs require TLS, including in local development. The upstream certificates cover loopback IP addresses and encode each node's identity. Fuss assigns ephemeral ports and advertises inbound proxy addresses for the client and peer APIs. Election HTTPS, health, and S3 stay on direct loopback listeners. [Development guide](https://github.com/netsy-dev/netsy/blob/91a4e41599b461e18619cf07dd5c19b3b2035f8a/docs/development.md) · [TLS configuration](https://github.com/netsy-dev/netsy/blob/91a4e41599b461e18619cf07dd5c19b3b2035f8a/docs/deployment/tls.md)

The dev S3 server is a filesystem-backed fake S3 service on port 4566, with bucket `netsy-dev` and default storage under `temp/dev-s3/`. Netsy registers nodes under `nodes/` and s3lect coordinates the Elector role through `leader/elector.json`. The Elector chooses the replication Primary. Fuss gives each trial a fresh S3 prefix and leaves object storage available during faults. [Dev S3 source](https://github.com/netsy-dev/netsy/blob/91a4e41599b461e18619cf07dd5c19b3b2035f8a/cmd/dev-s3/main.go) · [Election design](https://github.com/netsy-dev/netsy/blob/91a4e41599b461e18619cf07dd5c19b3b2035f8a/docs/design/leader-election.md)

The upstream data directories are `temp/data-1` through `temp/data-3`. Netsy opens `db.sqlite3` in WAL mode with `synchronous=FULL`. SQLite places `db.sqlite3-wal` and `db.sqlite3-shm` alongside the database. The power-cut scenario mounts all three files together via `NETSY_DATA_DIR`. [SQLite setup](https://github.com/netsy-dev/netsy/blob/91a4e41599b461e18619cf07dd5c19b3b2035f8a/internal/localdb/connect.go)

## Scenarios and limits

- `netsy-baseline.yaml` uses only `heal_all` on healthy links to drive the workload with zero injected faults.
- `netsy-partition-kill.yaml` blackholes both directions of the last observed Primary's peer links and kills the last observed Elector. A 25-second delayed restart gives s3lect time to fail over. Fuss samples weighted actions, so inspect the recorded schedule and role transitions before claiming that any seed exercised both actions or observed an Elector change.
- `netsy-power-cut.yaml` cuts one Primary and restarts it on the same crashfs data directory. A commented action selects a majority cut. The trial samples the Primary's quorum mode and whether the committed revision exceeds the persisted object-storage revision. Those samples identify periods with unflushed quorum state. They cannot identify the exact write path of every client acknowledgment.

The workload uses `etcdctl get --consistency=l` and single-key `etcdctl txn` writes. Netsy accepts a `mod_revision` equality comparison rather than standalone `Put` or a value comparison. The adapter reads the current value and revision, checks the expected value for CAS, and submits a revision-guarded mutation. A contender can cause a put or CAS to fail. A write transport error is recorded as `info` because it can occur after commit. The Porcupine check covers successful and indeterminate operations. The final read-back checks acknowledged keys across all three client endpoints. [Transaction parser](https://github.com/netsy-dev/netsy/blob/91a4e41599b461e18619cf07dd5c19b3b2035f8a/internal/primary/leader_txn.go#L382-L457) · [etcdctl transaction format](https://github.com/etcd-io/etcd/blob/v3.7.4/etcdctl/ctlv3/command/txn_command.go)

The harness reads Netsy's public health and metrics endpoints and uses the etcd API. It does not inspect or write database files. Role observations, quorum samples, and client diagnostics are recorded outside the data directories in retained trial directories. Degraded replicas are documented to serve potentially stale reads. A partition-time `NONLINEARIZABLE` verdict therefore needs to be separated from a post-recovery missing acknowledged write. The pinned SQLite driver uses `MAP_SHARED` for the WAL shared-memory file, and crashfs disables direct-I/O shared mappings. This can prevent Netsy startup on the mount. Such a startup failure would be a harness compatibility result. [Read compatibility](https://github.com/netsy-dev/netsy/blob/91a4e41599b461e18619cf07dd5c19b3b2035f8a/docs/design/etcd-compatibility.md) · [Crashfs semantics](../../internal/crashfs/README.md)

## Run order after scenario approval

Run from the Fuss repository root. Use Go 1.27.4, a C compiler, `curl`, `jq`, and `openssl`. Build the unmodified target and use the matching client from the [etcd v3.7.4 release](https://github.com/etcd-io/etcd/releases/tag/v3.7.4).

```sh
mkdir -p /tmp/fuss-netsy-bin
make -C /tmp/netsy build
(cd /tmp/netsy && go build -o bin/dev-s3 ./cmd/dev-s3)
archive=$(mktemp -d /tmp/fuss-netsy-etcdctl.XXXXXX)
arch=$(go env GOARCH)
curl -fsSL "https://storage.googleapis.com/etcd/v3.7.4/etcd-v3.7.4-darwin-$arch.zip" -o "$archive/release.zip"
unzip -p "$archive/release.zip" "etcd-v3.7.4-darwin-$arch/etcdctl" > /tmp/fuss-netsy-bin/etcdctl
chmod 755 /tmp/fuss-netsy-bin/etcdctl
go build -o /tmp/fuss-netsy-bin/fuss .
export PATH="/tmp/fuss-netsy-bin:$PATH"
run=$(mktemp -d /tmp/fuss-netsy-run.XXXXXX)
export FUSS_NETSY_CERTS="$run/certs"
NETSY_CERTS_DIR="$FUSS_NETSY_CERTS" bash /tmp/netsy/scripts/dev/certs.sh 3
export FUSS_NETSY_S3_ENDPOINT=http://127.0.0.1:4566
```

On the inspection host the selected macOS 27.0 SDK failed at link time. Building with `SDKROOT=/Library/Developer/CommandLineTools/SDKs/MacOSX26.5.sdk` selected the installed compatible SDK.

Start dedicated object storage and keep it up for both local runs. Stop and reap it when finished.

```sh
/tmp/netsy/bin/dev-s3 -addr 127.0.0.1:4566 -bucket netsy-dev -dir "$run/s3" >"$run/s3.log" 2>&1 &
s3_pid=$!
trap 'kill "$s3_pid" 2>/dev/null; wait "$s3_pid" 2>/dev/null' EXIT
curl --fail --retry 15 --retry-connrefused --retry-delay 1 "$FUSS_NETSY_S3_ENDPOINT/netsy-dev" >/dev/null
```

Run the zero-fault baseline first and save its output. The gate requires three PASS trials, three ready nodes per trial, acknowledged operations, and zero processes in the recorded topology groups after Fuss exits.

```sh
fuss -target-config examples/netsy/netsy-baseline.yaml -target /tmp/netsy/bin/netsy \
  -seed 1 -n 3 -json -save-failed-bundle "$run/baseline-failures" >"$run/baseline.jsonl"
jq -es 'map(select(.type == "trial")) | length == 3 and
  all(.[]; .verdict == "PASS" and .evidence.acks > 0 and
    (.evidence.topology | length == 3 and all(.[]; .ready)))' "$run/baseline.jsonl"
jq -r 'select(.type == "trial") | .evidence.topology[].pid' "$run/baseline.jsonl" >"$run/node-pgids"
ps -axo pgid= | awk 'NR == FNR { nodes[$1] = 1; next } $1 in nodes { print; found = 1 } END { exit found }' "$run/node-pgids" -
```

After the baseline gate passes, run the five local fault seeds.

```sh
fuss -target-config examples/netsy/netsy-partition-kill.yaml -target /tmp/netsy/bin/netsy \
  -seed 1 -n 5 -json -save-failed-bundle "$run/partition-failures" >"$run/partition.jsonl"
```

Run the three power-cut seeds in Linux with an accessible `/dev/fuse` and `fusermount3`. The container needs permission to perform the FUSE mounts. Build the same Netsy revision and the same client inside the container, then run the storage service and Fuss as `nobody` in a writable copy of the Fuss workspace. From that copy, with the Linux binaries and certificates available in `/work/run` and dev-s3 listening on loopback, invoke:

```sh
runuser -u nobody -- env PATH="/work/run:$PATH" FUSS_NETSY_CERTS=/work/run/certs \
  FUSS_NETSY_S3_ENDPOINT=http://127.0.0.1:4566 /work/run/fuss \
  -target-config examples/netsy/netsy-power-cut.yaml -target /work/run/netsy \
  -seed 1 -n 3 -json -save-failed-bundle /work/run/power-cut-failures > /work/run/power-cut.jsonl
```

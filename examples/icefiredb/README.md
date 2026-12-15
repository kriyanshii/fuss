# IceFireDB Web2 register checks

Inspected revision `55ef6acf55f1928ccf2197d78311e3155f0f2178`. The
Makefile builds the root Go package. That package imports Web3 drivers
even when the runtime uses its default local GoLevelDB application store.
The vendor tree is missing packages imported by the CRDT and IPFS log drivers.

```sh
git clone --depth 1 https://github.com/IceFireDB/IceFireDB /tmp/IceFireDB
(cd /tmp/IceFireDB && CGO_ENABLED=0 go build -mod=readonly -o /tmp/icefiredb-server .)
go build -o examples/uhaha/resp-client ./examples/uhaha
go build -o /tmp/icefiredb-fuss-cli .
```

The `start-barrier.sh`, `kvcli.sh`, and power-cut scenarios additionally require `redis-cli` (for RESP `SET`/`GET` and leader polling) and `perl` (to detach the leader poller via `POSIX::setsid()` and probe loopback ports). `start-p1-single.sh` uses its 5th argument as the binary path, falling back to `FUSS_TARGET_BINARY` or `/usr/local/bin/IceFireDB`.

Each node shares a listener between RESP and Raft. The launcher supplies
the loopback bind address with `-a`, its owner-aware Fuss proxy with
`--advertise`, a stable numeric ID with `-n`, and the node directory with
`-d`. Node 1 bootstraps. Fresh followers join its proxy with `-j`.
The shared uhaha readiness probe records join markers outside the data
directory. Restarts reuse persisted membership. The only clock override
is `--localtime`. Follower reads remain closed by default.

The client issues GET and SET through the proxies. These are ordinary
register operations with no CAS requirement. Porcupine checks the history,
the set property requests final read-back, and the quiet window requires
five successful operations. The baseline schedules only heal_all. The
partition scenario samples nodes, so a leader hit depends on the seed.
Its coverage properties record isolation, kills and overlap with operations.

The default Raft LevelDB store lives under `<data_dir>/IceFireDB/<id>/store`;
Ledis opens its application data under the sibling `main.db` directory.
The default Raft High setting requests synchronous writes. `--nosync`
selects Medium and is a possible negative control. A surviving quorum
can mask a single node's loss. The default GoLevelDB file storage uses
ordinary I/O. The optional Bolt backend requires shared mmap, which
Fuss crashfs rejects. The power-cut scenario mounts the whole node
directory and retains the default sync mode. `crashfs` `power_cut`
requires Linux with `/dev/fuse`. The single-node case is
`icefiredb-p1-single.yaml` (`start-p1-single.sh`). The 3-node barrier
case is `icefiredb-barrier.yaml` (`start-barrier.sh`, `kvcli.sh`), and
the 3-node correlated all-node power-cut case is `icefiredb-powercut-all.yaml`
(`power_cut` with `scope: all`, using `start-barrier.sh` and `kvcli.sh`).

## Approved run sequence

From the Fuss root, after check approval, run the baseline and verify
three PASS trial verdicts in the JSON plus an empty process listing for
the target after teardown. Then run the partition schedule.

```sh
scenario=examples/icefiredb/icefiredb
/tmp/icefiredb-fuss-cli -target /tmp/icefiredb-server -target-config "${scenario}-baseline.yaml" -n 3 -jobs 1 -json
pgrep -fl '^/tmp/icefiredb-server( |$)'
/tmp/icefiredb-fuss-cli -target /tmp/icefiredb-server -target-config "${scenario}-partition-kill.yaml" -n 5 -jobs 2 -auto-shrink -json
```

For power cuts build all three binaries for Linux in the container. Use a
workspace writable by nobody, an accessible /dev/fuse, and a working
fusermount helper. From that workspace run:

```sh
runuser -u nobody -- /tmp/icefiredb-fuss-cli -target /tmp/icefiredb-server -target-config examples/icefiredb/icefiredb-power-cut.yaml -n 3 -jobs 1 -json
runuser -u nobody -- /tmp/icefiredb-fuss-cli -target /tmp/icefiredb-server -target-config examples/icefiredb/icefiredb-powercut-all.yaml -n 5 -seed 1 -jobs 1 -json
```

For a correctness or recovery failure, retain the seed, JSON and bundle.
Compare the same workload and fault schedule against the upstream kvdb
target from examples/uhaha before attributing a defect. IceFireDB's go.mod
replaces tidwall/uhaha with IceFireDB/uhaha v0.12.1.

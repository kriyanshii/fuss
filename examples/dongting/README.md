# Dongting

Three-node [Dongting](https://github.com/dtprj/dongting) DtKV cluster at commit `962b86657ff0fd40820c16cd4bb629ae45f84bbf` (group id `1`). Leave the Dongting jars unmodified. Not run in CI. Receipts below used OpenJDK 17.0.21.1 on Linux arm64.

The promise under test is linearizable KV: `README.md:37-38` ("supports linear consistency general K/V operations") and `KvClient.java:49` ("All reads are linearizable lease reads"). The workload issues `get`, `put`, and `compareAndSet`.

## Build

Use a native arm64 JDK 17. Do not use the x86_64 Java 26 install.

```sh
export JAVA_HOME="/path/to/jdk-17"
export PATH="$JAVA_HOME/bin:$PATH"
git clone https://github.com/dtprj/dongting.git /tmp/dongting
git -C /tmp/dongting checkout --detach 962b86657ff0fd40820c16cd4bb629ae45f84bbf
mvn -f /tmp/dongting/pom.xml -B clean package -DskipUTs
mkdir -p examples/dongting/bin/lib
cp /tmp/dongting/target/dongting-dist/lib/*.jar examples/dongting/bin/lib/
cp /tmp/dongting/client/target/dongting-client-0.8-SNAPSHOT.jar examples/dongting/bin/dongting-client.jar
examples/dongting/scripts/build-worker.sh
```

## What each node is given

`examples/dongting/scripts/start-node.sh` writes `${dir}/dongting-node${i}.config.properties` and `${dir}/dongting-node${i}.servers.properties` outside `${data_dir}`, starts the HTTP read-back bridge on `${client_port}`, then `exec`s `Bootstrap` in the foreground with `-Xms256m -Xmx256m`. Stdout and stderr stay attached for `node_*.log`. SIGKILL hits the JVM.

| Setting | Value |
| --- | --- |
| `nodeId` | `${i}+1` |
| `replicatePort` | `${port}` (peer-proxy upstream) |
| `servicePort` | `${port_service}` |
| `electTimeout` | `1500` |
| `heartbeatInterval` | `700` (`SimpleRaftGroupIT`) |
| `syncForce` | `true` |
| `dataDir` | `${data_dir}` |
| `servers` | `1,${node_proxy_addr_0};2,${node_proxy_addr_1};3,${node_proxy_addr_2}` |
| `group.1.nodeIdOfMembers` | `1,2,3` |

## Workload

The Java `pipe_kv` worker uses only `dongting-client.jar` and the JDK. Keys never contain `.`. Empty values are never sent. A successful `get` returns the value Dongting actually returned, including a stale lease read. `put` and `cas` return `ok` only after `KvClient` returns. Timeouts and network errors return `info`.

Fuss `set` / Porcupine read-back is HTTP after the pipe workers stop. The bridge on `${client_port}` serves `GET /kv/<key>` from that node's service port. `${client_addrs}` are those HTTP proxies.

`check.convergence` reads every `StatusOK` and `StatusInfo` put/cas from `FUSS_HISTORY_PATH`. A `StatusInfo` write may still have committed after a timeout, so the live value on each node must be a member of that combined set. Keys that received a `StatusOK` write must still be present. Failures append to `${dir}/verify-errors.log`. Stdout is a SHA-256 of the sorted `key=value` dump.

## Run

Crashfs scenarios need Linux `/dev/fuse` and `fusermount3`. Keep `TMPDIR` and `-save-bundle` output outside the git worktree:

```sh
export JAVA_HOME="/path/to/jdk-17"
export PATH="$JAVA_HOME/bin:$PATH"
mkdir -p /tmp/dongting-trials /tmp/dongting-bundles
export TMPDIR=/tmp/dongting-trials

go run . -target-config examples/dongting/scenario_dongting.yaml -seed 1 -n 10 -json

go run . -target-config examples/dongting/scenario_dongting_partition.yaml \
  -seed 1 -n 1 -json \
  -save-bundle /tmp/dongting-bundles/partition-seed-1

go run . -target-config examples/dongting/scenario_dongting_crashfs.yaml \
  -seed 1 -n 1 -json \
  -save-bundle /tmp/dongting-bundles/crashfs-seed-1

go run . -replay-bundle /tmp/dongting-bundles/crashfs-seed-1 \
  -repeat 10 -replay-min-matches 10 -json

go run . shrink /tmp/dongting-bundles/crashfs-seed-1 \
  -out /tmp/dongting-bundles/crashfs-seed-1-shrunk

go run . explain /tmp/dongting-bundles/crashfs-seed-1
go run . explain /tmp/dongting-bundles/crashfs-seed-1-shrunk
```

## Observed results

Judged from Fuss `-json` on commit `962b86657ff0fd40820c16cd4bb629ae45f84bbf` and OpenJDK 17.0.21.1.

Zero-fault `scenario_dongting.yaml` seed 1 printed `PASS` with `acks=223`. The 10-run control from seed 1 printed `PASS` 10/10, summary `acks=2134`, and every trial had `acks > 0`.

| Scenario | Seed | Verdict | acks | Fault hits |
| --- | ---: | --- | ---: | --- |
| `scenario_dongting_partition.yaml` | 1 | `PASS` | 345 | `cut_link=1`, `pause_node=1`, `kill_node=1`, `fault_during_inflight=1` |
| `scenario_dongting_partition.yaml` | 2 | `PASS` | 457 | `cut_link=1`, `pause_node=1`, `kill_node=0` (`UNMET_SOMETIMES`; unverified for `kill_node`) |
| `scenario_dongting_partition.yaml` | 3 | `PASS` | 459 | `cut_link=1`, `pause_node=1`, `kill_node=1`, `fault_during_inflight=1` |
| `scenario_dongting_crashfs.yaml` | 1 | `NONLINEARIZABLE` | 514 | `power_cut=1`, `fault_during_inflight=1`, two cuts each `dropped_dir_ops=15` |
| `scenario_dongting_crashfs.yaml` | 2 | `NONLINEARIZABLE` | 537 | `power_cut=1`, `fault_during_inflight=1`, two cuts each `dropped_dir_ops=15` |
| `scenario_dongting_crashfs.yaml` | 3 | `NONLINEARIZABLE` | 551 | `power_cut=1`, `fault_during_inflight=1`, two cuts each `dropped_dir_ops=15` |
| `scenario_dongting_crashfs_eio.yaml` | 1 | `PASS` | 759 | `disk_error=1` |
| `scenario_dongting_crashfs_eio.yaml` | 2 | `PASS` | 760 | `disk_error=1` |
| `scenario_dongting_crashfs_eio.yaml` | 3 | `PASS` | 714 | `disk_error=1` |

A later seed-1 crashfs run on current `main` printed `NONLINEARIZABLE` with `acks=542`, `power_cut=1`, and `fault_during_inflight=1`. After `power_cut` at 8.42s, a confirmed get on `k0` returned `""` even though `v4-37` had already been acknowledged at 7.88s.

`#15` replay of that seed-1 bundle:

- `-replay-bundle -repeat 10 -json` printed `expected=(NONLINEARIZABLE, nonlinearizable, label="")`, `matched=10`, `total=10`, `passed=0`, `diverged=false`, `outcome=REPRODUCED`, `repro_rate=10/10`, `acks=5253`.
- `-replay-min-matches 10` exited `0`. `-replay-min-matches 5` also printed `10/10` and exited `0`.
- The saved bundle recorded an empty label, so replay compared `(verdict, reason)` only (`label_checked=false`, `reason_checked=true`).
- The 10-run 0-fault control on the same jars printed `PASS` 10/10.
- `fuss shrink` reduced 2 recorded actions to 1 `power_cut` in 7 trials and printed `repro_rate=3/3`. The kept cut reported `dropped_files=0`, `dropped_bytes=0`, `dropped_dir_ops=15`.
- `fuss explain` on the original bundle: after `power_cut` at 8.42s, a confirmed get on `k0` returned `""` even though `v4-37` had already been acknowledged at 7.88s.
- `fuss explain` on the shrunk bundle: after `power_cut` at 20.43s, a confirmed get on `k0` returned `""` even though `v2-98` had already been acknowledged at 20.10s. Shrunk `triage.json` recorded `repro_rate=3/3`.

Current upstream `master` `4c1c5e4e8ba74bb6b513c8e1482255e672986f04` includes `2f729c82f` (`fix: fsync parent directories for Raft and dtmq storage (#15)`). That build did not start under this harness: every node logged `Missing group.1.stateMachine (expected dtkv or dtmq)`, Fuss printed `FAIL` with `acks=0`, and `power_cut` hits were `0`. That run is unverified.

## Limits

- The start script writes config, `service_${i}`, and bridge logs under the trial directory. It does not write Dongting's `${data_dir}`.
- Convergence reads keys through `KvClient` on the local service port. It does not open files under `${data_dir}`.
- `-Xms256m -Xmx256m` is smaller than `start-dongting.sh` (`-Xms4g -Xmx4g`) so three local nodes fit. Heap size is a JVM flag, not a Dongting config key.
- Quote Fuss's `-json` `verdict` for a trial.

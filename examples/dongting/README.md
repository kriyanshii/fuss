# Dongting

Three-node [Dongting](https://github.com/dtprj/dongting) DtKV cluster at commit `962b86657ff0fd40820c16cd4bb629ae45f84bbf` (`master`, group id `1`). Leave the Dongting jars unmodified. Not run in CI.

The promise under test is linearizable KV: `README.md:37-38` ("supports linear consistency general K/V operations") and `KvClient.java:49` ("All reads are linearizable lease reads"). The workload issues `get`, `put`, and `compareAndSet`.

## Build

Use a native arm64 JDK 17. Do not use the x86_64 Java 26 install.

```sh
export JAVA_HOME="/Users/kriyanshi/Library/Java/JavaVirtualMachines/jbr-17.0.14/Contents/Home"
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

## Limits

- The start script writes config, `service_${i}`, and bridge logs under the trial directory. It does not write Dongting's `${data_dir}`.
- Convergence reads keys through `KvClient` on the local service port. It does not open files under `${data_dir}`.
- `-Xms256m -Xmx256m` is smaller than `start-dongting.sh` (`-Xms4g -Xmx4g`) so three local nodes fit. Heap size is a JVM flag, not a Dongting config key.
- Quote Fuss's `-json` `verdict` for a trial.

[![Go Reference](https://pkg.go.dev/badge/github.com/kriyanshii/fuss.svg)](https://pkg.go.dev/github.com/kriyanshii/fuss) [![Codecov](https://codecov.io/gh/kriyanshii/fuss/graph/badge.svg)](https://codecov.io/gh/kriyanshii/fuss)

# fuss

fuss is Jepsen-style linearizability and crash-consistency testing for unmodified binaries.

Define the cluster, the fault, and the check in one scenario file, then replay that seed.

It runs in seconds in GitHub Actions, with no root, no VMs, and no Clojure.

Paste this into a coding agent:

> Read `https://raw.githubusercontent.com/kriyanshii/fuss/main/llms.txt` and `https://raw.githubusercontent.com/kriyanshii/fuss/main/skills/fuss/SKILL.md` and follow them to crash-test this program.

Window of the seed-1 hraftd trace (`notes/runs/hraftd-seed1/porcupine.html`). Fuss verdict `NONLINEARIZABLE`. The red mark is Porcupine's first illegal linearization point.

![hraftd seed 1 Porcupine trace, first illegal linearization point](docs/hraftd-seed1-porcupine.png)

## 15-second quickstart

How a checker can report a pass that the history does not support: [Three ways chaos tests lie](https://kriyanshii.github.io/blog/three-ways-chaos-tests-lie/). Your own binary: [Test Your Own Distributed Binary in 5 Minutes](docs/quickstart.md). The v1.0.0 contract for exit codes, `-json` fields, failure bundles, and accepted YAML keys is [STABILITY.md](STABILITY.md). Release notes are in [CHANGELOG.md](CHANGELOG.md).

Go 1.27.2+. Prebuilt Linux and macOS binaries, plus `checksums.txt`, are on the [GitHub Releases](https://github.com/kriyanshii/fuss/releases) page.

```bash
go install github.com/kriyanshii/fuss@v1.2.0
fuss init --binary ./my-server > my.yaml
fuss init --template raft --binary ./my-cluster > my.yaml
```

```bash
docker run --rm --device /dev/fuse --cap-add SYS_ADMIN ghcr.io/kriyanshii/fuss:v1.2.0 -self-check
docker run --rm ghcr.io/kriyanshii/fuss:v1.2.0 init --binary ./my-server > my.yaml
docker run --rm ghcr.io/kriyanshii/fuss:v1.2.0 init --template raft --binary ./my-cluster > my.yaml
```

The image is multi-arch (`linux/amd64`, `linux/arm64`) and bundles `fuss` with `fuse3`/`fusermount3` and `bash`, `curl`, `jq`, and `procps`. `--device /dev/fuse --cap-add SYS_ADMIN` is required only for `crashfs` `power_cut` scenarios, and lets macOS users run Linux `crashfs` power-cut tests inside Docker without native Linux FUSE.

```bash
docker run --rm --device /dev/fuse --cap-add SYS_ADMIN -v "$PWD:/work" ghcr.io/kriyanshii/fuss:v1.2.0 -target-config /work/target.yaml -n 5 -junit-xml /work/report.xml
```

## Scenario

Three nodes, one fault, and Porcupine linearizability. `check.porcupine` is the linearizability check: a legal history passes, and an illegal one is `NONLINEARIZABLE`. Every field is in [skills/fuss/CONFIG.md](skills/fuss/CONFIG.md). A longer layout is in [docs/quickstart.md](docs/quickstart.md).

```yaml
name: mykv
binary:
  default: mykv
topology:
  nodes: 3
  client_via_proxy: true
  data_dir: "${dir}/node${i}"
  ports:
    base: 0
  proxy_mode: per_node_owned
  peers:
    via_proxy: true
  start:
    - ${binary}
    - --data-dir=${data_dir}
    - --listen-client=127.0.0.1:${client_port}
  ready:
    file: "${data_dir}/ready"
    timeout: 10s
nemesis:
  duration: 8s
  interval: 2s
  quiet_period: 2s
  actions:
    - type: isolate_node
      target: random
      mode: blackhole
workload:
  driver: http_kv
  timeout: 500ms
  targets: "${client_addrs}"
  put:
    method: PUT
    url: "http://${target}/kv/${key}"
    body: "${value}"
  get:
    method: GET
    url: "http://${target}/kv/${key}"
check:
  porcupine:
    timeout: 8s
```

```bash
fuss -target-config my.yaml -target /path/to/your-binary -seed 1 -n 1 -json
```

## Jepsen, Antithesis, and fuss

fuss tests unmodified distributed system binaries under reproducible network and process faults on a laptop or in standard CI, without root, iptables, Docker-in-Docker, or a JVM/Clojure setup.

It does not replace a full-stack deterministic hypervisor like [Antithesis](https://antithesis.com/) (target goroutines, clocks, and disk I/O remain non-deterministic), nor does it replace multi-host [Jepsen](https://github.com/jepsen-io/jepsen) clusters. Instead, fuss gives you a single static Go binary for seeded, reproducible black-box fault injection with built-in [Porcupine](https://github.com/anishathalye/porcupine) linearizability checking and failure bundles.

| | Jepsen | Antithesis | fuss |
| --- | --- | --- | --- |
| Setup overhead | Multi-host cluster and a Clojure/JVM toolchain | Full-stack deterministic hypervisor | One static Go binary and one YAML file |
| Root / VM requirements | Separate hosts | A hypervisor around the target | No root, no iptables, no VMs, no Docker-in-Docker |
| Deterministic replay / shrinking | Multi-host histories in `history.edn` | Deterministic threads, clocks, and disk I/O | `--seed`, `-replay-bundle`, and `fuss shrink` replay and shrink the fault schedule. Target goroutines, clocks, and disk I/O stay non-deterministic |
| CI speed | Multi-host jobs | Hypervisor jobs | GitHub Actions on a standard runner. `-self-check` is one command. `-jobs` runs seeds in parallel |

## Fuss vs. Deterministic Hypervisors

Fuss is a seeded, zero-root checker for unmodified binaries. Workers IO and Antithesis run the system inside a deterministic hypervisor. The table uses each product's published positioning as of December 2026.

| | Fuss | Workers IO | Antithesis |
| --- | --- | --- | --- |
| License & Pricing | MIT, `$0`, on a laptop or standard GitHub Actions | Closed source. Professional is `$1,750/mo` billed annually or `$2,500/mo` monthly for managed cloud or BYOC; Enterprise is sales-led | Closed source. Teams is a published monthly plan; Enterprise is custom / sales-led |
| Target Integration | Unmodified binaries, zero SDK | Python SDK (`flows`, `resources`, `promises`) plus a digital-twin model of the system | Containerized x86 system in the hypervisor; SDK assertions are optional |
| Fault & Execution Model | Userspace FUSE power-cut (`crashfs`), TCP proxy, process signals. Target threads, clocks, and disk I/O stay non-deterministic | Deterministic hypervisor, virtual clocks, snapshot branching | Deterministic hypervisor, virtual clocks, snapshot branching |
| Unsynced Parent-Dir Power-Cut | Built-in `crashfs` directory-sync tracking. Parent-directory `fsync` bugs found in OpenBao, VaultS3, and IceFireDB; Dagu `crashfs` `power_cut` scenarios drop unsynced directory entries | Hypervisor-level disk and crash models | Hypervisor-level storage and fault models |
| Linearizability | Built-in Porcupine (`history.CheckPorcupine`) | User-authored checks | User-authored properties / SDK assertions |
| Proof the Run Explored | `fault_action_fired`, `dropped_dir_ops`, exit `1` on `UNMET_SOMETIMES`, exit `3` (`CONTROL BROKEN`), `-step-summary` | Managed dashboards and run reports | Managed dashboards and reports |
| Anti-Gaming & CI Regressions | `-regressions` pinned seeds with SHA-256 `lock_files` check locking, plus `-replay-bundle` | `workersio/skills`, handoff bundles, and deterministic seeds | Deterministic replay of hypervisor seeds |

When to choose a deterministic hypervisor instead: pick Workers IO or Antithesis when you need thread-interleaving determinism, virtualized clock skew, massive VM snapshot branching, or syscall-level injection. Fuss replays the fault schedule from `--seed`; it does not freeze the target's goroutines, clocks, or disk I/O.

## Trophy case

The 10/10 `-replay-bundle` gate applies from [IceFireDB#1082](https://github.com/IceFireDB/IceFireDB/issues/1082) onward. Seeds, ack counts, and the rest of the matrix, including netsy, Oxia, and t4, are in [docs/benchmarks.md](docs/benchmarks.md). Release notes are in [CHANGELOG.md](CHANGELOG.md).

| Target | What it showed |
| --- | --- |
| [Liftbridge](https://github.com/liftbridge-io/liftbridge) `master` (`f11b4395`), [liftbridge#569](https://github.com/liftbridge-io/liftbridge/issues/569), [PR #571](https://github.com/liftbridge-io/liftbridge/pull/571) | Power cut wipes `$data_dir/liftbridge` to 0 bytes, clobbers `--id` with `""`, panicking Raft (`nats: invalid subject`) on every restart. Scenario: [`liftbridge-powercut.yaml`](examples/liftbridge/liftbridge-powercut.yaml). |
| [Liftbridge](https://github.com/liftbridge-io/liftbridge) `master` (`f11b4395`), [liftbridge#570](https://github.com/liftbridge-io/liftbridge/issues/570) | `FetchPartitionMetadata` / `Subscribe` expose a rolled-back high watermark after leader crash/restart (the same [#562](https://github.com/liftbridge-io/liftbridge/issues/562) `waitTermCommitted` gap, left open outside `GetCursor`). Scenario: [`liftbridge-partition.yaml`](examples/liftbridge/liftbridge-partition.yaml). |
| [OpenBao v2.7.3](https://github.com/openbao/openbao) (`0439ef58`, unpatched on `main` `ea93649`), [openbao#4690](https://github.com/openbao/openbao/issues/4690) | Missing parent-directory `fsync` in Integrated Storage drops new Raft directories on `power_cut` (`dropped_files=0`, `dropped_dir_ops=5`/node) and triggers 10/10 split-brain under declarative `initialize`. Scenario: [`openbao-powercut-all.yaml`](examples/openbao/openbao-powercut-all.yaml). |
| [IceFireDB 1.0.0-rc.1](https://github.com/IceFireDB/IceFireDB) (`55ef6acf`), [IceFireDB#1082](https://github.com/IceFireDB/IceFireDB/issues/1082), fixed in [PR #1083](https://github.com/IceFireDB/IceFireDB/pull/1083) | Missing parent-directory `fsync` on Raft storage init (`NONLINEARIZABLE`, `dropped_dir_ops=9`). Fixed in `fb09fa23` by [@BlockCraftsman](https://github.com/BlockCraftsman): 10/10 `-replay-bundle` `PASS`, 5/5 single-node (`1,384` acks), 5/5 three-node power cuts (`510` acks). |
| [Dagu v2.30.1](https://github.com/dagucloud/dagu) (`a072ca33`), [dagu#5168](https://github.com/dagucloud/dagu/issues/5168), fixed in [PR #5172](https://github.com/dagucloud/dagu/pull/5172) | Missing parent-directory `fsync` on new run, attempt, and queue directories drops acknowledged DAG runs on `power_cut` (`LOST_RUN`, 27 of 55 acked runs missing on seed-1 control). Fixed in `93590623` by [@pcbeingused33](https://github.com/pcbeingused33) and merged by [@yohamta0](https://github.com/yohamta0) (`MkdirAllDurable` plus parent-dir sync on initial `status.jsonl`): 10/10 `-replay-bundle` `PASS` on both scenarios (`-json` verdict, `missing=0`, `542` warm / `537` cold acks), and 5/5 fresh power cuts `PASS` each (`273` warm / `271` cold acks, `missing=0`, `failed=2` per run). Post-fix cuts still drop 362–473 directory ops and `dropped_bytes=261`. `fault_during_inflight` was unmet on both unpatched controls, warm replay 8, and fresh warm seed 1, so those four runs exited 1 while the `-json` verdicts stayed `LOST_RUN` (unpatched) and `PASS` (fixed). Scenarios: [`dagu-powercut-warm.yaml`](examples/dagu/dagu-powercut-warm.yaml), [`dagu-powercut.yaml`](examples/dagu/dagu-powercut.yaml). |
| [VaultS3](https://github.com/Kodiqa-Solutions/VaultS3) (`1794fa5c`), [VaultS3#66](https://github.com/Kodiqa-Solutions/VaultS3/issues/66), fixed in [v5.0.18](https://github.com/Kodiqa-Solutions/VaultS3/releases/tag/v5.0.18) | Missing parent-directory `fsync` on a newly created `metadata_dir` (`dropped_dir_ops=2`, drops `vaults3.db`) and on bucket/parent folders under `data_dir` (`dropped_dir_ops=45`, GET returns 404 `NoSuchKey`) drops HTTP 200 writes on `power_cut` (`LOST WRITE`, `dropped_dir_ops=47` combined). Fixed in `043273d3` by [@eniz1806](https://github.com/eniz1806) (syncs new parent, bucket, and metadata directories before returning 200): 10/10 `-replay-bundle` `PASS` on all three scenarios (`-json` verdict), and 5/5 fresh power cuts `PASS` each (`788`, `788`, and `790` acks, `dropped_dir_ops=0`). Scenarios: [`vaults3-powercut.yaml`](examples/vaults3/vaults3-powercut.yaml), [`vaults3-ab-meta.yaml`](examples/vaults3/vaults3-ab-meta.yaml), [`vaults3-ab-data.yaml`](examples/vaults3/vaults3-ab-data.yaml). |
| [dagucloud/dagu#3295](https://github.com/dagucloud/dagu/pull/3295) | Admission rollback and leftover run-lock handling. The PR adds a rollback guard on acknowledged admissions, skips the run lock when an admission is already acknowledged, and updates retry messaging for leftover locks. |
| [nats-server](https://github.com/nats-io/nats-server) [v2.15.3](https://github.com/nats-io/nats-server) | [nats-server#7564](https://github.com/nats-io/nats-server/issues/7564): `power_cut` `scope: all` reproduced the known 2-minute `sync_interval` (3/3 `NONLINEARIZABLE`). [nats-server#6557](https://github.com/nats-io/nats-server/issues/6557): default `AllowDirect` histories went `NONLINEARIZABLE` on seeds 3 and 5. |

Seed 1 of [`repkv-bug.yaml`](examples/repkv/repkv-bug.yaml), run twice. The `-json` trial line is the second run with `dir`, `topology`, and `isolate` omitted.

```text
$ fuss -target-config=examples/repkv/repkv-bug.yaml -target=/tmp/repkv -seed=1 -n=1
fuss: repkv-bug = /tmp/repkv (from -target)
seed=1 LOST WRITE phase=before-start killed=true status=unknown delay=34ms took=544ms
  dir=/var/folders/kl/dbmf_xpn2qq5lmdt_9wj1l1w0000gn/T/fuss-repkv-bug-1-73007632
0/1 PASS
$ fuss -target-config=examples/repkv/repkv-bug.yaml -target=/tmp/repkv -seed=1 -n=1 -json
{"dir_kept":true,"evidence":{"acks":1,"check":{"out":"LOST WRITE read_from=node_1 leader=self after_cut=yes value_missing=yes key=1-0\n"},"delay_ms":33.345,"exit":-1,"killed":true,"status":"unknown","took_ms":63.052},"label":"before-start","mode":"repkv-bug","seed":1,"type":"trial","verdict":"LOST WRITE"}
{"acks":1,"fail":1,"mode":"repkv-bug","pass":0,"seeds":1,"type":"summary"}
```

## CLI

| Flag | Default | What it does |
| --- | --- | --- |
| `-target-config` | | Path to a YAML scenario. |
| `-target` | | Target binary. Overrides `binary.default`. |
| `-seed` | `1` | First seed. The same seed replays the same run. |
| `-n` | `1` | Number of seeds, starting at `-seed`. |
| `-jobs` | `1` | Concurrent seeds. Ephemeral ports are reserved per trial. |
| `-json` | off | One JSON line per trial, control, and summary. |
| `-save-failed-bundle` | | Each non-PASS seed under `<dir>/seed-<seed>/`. |
| `-replay-bundle` | | Replay a saved bundle. Exit 0 means the replay matched the saved verdict. |

`fuss explain <bundle-dir>` prints a plain-English breakdown of a saved bundle (what broke, which fault was active, a short timeline, a few log clues, and the replay command). `--format` is `text` (default), `md`, or `json`. Exit 0 means the bundle was read. A failed verdict still exits 0. Exit 2 means the bundle could not be loaded. Read that before the target's source. The verdict stays the `-json` field.

Every flag is in [docs/cli.md](docs/cli.md). `fuss -h` prints the same list. Exit codes are in [STABILITY.md](STABILITY.md).

## crashfs

Enable `topology.crash_fs: true` to mount a per-node rootless FUSE crash filesystem (`/dev/fuse` + `fusermount3`/`fusermount`, no `sudo`) at each node's `${data_dir}`. See [internal/crashfs/README.md](internal/crashfs/README.md) for full semantics.

| Action | Effect |
| --- | --- |
| `power_cut` | Freezes the targeted mount(s), kills and drains each targeted node's process group, discards unsynced regular-file writes and truncations (bytes not persisted via `fsync`/`fdatasync` or `O_SYNC`/`O_DSYNC`), unfreezes, and restarts the node(s) after `restart_delay`. Opt-in `torn_writes: true` instead persists a seeded prefix of unsynced dirty sectors (`sector_size`, default 4096) and reports `torn_files` and `torn_bytes` when they are non-zero. |

- **`scope`** selects blast radius: `single` (default, one node via `target`), `majority` (`floor(N/2)+1` running nodes simultaneously), or `all` (all running nodes simultaneously, simulating a rack/cluster power outage).
- **Caveats (stated plainly):**
  - Unsynced directory entries roll back on a cut. Sync the parent directory after creating, replacing or removing a name. See the [crashfs model](internal/crashfs/README.md).
  - Cached write-through FUSE supports shared mappings and local file locks. A power cut drains the affected process groups, unmounts each old session, rolls back offline, and remounts before restart. See [crashfs](internal/crashfs/README.md) for mmap accounting.

## Limits

Disk I/O errors (`EIO` injection), silent disk corruption, and writeback reordering are outside Fuss's fault model. Torn writes are opt-in on `power_cut` (`torn_writes: true`) for POSIX `write`/`fsync` WAL and block-file engines. Network faults are limited to the TCP traffic routed through its proxies.

Target goroutines, clocks, and disk I/O stay non-deterministic. fuss is a seeded fault schedule and a checker, which is the boundary with a full-stack deterministic hypervisor. Architecture notes and non-goals are in [docs/roadmap.md](docs/roadmap.md).

A `PASS` means the configured checks passed for the faults exercised in that trial. See [Found in the wild](docs/benchmarks.md#found-in-the-wild) for upstream issues surfaced or reproduced with Fuss.

## What fuss provides

- **Zero-root L4 chaos proxy** (`proxy/`): Routes peer-to-peer and client-to-node (`client_via_proxy: true`) TCP traffic in userspace using PID-attributed sockets (`per_node_owned`). Supports reset (close + refuse), blackhole (discard bytes so peers hit read deadlines, closing dirty sockets on Heal()), and degraded (seeded one-way latency, jitter, and chunk drops) with independent direction (`both`, `inbound`, `outbound`) and byte flow (`both`, `a_to_b`, `b_to_a`).
- **Composable YAML nemesis:** Runs a seeded schedule (warmup → weighted `isolate_node`, `isolate_client`, `partition_halves`, `cut_link`, `kill_node` + restart, `power_cut` on Linux rootless FUSE, `pause_node`, `heal_all` → mandatory `heal_all` + `quiet_period` + ready re-probe) while concurrent `http_kv`, `resp_kv` (native Redis/RESP2), or `exec_op` workers hammer the cluster.
- **Unified histories and [Porcupine](https://github.com/anishathalye/porcupine) traces:** Records client operations (`ok`, `fail`, and open-ended `info` timeouts) in `history.jsonl` and Jepsen-compatible `history.edn` on the same monotonic `scheduleStart` clock as `nemesis_events.json`. Any `NONLINEARIZABLE` or checker-timeout run automatically emits `porcupine.html`.
- **Property telemetry (ALWAYS / EVENTUALLY / SOMETIMES)** enforces safety (`porcupine`, `set`, `bank`) and post-recovery liveness (`eventually_available` with consecutive streak `n` and/or total successes `min_ok`, and opt-in `all_nodes_ready: true`, which requires every node in `topology.nodes` to pass `topology.ready` with `FUSS_NODE_ID` set before the recovery deadline; a node that is still unready fails the trial and names that node). A run reports `UNMET_SOMETIMES` when a required observation falls short of `min_hits`.
- **CI-ready failure bundles:** `-save-failed-bundle <dir>` captures `history.jsonl`, `history.edn`, `nemesis_events.json`, `porcupine.html`, `target.log`, `scenario.yaml`, `bundle.json`, and `triage.json` under `<dir>/seed-<seed>/` for any non-PASS trial, ready for `-replay-bundle` and `fuss explain`. `triage.json` is also written for a failing `-save-bundle` and for shrink output. Its `replay_command` is `fuss -replay-bundle .`, run from that bundle directory. The schema is in `skills/fuss/CONFIG.md`. `-save-bundle` still records one seed, so `-n` must be 1.

## Faults Fuss can inject

### Network faults

Network actions affect TCP traffic routed through Fuss proxies. Enable `topology.peers.via_proxy` for peer links or `topology.client_via_proxy` for client links.

| Action | Effect |
| --- | --- |
| `isolate_node` | Faults the peer links to and from one node, as selected by `direction`. |
| `isolate_client` | Faults the client proxy for one node and leaves its peer links up. |
| `isolate_object_store` | Faults one node's proxy in front of `topology.object_store.upstream`. Peer links and client links stay up. |
| `partition_halves` | Splits the nodes into a seeded minority and the remaining nodes, then faults peer links between the groups. |
| `cut_link` | Faults the selected peer paths between `from` and `to`. Other peer and client links stay up. Use `per_pair` or `per_node_owned` for pair selection. |
| `heal_all` | Restores healthy forwarding on all peer and client proxies. Healing closes sockets that discarded bytes during a blackhole. |

- **`mode`** selects the behavior. A two-way `reset` closes open sockets and refuses new ones. `blackhole` discards bytes while leaving sockets open. `degraded` applies latency, seeded jitter, or seeded drops of forwarded byte chunks.
- **`direction`** selects which peer links receive the fault. For `cut_link`, `outbound` picks `from` → `to`, `inbound` picks `to` → `from`, and `both` picks both links.
- **`flow`** selects the byte direction on each chosen link. `a_to_b` is dialer to upstream, `b_to_a` is upstream to dialer, and `both` is the default. On a shared `per_node_owned` proxy, a source-specific `reset` closes and refuses whole sockets for that source. Use `blackhole` or `degraded` for a one-way fault there.

### Process faults and file triggers

| Action or trigger | Effect |
| --- | --- |
| `kill_node` | Sends `SIGKILL` to one node and restarts it after `restart_delay`. Omit the delay for an immediate restart. |
| `pause_node` | Sends `SIGSTOP` to the targeted node process group(s) (`-pgid`, `scope: single`, `majority`, or `all`) to simulate GC pauses or VM stalls, and schedules `SIGCONT` after `pause_duration` (default `2s`). `heal_all`, end-of-schedule recovery, and teardown resume paused nodes immediately. |
| `fault.after.file` | Waits until a file matches the configured glob and contains the marker, then applies the one-shot `fault.isolate` or `fault.pause`. |
| `kill.at: file` | Uses the matching file and marker to time the trial's `SIGKILL`. For a topology, this ends the runner's hold process so the trial can enter its check. Use `kill.at: delay` for a seeded delay. |

For node-targeted nemesis actions, set `target` to an explicit index such as `"0"` or `node_0`, use `random` for a seeded draw, or use `leader` with a `node_file` on the action or nemesis. `cut_link` takes these selectors in `from` and `to`. A one-shot isolate can use a fixed `node` or read the target from `node_file` when its trigger fires.

### Membership commands

`run_command` execs `cmd` directly (no shell unless `cmd` starts one). `target` is `random`, `none`, or a node id such as `node_1`. The default `on_error` is `record`: an exit outside `expect_exit` is stored on the nemesis event and the trial continues. `fail_trial` aborts the nemesis when the inject does not land. `timeout` defaults to `10s`. `expect_exit` defaults to `[0]`. An inject lands only when it exits with a listed code and does not time out; `fault_action_fired` for `run_command` or the action `name` counts landed injects only.

`heal_cmd` requires `duration` greater than zero. Fuss runs `heal_cmd` for the same target after that hold. Replay fires the recorded inject and heal in order. Shrink drops or keeps that pair together.

The process receives `FUSS_PHASE` (`inject` or `heal`), `FUSS_TARGET_ID`, `FUSS_TARGET_INDEX`, `FUSS_TARGET_CLIENT_ADDR`, `FUSS_TARGET_CLIENT_PROXY_ADDR`, `FUSS_TARGET_PEER_ADDR`, `FUSS_TARGET_DATA_DIR`, `FUSS_ALL_CLIENT_ADDRS`, `FUSS_OTHER_CLIENT_ADDRS`, and `FUSS_OTHER_CLIENT_ADDR`. Client lists are direct client addresses in node-index order. `FUSS_OTHER_*` omits the target. `target: none` leaves the target fields empty.

```yaml
nemesis:
  actions:
    - type: run_command
      name: rqlite_demote_promote
      target: random
      duration: 4s
      timeout: 5s
      on_error: record
      cmd: ["/bin/sh", "-c", "curl -fsS -XPOST http://$FUSS_OTHER_CLIENT_ADDR/demote"]
      heal_cmd: ["/bin/sh", "-c", "curl -fsS -XPOST http://$FUSS_OTHER_CLIENT_ADDR/promote"]
```

The rqlite scenario loops `FUSS_OTHER_CLIENT_ADDRS` and follows a follower `301` with `curl -L --post301 --post302`, so the POST body reaches the leader. A bare `301` is not a successful demote.

[`rqlite-partition.yaml`](examples/rqlite/rqlite-partition.yaml) isolates a node. [`rqlite-membership.yaml`](examples/rqlite/rqlite-membership.yaml) uses the same cluster and workload and demotes one voter, then promotes it. Five seeds from seed 1 against `examples/rqlite/rqlited` v10.8.1: exit 0, 221.82s, 5 `PASS`, summary `acks` 3936.

## Which promise, which scenario

Pick a scenario that exercises the documented promise on the fault you care about. The last column shows what the check reports when it detects the indicated failure.

| Promise | Scenario | Check | Verdict on failure |
| --- | --- | --- | --- |
| An acknowledged write survives isolation of the leader. | [repkv planted bug](examples/repkv/repkv-bug.yaml) | Read the key from the surviving leader after a verified cut. See the [scenario walkthrough](examples/repkv/README.md#reading-repkv-bugyaml). | `LOST WRITE` |
| A linearizable read from a partitioned minority cannot return stale data. | [etcd linearizable reads](examples/etcd/etcd-linearizable.yaml) | Run Porcupine on the read and write history. | `NONLINEARIZABLE` |
| An old leader cannot serve stale reads after a new leader commits a write. | [Oxia](examples/oxia/oxia.yaml) | Run Porcupine across operations on the old and new leaders. | `NONLINEARIZABLE` |
| Operations succeed again after faults heal and nodes recover. | [rqlite stress](examples/rqlite/rqlite-stress.yaml) | Require the configured streak of successful calls during `quiet_period`. | `UNAVAILABLE` |
| An acknowledged write survives a process crash and restart. | [toykv process crash](examples/toykv/toykv.yaml) | Read each acknowledged key after restart. | `LOST WRITE` |
| A completed human task resumes its workflow exactly once. | [Dagu human task](examples/dagu/human.yaml) | Count downstream starts and check the run's status and queue entry. | `DOUBLE-RESUME`, `STRANDED`, or `NO-RESUME` |
| An acknowledged write survives a storage device error or corruption. | n/a | n/a | n/a |
| An acknowledged write survives sudden power loss (unsynced writes discarded, Linux FUSE). | [etcd WAL control](examples/etcd/etcd-power-cut.yaml) / [NATS JetStream KV](examples/nats-kv/nats-kv-power-cut.yaml) | Run Porcupine and `set` after `power_cut` (`scope: single`, `majority`, or `all`). | `NONLINEARIZABLE` or `LOST WRITE` |

## Verdicts

Each seed gets a verdict for its configured check. `UNKNOWN` means the trial could not establish the result.
See the [verdict reference](docs/verdicts.md) for meanings, reason codes, precedence, and `UNMET_SOMETIMES`.

## Examples

repkv, rqlite, and etcd use the same shape: three processes, one acknowledged write, a symmetric partition, then a read from a survivor. rqlite cuts `node_0` after that node has reported itself leader. etcd writes the elected leader's name to `${dir}/leader_node` and Fuss cuts that member.

```bash
git clone https://github.com/kriyanshii/fuss.git
cd fuss
go build -o fuss .
go build -o examples/repkv/repkv ./examples/repkv

./fuss -target-config=examples/repkv/repkv.yaml -seed=1 -n=10 -json
./fuss -target-config=examples/repkv/repkv-bug.yaml -seed=1 -n=10 -json
./examples/repkv/replay.sh

./fuss -target-config=examples/rqlite/rqlite.yaml -seed=1 -n=1 -json
./fuss -target-config=examples/etcd/etcd.yaml -seed=1 -n=1 -json
./fuss -target-config=examples/rqlite/rqlite.yaml -seed=1 -n=1 -save-bundle=/tmp/rqlite-bundle
./examples/rqlite/replay.sh /tmp/rqlite-bundle
```

repkv correct mode acknowledges a write only after a follower has it and prints `"verdict":"PASS"`. Bug mode acknowledges first and prints `"verdict":"LOST WRITE"`. Seeds 1 to 10 on this machine: correct mode 10 PASS, bug mode 10 LOST WRITE, read-error mode 10 UNKNOWN (`examples/repkv/repkv-read-error.yaml`, `reason=read_error`). Each PASS or LOST WRITE trial had an applied partition and a read from the surviving leader (`node_1` or `node_2`). `-json` carries `evidence.isolate` and `evidence.check.out`:

```
PASS read_from=node_1 leader=self after_cut=yes
LOST WRITE read_from=node_1 leader=self after_cut=yes value_missing=yes
```

`./examples/repkv/replay.sh` rebuilds Fuss and repkv and prints the acknowledgement, the cut, and the read. Exit 0 means those three facts matched, including `verdict: LOST WRITE`. repkv pins `node_0`. An etcd scenario that writes the leader into `node_file` prints `saved=` and `replay=` targets. A different index still passes when that index was the leader before the cut.

The rqlite fault is a symmetric isolate of `node_0` after that node has reported itself leader. `per_node_owned` tags the source process, so node 0's outbound heartbeats are refused and nodes 1 and 2 keep talking. There is no pause. rqlite v10.7.4, seed 1, on this machine: `PASS read_from=node_2 raft_state=Leader after_cut=yes` with `links_cut=4`. Replaying `examples/rqlite/bundles/pass` printed `ack: key=1-0`, a 4-link cut of `node_0`, and `read: key=1-0 read_from=node_1 status=ok found=true`. The checked example is [`examples/rqlite`](examples/rqlite). The live result and the control both read `${home}/result.txt`. A planted LOST WRITE line must be judged LOST WRITE, and a missing result file is UNKNOWN. Raft listens on `${addr_raft}` through the proxy. HTTP listens on `${addr_http}` and is not proxied. The saved bundle stores the scenario, the Fuss revision, the target version and checksum, the seed, the acknowledgement, the cut, and the read.

The etcd fault is a symmetric isolate of whichever member acknowledged the write. Fuss reads that name from `${dir}/leader_node` when the trigger fires, and writes `${dir}/isolate_applied.json` when the cut is applied. The scenario reads only after that file names the intended member with `trigger_fired` true and `links_cut` greater than 0. A timeout, a failed query, or a malformed body is `UNKNOWN` with a reason. `LOST WRITE` requires a successful read that shows the value is missing. If etcd's leader changes between the acknowledgement and the cut, the verdict is `UNKNOWN` and there is no post-cut read. etcd v3.7.4, seeds 1 to 4 on this machine, all PASS. The cut target was `node_0`, `node_0`, `node_1`, and `node_2`. Each read came from a different member and included that leader's id (`leader_id`) and the cut target (`cut_target`). `links_cut` was 4 and `trigger_fired` was true. A saved seed-1 run is `examples/etcd/bundles/pass`.

## Five minutes

Go 1.27.2+.

```bash
go install github.com/kriyanshii/fuss@v1.2.0
```

```bash
git clone https://github.com/kriyanshii/fuss.git
cd fuss
go build -o fuss .
go build -o toykv ./examples/toykv
```

Default toykv returns 200 before the write is on disk. `-adapter=toykv` loads
`examples/toykv/toykv.yaml`.

```bash
./fuss -adapter=toykv -seed=1 -n=10 -json
```

Each trial prints `"verdict":"LOST WRITE"` (exit 1). The `lost-write` control
must show `"ok":true` first.

Same binary with fsync on, so a 200 means the write is on disk
(`examples/toykv/toykv-fsync.yaml` passes `-fsync`):

```bash
./fuss -target-config=examples/toykv/toykv-fsync.yaml -seed=1 -n=10 -json
```

Each trial prints `"verdict":"PASS"` (exit 0).

Your binary: scaffold a scenario with `fuss init` and point `-target` at it.

```bash
fuss init --binary ./my-server > my.yaml
# edit listen flags, readiness, and the put/get URLs
fuss -target-config=my.yaml -target=./my-server -seed=1 -n=10 -json
```

Do not write into the target's data dir. Fuss does not. The demo server is
`examples/toykv/README.md`.

GitHub Actions can append the same run summary with `-step-summary="$GITHUB_STEP_SUMMARY"`. The flag never writes to stdout.

## In CI

A GitHub Actions step can keep stdout machine-readable, save failing bundles, and append the Markdown summary:

```yaml
    - run: fuss -target-config path/to/your.yaml -target ./your-binary -seed 1 -n 10 -json -save-failed-bundle bundles -step-summary="$GITHUB_STEP_SUMMARY"
```

Pin known seeds in `regressions.yaml`. `expected_verdict` is the verbatim `-json` verdict (`PASS`, `LOST WRITE`, …). `lock_files` SHA-256 values are checked before any seed; a tampered locked file exits `3` and runs no seeds.

```yaml
version: 1
entries:
  - id: toykv-fsync-seed-1
    scenario: examples/toykv/toykv-fsync.yaml
    seed: 1
    expected_verdict: PASS
    lock_files:
      - path: examples/toykv/toykv-fsync.yaml
        sha256: "75b3c7e3605632ee69ab6434d78e924219966e5d0e474e69bebc825aeea349d6"
```

```bash
fuss -regressions=regressions.yaml -json -step-summary="$GITHUB_STEP_SUMMARY"
```

Other repos can call this composite action from a workflow. Pin the release: `kriyanshii/fuss@v1.2.0` automatically downloads and SHA256-verifies the prebuilt GoReleaser binary on Linux and macOS (no Go toolchain needed, with `go build` fallback on branches/SHAs):

```yaml
    - uses: kriyanshii/fuss@v1.2.0
      with:
        config: path/to/your.yaml
        target: ./your-binary
        seed: "1"
        n: "10"
```

Every trial's `verdict` must match `expected-verdict` (default `PASS`). Set it
to lock in a known failure such as toykv's `LOST WRITE`.

The repository workflow also runs repkv on Linux and macOS: correct mode, bug mode, and a read that is forced to fail. The job checks the verdict, that the partition landed, and that a PASS or LOST WRITE read came from the surviving leader. The failed read must be UNKNOWN.

## Why the AI never judges

Fuss is also a skill for Claude Code, Cursor, Codex, and Gemini CLI. The skill runs this same loop. People pick the promise and approve the check. Verdicts come from Fuss.

An agent running the skill can suggest promises to test, draft code and draft
reports. It never decides whether the target passed or failed. Every verdict
comes from Fuss's own check, printed in its `-json` output:

- **A verdict has to replay.** A seed replays the same fault, and the check
  reads the same evidence the same way each time. A model's answer can change
  between two runs on the same input, so it cannot be replayed or audited.
- **A check is proven before it is trusted.** Each check must first catch a
  known broken state (a control). If a control fails, Fuss runs no seeds and
  exits 3. There is no such test for a model's judgement.
- **Models misread logs with confidence.** A wrong count or an overstated
  claim reads just as convincingly as a right one. The check counts the log
  the same way every time.

People pick which promise to test and approve each check. The model helps
with the work around them; the code decides.

## Testing your own program

Scaffold a scenario with `fuss init`, edit it with `skills/fuss/CONFIG.md`, and run:

```bash
fuss init --binary ./my-server > my.yaml
fuss init --template raft --binary ./my-cluster > my.yaml
fuss -target-config=my.yaml -target=./my-server -seed=1 -n=10 -json
```

Or type `/fuss` in Claude Code and let it draft the config. See `skills/fuss/SKILL.md` and `skills/fuss/INSTALL.md`. Optional scenarios live under `examples/`. The skill's examples-by-shape table names the folder to copy.

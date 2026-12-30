# Fuss

[![Go Reference](https://pkg.go.dev/badge/github.com/kriyanshii/fuss.svg)](https://pkg.go.dev/github.com/kriyanshii/fuss) [![Codecov](https://codecov.io/gh/kriyanshii/fuss/graph/badge.svg)](https://codecov.io/gh/kriyanshii/fuss)

**Catch data loss, stale reads, and crash-recovery bugs in unmodified distributed systems in seconds, without VMs or root.**

Fuss starts your server binaries locally, injects faults, and checks client histories with [Porcupine](https://github.com/anishathalye/porcupine) for linearizability or [Elle](pkg/elle/) for transaction isolation. Replay a failing seed, shrink the fault schedule, and inspect the timeline.

![Fuss walkthrough showing how one master restart stalled SeaweedFS writes](docs/demo.gif)

[SeaweedFS 4.55 walkthrough](examples/seaweedfs/README.md) · [MP4](docs/demo.mp4) · [VHS source](docs/demo.tape)

The demo reads a saved trial and its reduced schedule, then runs `fuss explain`. One leader restart left writes unconfirmed throughout the five-second recovery check. All three filers later converged.

* **Run locally or in CI.** Use a laptop or a GitHub Actions runner without recompiling your target or running Docker inside Docker.
* **Speak the target's wire protocol.** Zero-dependency workers cover HTTP, Redis/RESP, PostgreSQL, MySQL, and NATS through stdlib-only `pipe_op` / `pipe_kv` processes.
* **Replay real faults.** Partition TCP links, kill processes, or corrupt files on a minority of replicas. Simulate power loss with `crashfs` on Linux with FUSE, and inject `ENOSPC`/`EIO` with `disk_error`.
* **Trace a failure.** Save the trial with `fuss -save-bundle`, remove unrelated faults with `fuss shrink`, then use `fuss explain` to see the sequence of events. `fuss explore scenario.yaml` sweeps capability-gated fault templates, shrinks the first failure, and replays it.

People pick the promise and approve the check. Verdicts come only from Fuss.

> **Why this exists:** A checker can report a pass that the history does not support. [Three ways chaos tests lie](https://kriyanshii.github.io/blog/three-ways-chaos-tests-lie/).

Paste this into a coding agent:

> Read `https://raw.githubusercontent.com/kriyanshii/fuss/main/llms.txt` and `https://raw.githubusercontent.com/kriyanshii/fuss/main/skills/fuss/SKILL.md` and follow them to crash-test this program.

## Trophy case

**16 bugs reported across 14 projects, 7 fixed.**

The scoreboard lives in [`docs/trophy-case.md`](docs/trophy-case.md). The headline counts only those table rows. [Dolt#13063](https://github.com/dolthub/dolt/issues/13063) is **Reported**: [PR #13068](https://github.com/dolthub/dolt/pull/13068) added a session warning and did not fix the isolation violation. [Dagu#3246](https://github.com/dagucloud/dagu/issues/3246) is omitted because the repro was an October bash script. Oxia, NATS, and `hraftd` are known-behavior reproductions and are not in the new-bug count.

| Target | What broke |
| --- | --- |
| [VaultS3](examples/vaults3/) | **Confirmed uploads disappear.** After `power_cut`, an HTTP 200 upload returned 404 (`LOST WRITE`). The fix passed 10/10 replays. [Issue #66](https://github.com/Kodiqa-Solutions/VaultS3/issues/66) · [Fix](https://github.com/Kodiqa-Solutions/VaultS3/commit/043273d3) |
| [SeaweedFS 4.55](examples/seaweedfs/) | **Writes stall during failover.** One `kill_node` on the master leader reproduced `UNAVAILABLE` in 10/10 replays. All three filers later converged. [Issue #14305](https://github.com/seaweedfs/seaweedfs/issues/14305) · [Fix](https://github.com/seaweedfs/seaweedfs/pull/14309) |
| [IceFireDB](examples/icefiredb/) | **Confirmed keys disappear.** A single-node `power_cut` reset Raft storage (`NONLINEARIZABLE`). The fix passed 10/10 replays. [Issue #1082](https://github.com/IceFireDB/IceFireDB/issues/1082) · [Fix](https://github.com/IceFireDB/IceFireDB/pull/1083) |
| [OpenBao](examples/openbao/) | **Clients reach different clusters.** After `power_cut`, declarative initialization split the cluster in 10/10 runs. [Issue #4690](https://github.com/openbao/openbao/issues/4690) |
| [Dagu](examples/dagu/) | **Accepted workflows disappear.** A `power_cut` lost 27 of 55 acknowledged runs on seed 1 (`LOST_RUN`). [Issue #5168](https://github.com/dagucloud/dagu/issues/5168) · [Fix](https://github.com/dagucloud/dagu/pull/5172) |
| [Dkron](examples/dkron/) | **A job marked successful blocks its next run for four hours.** A leader change during `pause_node` stranded the completion report. [Issue #2131](https://github.com/dkron-io/dkron/issues/2131) · [Fix](https://github.com/dkron-io/dkron/pull/2132) |
| [Dolt v2.8.6](examples/dolt/) | **Transactions violate serializable isolation.** Concurrent list appends produced write skew on 3/3 seeds (`ISOLATION VIOLATION`). Status: **Reported**. [Issue #13063](https://github.com/dolthub/dolt/issues/13063) · [Warning](https://github.com/dolthub/dolt/pull/13068) |
| [Dongting](examples/dongting/) | **Acknowledged writes disappear after power loss.** Commit `962b866` with `syncForce=true` lost writes on an all-node `crashfs` `power_cut` (`NONLINEARIZABLE`, `-replay-bundle` 10/10, `dropped_dir_ops=15`). Status: **Reported**. [Issue #15](https://github.com/dtprj/dongting/issues/15) |
| [Woodpecker](examples/woodpecker/) | **Restart leaves pipelines stuck in `created`.** `SIGKILL` of `woodpecker-server` during creation left pipelines with no queued task. Status: **Reported**. [Issue #7760](https://github.com/woodpecker-ci/woodpecker/issues/7760) |
| [Woodpecker](examples/woodpecker/) | **Agent restart splices step logs.** A retried step kept the killed attempt's prefix and the new attempt's tail. Status: **Reported**. [Issue #7761](https://github.com/woodpecker-ci/woodpecker/issues/7761) |
| [t4 v1.7.0](examples/t4/) | **Confirmed writes disappear after disk replacement.** After `kill_node` and leader disk replacement, seed 2 replayed `NONLINEARIZABLE` 6/10, `PASS` 1/10, and `UNKNOWN` (`nodes_not_ready`) 3/10. Pre-rulebook finding; the `UNKNOWN` trials would be `REPLAY DIVERGED` under the current Tier 2 bar. Status: **Fixed**. [Issue #484](https://github.com/t4db/t4/issues/484) · [Fix](https://github.com/t4db/t4/pull/487) |

See the [full trophy case](docs/trophy-case.md) for the scoreboard, Repro counts, repro commands, controls, and fix verification, and [benchmarks](docs/benchmarks.md) for seeds and acknowledgement counts.

## 60-second quickstart

Go 1.26.0+. Prebuilt Linux and macOS binaries, plus `checksums.txt`, are on the [GitHub Releases](https://github.com/kriyanshii/fuss/releases) page.

Install from a release binary, or:

```bash
go install github.com/kriyanshii/fuss@latest
```

### Step 1: See a real `LOST WRITE` catch in 10 seconds

From a clone of this repo (`go build -o fuss .`):

Default toykv returns 200 before the write is on disk. `-target-config=examples/toykv/toykv.yaml` loads that scenario.

```bash
go build -o toykv ./examples/toykv
./fuss -target-config=examples/toykv/toykv.yaml -seed=1 -n=10 -json
```

Each trial prints `"verdict":"LOST WRITE"` (exit 1). The `lost-write` control must show `"ok":true` first. Same binary with fsync on (`examples/toykv/toykv-fsync.yaml` passes `-fsync`):

```bash
./fuss -target-config=examples/toykv/toykv-fsync.yaml -seed=1 -n=10 -json
```

Each trial prints `"verdict":"PASS"` (exit 0). The demo server is [`examples/toykv/README.md`](examples/toykv/README.md). Full five-minute notes: [`docs/cli-and-faults.md`](docs/cli-and-faults.md#five-minutes-with-toykv).

### Step 2: Scaffold, run, explain, and replay

```bash
fuss init --binary ./my-server > scenario.yaml
# edit listen flags, readiness, and the put/get URLs
fuss -target ./my-server -target-config scenario.yaml -n 20 -strict-exit -json -save-failed-bundle /tmp/failed
fuss explain /tmp/failed/seed-1
fuss -replay-bundle /tmp/failed/seed-1 -target ./my-server
fuss shrink /tmp/failed/seed-1
fuss explore --max-trials 20 --out /tmp/explore scenario.yaml
```

`fuss explore` sweeps the templates the scenario can run, shrinks the first non-PASS trial, and replays that schedule.

A 3-node starter:

```bash
fuss init --template raft --binary ./my-cluster > scenario.yaml
```

From a clone:

```bash
git clone https://github.com/kriyanshii/fuss.git
cd fuss
go build -o fuss .
./fuss init --binary ./my-server > scenario.yaml
./fuss -target-config scenario.yaml -target ./my-server -seed 1 -n 20 -strict-exit -json
```

Docker, without a local Go toolchain:

```bash
docker run --rm --device /dev/fuse --cap-add SYS_ADMIN ghcr.io/kriyanshii/fuss:v1.5.1 -self-check
docker run --rm ghcr.io/kriyanshii/fuss:v1.5.1 init --binary ./my-server > scenario.yaml
docker run --rm ghcr.io/kriyanshii/fuss:v1.5.1 init --template raft --binary ./my-cluster > scenario.yaml
docker run --rm --device /dev/fuse --cap-add SYS_ADMIN -v "$PWD:/work" ghcr.io/kriyanshii/fuss:v1.5.1 -target-config /work/scenario.yaml -n 5 -junit-xml /work/report.xml
```

The image is multi-arch (`linux/amd64`, `linux/arm64`) and bundles `fuss` with `fuse3`/`fusermount3` and `bash`, `curl`, `jq`, and `procps`. `--device /dev/fuse --cap-add SYS_ADMIN` is required for `crashfs` `power_cut` and `disk_error` scenarios, and lets macOS users run Linux `crashfs` power-cut and `disk_error` tests inside Docker without native Linux FUSE.

A non-PASS trial exits `1`. `-strict-exit` exits `4` when every failure is inconclusive. `-replay-bundle` exits `0` only when the replay matches the saved verdict. Longer layout: [docs/quickstart.md](docs/quickstart.md). Your own binary: [Test Your Own Distributed Binary in 5 Minutes](docs/quickstart.md). CLI, faults, and CI: [`docs/cli-and-faults.md`](docs/cli-and-faults.md).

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

`fuss explain <bundle-dir>` prints a plain-English breakdown of a saved bundle. `fuss shrink <bundle-dir>` reduces that bundle's nemesis schedule while keeping the verdict. `fuss explore scenario.yaml` runs the automated sweep → shrink → replay discovery loop. `fuss faults --config scenario.yaml` lists which registered faults that scenario can run. `fuss matrix examples` shows per-repo fault coverage. Every flag is in [`docs/cli-and-faults.md`](docs/cli-and-faults.md) and [`docs/cli.md`](docs/cli.md). `fuss -h` prints the same list. Exit codes are in [`STABILITY.md`](STABILITY.md).

Do not write into the target's data dir. Fuss does not.

## Minimal scenario

Three nodes, one fault family, and a history check. `check.porcupine` is the linearizability check: a legal history passes, and an illegal one is `NONLINEARIZABLE`. Every field is in [skills/fuss/CONFIG.md](skills/fuss/CONFIG.md). A longer layout is in [docs/quickstart.md](docs/quickstart.md).

```yaml
name: mykv
binary:
  default: mykv
topology:
  nodes: 3
  client_via_proxy: true
  crash_fs: true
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
    - type: cut_link
      mode: blackhole
      direction: both
    - type: pause_node
      target: random
      pause_duration: 2s
    - type: power_cut
      scope: single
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

`crash_fs` and `power_cut` need Linux FUSE. Network faults need the TCP proxies (`peers.via_proxy` / `client_via_proxy`). `pause_node` sends `SIGSTOP` to the node process group. After the schedule, Fuss runs `heal_all`, waits `quiet_period`, and re-checks ready.

For `list_append` isolation checks and `convergence` replica agreement, see [skills/fuss/CONFIG.md](skills/fuss/CONFIG.md). Fault catalog: [`docs/cli-and-faults.md`](docs/cli-and-faults.md).

```bash
fuss -target-config scenario.yaml -target /path/to/your-binary -seed 1 -n 1 -json
```

Each seed gets a verdict for its configured check. `UNKNOWN` means the trial could not establish the result. See the [verdict reference](docs/verdicts.md) for meanings, reason codes, precedence, and `UNMET_SOMETIMES`.

A `PASS` means the configured checks passed for the faults exercised in that trial. See [Found in the wild](docs/benchmarks.md#found-in-the-wild) for upstream issues surfaced or reproduced with Fuss.

Fuss injects `crashfs` `power_cut` (unsynced writes discarded, or opt-in torn writes with `torn_writes: true`), `disk_error` `ENOSPC`/`EIO` on a minority replica, minority `kill_node` `corrupt`, and TCP RST, partition, and degrade through the proxy. Intentionally out of scope: `clock_jump`, silent corruption on live nodes, and kernel writeback reordering. Process stalls use `pause_node`. Details: [`docs/cli-and-faults.md`](docs/cli-and-faults.md).

## How Verification Works

[Porcupine](https://github.com/anishathalye/porcupine) checks whether operations can be ordered to satisfy the data model while respecting real time. For example, if a write finishes before a read starts, the read must reflect that write or a later one. For list-append transaction histories, [Fuss’s Elle checker](pkg/elle/) looks for dependency cycles that violate the requested isolation level.

Window of the seed-1 hraftd trace (`notes/runs/hraftd-seed1/porcupine.html`). Fuss verdict `NONLINEARIZABLE`. The red mark is Porcupine's first illegal linearization point.

![hraftd seed 1 Porcupine trace, first illegal linearization point](docs/hraftd-seed1-porcupine.png)

## Standalone library (`pkg/elle`)

`pkg/elle` is a zero-dependency, standard-library-only Adya 8-model `list-append` checker. It reconstructs version order from concurrent `r` and `append` transactions and reports isolation anomalies.

```bash
go get github.com/kriyanshii/fuss/pkg/elle
```

API, install, and examples: [`pkg/elle/README.md`](pkg/elle/README.md). The same checker backs `check.list_append` in a Fuss scenario.

## Documentation

- Full trophy case: [`docs/trophy-case.md`](docs/trophy-case.md)
- CLI, faults, replay, and CI: [`docs/cli-and-faults.md`](docs/cli-and-faults.md)
- Architecture, `crashfs`, and comparison with Jepsen / Antithesis / Workers IO: [`docs/architecture-and-comparison.md`](docs/architecture-and-comparison.md)
- Exit codes, `-json` fields, and the v1.0.0 contract: [`STABILITY.md`](STABILITY.md)
- Verdicts: [`docs/verdicts.md`](docs/verdicts.md)
- Benchmarks and found-in-the-wild reports: [`docs/benchmarks.md`](docs/benchmarks.md)
- Quickstart for your own binary: [`docs/quickstart.md`](docs/quickstart.md)
- Existing CLI flag page: [`docs/cli.md`](docs/cli.md)
- Scenario fields: [`skills/fuss/CONFIG.md`](skills/fuss/CONFIG.md)
- Agent skill: [`skills/fuss/SKILL.md`](skills/fuss/SKILL.md)
- Release notes: [`CHANGELOG.md`](CHANGELOG.md)

Fuss vs Jepsen, Antithesis, and Workers IO, plus the `crashfs` FUSE model and the rule that the AI never judges, are in [`docs/architecture-and-comparison.md`](docs/architecture-and-comparison.md). Architecture notes and non-goals: [`docs/roadmap.md`](docs/roadmap.md).

## Contributing

See [`CONTRIBUTING.md`](CONTRIBUTING.md) for the local verification loop, `pkg/elle` dependency rules, and repo hygiene.

```bash
go vet ./...
go test -race ./...
go run . -self-check
```

`-self-check` runs the zombie and stranded controls on the built-in fake adapter. Keep tests fast, deterministic, zero-root, and race-clean on macOS and Linux.

GitHub Actions can keep stdout machine-readable and append a run summary:

```yaml
    - run: fuss -target-config path/to/your.yaml -target ./your-binary -seed 1 -n 10 -json -save-failed-bundle bundles -step-summary="$GITHUB_STEP_SUMMARY"
```

Pin known seeds with `-regressions`. Other repos can call `kriyanshii/fuss@v1.5.1`. The full CI notes are in [`docs/cli-and-faults.md`](docs/cli-and-faults.md#ci).

Optional scenarios live under [`examples/`](examples/). The skill's examples-by-shape table names the folder to copy. Or type `/fuss` in Claude Code and let it draft the config. See [`skills/fuss/SKILL.md`](skills/fuss/SKILL.md) and [`skills/fuss/INSTALL.md`](skills/fuss/INSTALL.md).

- [`examples/postgres`](examples/postgres): pure-stdlib PostgreSQL v3 `pipe_op` worker with `SCRAM-SHA-256`, PostgreSQL 17.12 `REPEATABLE READ` vs `SERIALIZABLE` calibration, and `immudb 1.12.3 --pgsql-server` probes.
- [`examples/dolt`](examples/dolt): pure-stdlib MySQL v10 `pipe_op` worker for Dolt v2.8.6 `SERIALIZABLE` list-append checks.
- [`examples/seaweedfs`](examples/seaweedfs): [`seaweedfs.yaml`](examples/seaweedfs/seaweedfs.yaml) runs one filer on node 0. [`seaweedfs-3filer.yaml`](examples/seaweedfs/seaweedfs-3filer.yaml) runs 3-master, 3-volume, 3-filer `meta_aggregator` convergence under `kill_node` of `node_0`, `pause_node`, and `isolate_client`.

Fuss is also a skill for Claude Code, Cursor, Codex, and Gemini CLI. The skill runs this same loop. People pick the promise and approve the check. Verdicts come from Fuss.

An agent running the skill can suggest promises to test, draft code and draft reports. It never decides whether the target passed or failed. Every verdict comes from Fuss's own check, printed in its `-json` output:

- **A verdict has to replay.** A seed replays the same fault, and the check reads the same evidence the same way each time. A model's answer can change between two runs on the same input, so it cannot be replayed or audited.
- **A check is proven before it is trusted.** Each check must first catch a known broken state (a control). If a control fails, Fuss runs no seeds and exits 3. There is no such test for a model's judgement.
- **Models misread logs with confidence.** A wrong count or an overstated claim reads just as convincingly as a right one. The check counts the log the same way every time.

People pick which promise to test and approve each check. The model helps with the work around them; the code decides. The longer note is in [`docs/architecture-and-comparison.md`](docs/architecture-and-comparison.md).

[![Go Reference](https://pkg.go.dev/badge/github.com/kriyanshii/fuss.svg)](https://pkg.go.dev/github.com/kriyanshii/fuss) [![Codecov](https://codecov.io/gh/kriyanshii/fuss/graph/badge.svg)](https://codecov.io/gh/kriyanshii/fuss)

# fuss

Deterministic fault-injection and linearizability/isolation testing for real distributed binaries—the code decides, AI never judges.

Fuss starts unmodified programs, injects a seeded fault schedule, and checks the history. Define the cluster, the fault, and the check in one scenario file, then replay that seed. It runs in seconds in GitHub Actions, with no root, no VMs, and no Clojure.

People pick the promise and approve the check. Verdicts come only from Fuss.

> **Why this exists:** A checker can report a pass that the history does not support. [Three ways chaos tests lie](https://kriyanshii.github.io/blog/three-ways-chaos-tests-lie/).

Paste this into a coding agent:

> Read `https://raw.githubusercontent.com/kriyanshii/fuss/main/llms.txt` and `https://raw.githubusercontent.com/kriyanshii/fuss/main/skills/fuss/SKILL.md` and follow them to crash-test this program.

Window of the seed-1 hraftd trace (`notes/runs/hraftd-seed1/porcupine.html`). Fuss verdict `NONLINEARIZABLE`. The red mark is Porcupine's first illegal linearization point.

![hraftd seed 1 Porcupine trace, first illegal linearization point](docs/hraftd-seed1-porcupine.png)

## Trophy case

The 10/10 `-replay-bundle` gate applies from [IceFireDB#1082](https://github.com/IceFireDB/IceFireDB/issues/1082) onward. These six rows are the landing-page subset. Every catch, including Liftbridge, IceFireDB, VersityGW, immudb, netsy, Dagu admission rollback, Dolt, SeaweedFS, and the NATS reproductions, is in [`docs/trophy-case.md`](docs/trophy-case.md).

| Target | What it showed |
| --- | --- |
| [OpenBao v2.7.3](https://github.com/openbao/openbao) (`0439ef58`, unpatched on `main` `ea93649`), [openbao#4690](https://github.com/openbao/openbao/issues/4690) | Missing parent-directory `fsync` in Integrated Storage drops new Raft directories on `power_cut` (`dropped_files=0`, `dropped_dir_ops=5`/node) and triggers 10/10 split-brain under declarative `initialize`. Scenario: [`openbao-powercut-all.yaml`](examples/openbao/openbao-powercut-all.yaml). |
| [VaultS3](https://github.com/Kodiqa-Solutions/VaultS3) (`1794fa5c`), [VaultS3#66](https://github.com/Kodiqa-Solutions/VaultS3/issues/66), fixed in [v5.0.18](https://github.com/Kodiqa-Solutions/VaultS3/releases/tag/v5.0.18) | Missing parent-directory `fsync` on a newly created `metadata_dir` and on bucket folders drops HTTP 200 writes on `power_cut` (`LOST WRITE`, `dropped_dir_ops=47` combined). Fixed in `043273d3` by [@eniz1806](https://github.com/eniz1806): 10/10 `-replay-bundle` `PASS`, and 5/5 fresh power cuts `PASS` each. Scenarios: [`vaults3-powercut.yaml`](examples/vaults3/vaults3-powercut.yaml), [`vaults3-ab-meta.yaml`](examples/vaults3/vaults3-ab-meta.yaml), [`vaults3-ab-data.yaml`](examples/vaults3/vaults3-ab-data.yaml). |
| [Dagu v2.30.1](https://github.com/dagucloud/dagu) (`a072ca33`), [dagu#5168](https://github.com/dagucloud/dagu/issues/5168), fixed in [PR #5172](https://github.com/dagucloud/dagu/pull/5172) | Missing parent-directory `fsync` on new run, attempt, and queue directories drops acknowledged DAG runs on `power_cut` (`LOST_RUN`, 27 of 55 acked runs missing on seed-1 control). Fixed in `93590623`: 10/10 `-replay-bundle` `PASS` on both scenarios. Scenarios: [`dagu-powercut-warm.yaml`](examples/dagu/dagu-powercut-warm.yaml), [`dagu-powercut.yaml`](examples/dagu/dagu-powercut.yaml). |
| [Dkron](https://github.com/dkron-io/dkron), [dkron#2131](https://github.com/dkron-io/dkron/issues/2131), fix [PR #2132](https://github.com/dkron-io/dkron/pull/2132) | When a 3-node Raft leader running a `concurrency: forbid` job is `SIGSTOP`'d (`pause_node`) long enough to lose leadership and then resumed, `ExecutionDone` dials an empty leader address (`server_addr=`) and returns a non-retryable error. The execution stays unfinished for 4 hours (`DefaultStaleExecutionThreshold`) while `GET /v1/jobs/<name>` still reports `status=success`. |
| [Dolt v2.8.6](https://github.com/dolthub/dolt) | `dolt sql-server` accepts `SET SESSION TRANSACTION ISOLATION LEVEL SERIALIZABLE` for MySQL client compatibility and reports `@@transaction_isolation=SERIALIZABLE`, while executing `REPEATABLE READ` / Snapshot Isolation. Under the one-row-per-key `list_state` schema, `models: [snapshot-isolation]` is `3/3 PASS` (`349` acks). `models: [serializable]` surfaces pure `G2-item` write skew (`3/3 ISOLATION VIOLATION`, `12` cycles/seed). Scenario: [`scenario_dolt_serializable.yaml`](examples/dolt/scenario_dolt_serializable.yaml). Harness: [`examples/dolt`](examples/dolt). |
| [SeaweedFS](https://github.com/seaweedfs/seaweedfs) `4.55` ([`examples/seaweedfs/seaweedfs-3filer.yaml`](examples/seaweedfs/seaweedfs-3filer.yaml)) | `UNAVAILABLE` during the 5s quiet window after `SIGKILL` + restart of leader `node_0` (shrunk to 1 `kill_node` fault, reproduced **10/10**). Surviving masters keep advertising the killed leader while returning `raft.Server: Not current leader` (~10.4s from leader EOF to the next `becomes leader`) and filers stall in `WaitUntilConnected`. Post-election `meta_aggregator` converges identically across all 3 filers. Status: unfiled; reproduced `10/10` locally. |

Full table, planted-bug control, and example-run notes: [`docs/trophy-case.md`](docs/trophy-case.md). Runnable scenarios: [`examples/`](examples/). Seeds, ack counts, and the rest of the matrix are in [`docs/benchmarks.md`](docs/benchmarks.md).

## 60-second quickstart

Go 1.27.2+. Prebuilt Linux and macOS binaries, plus `checksums.txt`, are on the [GitHub Releases](https://github.com/kriyanshii/fuss/releases) page.

Install from a release binary, or:

```bash
go install github.com/kriyanshii/fuss@latest
```

### Step 1: See a real `LOST WRITE` catch in 10 seconds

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
```

A 3-node starter:

```bash
fuss init --template raft --binary ./my-cluster > scenario.yaml
```

From a clone:

```bash
git clone https://github.com/kriyanshii/fuss.git
cd fuss
go build -o fuss .
fuss init --binary ./my-server > scenario.yaml
fuss -target-config scenario.yaml -target ./my-server -seed 1 -n 20 -strict-exit -json
```

Docker, without a local Go toolchain:

```bash
docker run --rm --device /dev/fuse --cap-add SYS_ADMIN ghcr.io/kriyanshii/fuss:v1.4.0 -self-check
docker run --rm ghcr.io/kriyanshii/fuss:v1.4.0 init --binary ./my-server > scenario.yaml
docker run --rm ghcr.io/kriyanshii/fuss:v1.4.0 init --template raft --binary ./my-cluster > scenario.yaml
docker run --rm --device /dev/fuse --cap-add SYS_ADMIN -v "$PWD:/work" ghcr.io/kriyanshii/fuss:v1.4.0 -target-config /work/scenario.yaml -n 5 -junit-xml /work/report.xml
```

The image is multi-arch (`linux/amd64`, `linux/arm64`) and bundles `fuss` with `fuse3`/`fusermount3` and `bash`, `curl`, `jq`, and `procps`. `--device /dev/fuse --cap-add SYS_ADMIN` is required only for `crashfs` `power_cut` scenarios, and lets macOS users run Linux `crashfs` power-cut tests inside Docker without native Linux FUSE.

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

`fuss explain <bundle-dir>` prints a plain-English breakdown of a saved bundle. `fuss shrink <bundle-dir>` reduces that bundle's nemesis schedule while keeping the verdict. Every flag is in [`docs/cli-and-faults.md`](docs/cli-and-faults.md) and [`docs/cli.md`](docs/cli.md). `fuss -h` prints the same list. Exit codes are in [`STABILITY.md`](STABILITY.md).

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

Disk I/O errors (`EIO` injection), silent disk corruption, and writeback reordering are outside Fuss's fault model. Torn writes are opt-in on `power_cut` (`torn_writes: true`). Clock skew is not a Fuss fault: process stalls use `pause_node`. Details: [`docs/cli-and-faults.md`](docs/cli-and-faults.md).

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

Pin known seeds with `-regressions`. Other repos can call `kriyanshii/fuss@v1.4.0`. The full CI notes are in [`docs/cli-and-faults.md`](docs/cli-and-faults.md#ci).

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

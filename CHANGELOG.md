# Changelog

Release notes moved from the README. The v1.0.0 contract for exit codes, `-json` fields, failure bundles, and accepted YAML keys is [STABILITY.md](STABILITY.md).

## Unreleased

## v1.5.1 (2026-12-25)

- **`disk_error` clear events:** `finishDiskError` keeps the active fault live until `disk_error_clear` is recorded. `clearDiskErrors` waits for an in-flight finish so heal, teardown, and expiry no longer snapshot events before the clear is visible.
- **Release test hardening:** `TestModesAgainstElle/lost_update` accepts `incompatible-order` when concurrent appends fork a prefix. `TestNemesisScheduleDeterministic` ignores only the timing-dependent `error=node already paused` detail.
- **Release workflow:** The release job times out after 20 minutes, and `go test -race` uses `-timeout 10m`.

## v1.5.0 (2026-12-24)

- **`fuss explore`:** Black-box sweep of capability-gated templates (`base`, `kill_node`, `pause_node`, `power_cut`, `disk_error_enospc`, `cut_link`, `partition_and_kill`, and `--corrupt-glob` `kill_corrupt_*`). Explore reloads generated YAML, resolves scenario-relative paths, and rejects illegal `--templates` before controls start. The first non-PASS trial is shrunk and optionally replayed.
- **`crashfs` `disk_error`:** Minority-replica `ENOSPC`/`EIO` on `write` and `fsync` for a bounded `duration`. Requires `topology.crash_fs: true` and at least 3 replicas. Shares the `(N-1)/2` storage-fault budget with `kill_node` `corrupt`. Linux FUSE `relPath`/`Fsyncdir` nil guards keep stub mounts from panicking.
- **`kill_node` `corrupt`:** Optional `bitflip` or `truncate` of one regular file under a killed replica's `data_dir` after process exit and before restart. Valid only on clusters of at least 3 replicas, with a minority budget of `(N-1)/2`.
- **`check.verify_acks` and `FUSS_HISTORY_PATH`:** Optional KV read-back of every `StatusOK` write after the primary checkers. `pipe_op` is rejected; convergence probes receive a temporary NDJSON history at `FUSS_HISTORY_PATH`.
- **`workload.max_in_flight_per_key`:** Optional `keyLimiter` cap on concurrent in-flight operations per key. Unobserved `StatusInfo` puts are pruned from Porcupine expansion so partitions do not drive `PorcupineTimeout`.
- **`ModeDegraded` TCP RST:** A degraded DropRate now aborts both relay ends with TCP RST instead of splicing live byte streams.
- **`FUSS_BOOTSTRAP_SYNC`:** Dolt and immudb `crashfs` ready probes can create the initial schema and recursively fsync the data directory before warmup, so a later `power_cut` does not treat an unsynced bootstrap as target durability.
- **YAML trial phase:** `determinePhase` no longer labels YAML targets `before-start` from the fake adapter's progress log. Acknowledged YAML trials report `pre-ack` or `post-ack`.
- **Examples:** NATS 3-node JetStream target; SeaweedFS 3-filer `meta_aggregator` convergence scenario, with `verify-convergence.sh` resolving `seaweedworker` relative to the script directory; PostgreSQL/immudb and Dolt `pipe_op` harnesses.
- **ToyKV quickstart:** README Step 1 uses `-target-config=examples/toykv/toykv.yaml`. CI runs that exact command and fails unless a `LOST WRITE` trial has `acks > 0` and no `before-start` label with acks.
- **Docs:** Impact-first Trophy Case, including SeaweedFS and Dolt upstream fix links. `docs/cli-and-faults.md`, `llms.txt`, `skills/fuss/SKILL.md`, and `skills/fuss/CONFIG.md` document explore, `disk_error`, `corrupt`, `verify_acks`, `max_in_flight_per_key`, and `FUSS_HISTORY_PATH`.
- **Go floor:** The module baseline is `Go 1.26.0`.

## v1.4.0 (2026-12-22)

- **Persistent NDJSON workers:** `workload.driver` `pipe_kv` and `pipe_op` keep one subprocess per worker slot and speak protocol 1 on stdin/stdout.
- **Docs:** The README is a landing page. `docs/cli-and-faults.md` documents the v1 NDJSON worker protocol and the `exec_op` versus `pipe_kv` benchmark.

## v1.3.1

- **Elle `OpInfo` reads:** `pkg/elle` ignores unobserved nil reads on committed `OpInfo` transactions.

## v1.3.0

- **`pkg/elle` and `check.list_append`:** Zero-dependency Adya/Elle list-append checker, plus scenario wiring and replay support.
- **`check.convergence`:** Post-heal replica agreement poll, with `run_command` `expect_exit` landing telemetry.
- **`k/N` reproduction:** `-replay-bundle -repeat N` records `repro_hits`, `repro_attempts`, and `repro_rate`.
- **CI summaries:** `-step-summary` writes a Markdown run summary. `-regressions` runs SHA-256 pinned seeds.

## v1.2.0 (2026-12-16)

- **Trial classifier and `-strict-exit`:** `internal/engine/classify.go` classifies each trial once. `-strict-exit` exits `4` when every non-PASS trial is inconclusive and `1` when any trial is a correctness failure. Without the flag, a non-PASS trial still exits `1`. The `-json` `summary` line adds integer `correctness_fail` and `inconclusive` counts.
- **`known_bugs`:** A scenario can name an upstream bug. Each entry needs `reason_regex` or `log_regex`, so a verdict alone cannot mask a failure, and the verdict and property are checked against the scenario. `-no-known-bugs` turns matching off. When matching is on, the summary adds `known_fail` and `known_bug_hits`. JUnit writes `<skipped>` for a match. `fuss explain` prints the known-bug name and issue.
- **CLI and docs:** An unexpected root positional (for example `fuss int`) exits `2` and names the valid subcommands. `fuss explain` ranks log clues from generic severity signals, prefers lines near the fault window, and says when `history.jsonl` was not recorded. `fuss init` leaves `fault_during_inflight` commented out until a basic run passes. `docs/quickstart.md`, `skills/fuss/SKILL.md`, and `STABILITY.md` match the current exit codes, `exec_op` contract, and additive `bundle.json` compatibility rules.
- **CI:** The Docker image build is checked in CI, and `action.yml` caches `go.sum` on a normalized path.
- **`power_cut` with nothing dropped** (`182f78d`, 2026-12-15, included in v1.1.0 and later): a cut that finishes restarting at least one node counts as fired for `fault_action_fired`, `fault_during_inflight`, and post-fault recovery classification even when `dropped_files`, `dropped_dir_ops`, and `torn_files` are all zero. It counts only when `nodes_cut` is at least 1, the detail has no `error=`, and it is not `cut_incomplete=true`. A missing or zero `nodes_cut`, `cut_incomplete=true`, or an `error=` with no drops or tears does not count, so an unexercised cut cannot turn an `eventually_available` miss into a correctness failure.
- **Default `crashfs` I/O mode** (`87200d3`, 2026-12-14, v1.1.0): omitting `topology.crash_fs_io_mode` selects `write_through` instead of the v1.0.0 direct-I/O mode. `direct` remains opt-in.

## v1.1.2 (2026-12-16)

- **Container image:** The builder stage copies every root `*.go` file, including `init.go` and `explain.go`, so `go build` succeeds for `ghcr.io/kriyanshii/fuss:v1.1.2`.

## v1.1.1 (2026-12-16)

- **`fuss init`:** Flag-driven starter scaffold. `--template kv` (default, one node) or `--template raft` (3 nodes, `all_nodes_ready: true`). `--binary` fills `topology.start` (default `./my-server`). With no `-o` / `--out`, the YAML goes to stdout. `-o` / `--out` exits 2 if the file already exists, unless `--force`. Unknown templates and flags exit 2.
- **`fuss explain`:** `fuss explain <bundle-dir>` reads a saved bundle and prints what broke, fault attribution, a minimal timeline, up to three log clues, and the replay command. `--format` is `text` (default), `md`, or `json`. `--max-ops` defaults to 4. `--no-logs` skips log clues. Exit 0 means the bundle was read, including a non-PASS verdict. Exit 2 means the bundle could not be loaded.
- **`all_nodes_ready`, DEFER-1 through DEFER-5, DEFER-7 through DEFER-9, issue #45:** Opt-in `all_nodes_ready` fails a trial that still has an unready node after recovery. Replay and shrink check `nemesis_events.json` and `history.jsonl`. Control process groups and temp dirs are reaped on `SIGINT`/`SIGTERM`. Multi-doc YAML and invalid flag scalars are rejected. Issue #45 fixes the crashfs post-rollback torn-write link-count check, with a Linux `/dev/fuse` regression test. The zombie self-check waits for the control's marker before `Kill`, so a busy `-race` run does not settle on `not-started`.
- **Examples and the agent skill:** `examples/liftbridge` (3-node partition and `power_cut` `scope: single`), `examples/oxia` (leader-tracked isolation), and `examples/openbao` (standby reads and snapshot-restore `run_command`). `skills/fuss/SKILL.md` quotes promises from the target's own docs, keeps the promise miner optional, lists harnesses by fault shape, and runs `fuss explain` before source reading.
- **Docs layout:** The README quickstart is shorter. Full flags are in `docs/cli.md`. Release notes are in this file. The verified-runs matrix is in `docs/benchmarks.md`.
- **Container image:** Multi-arch (`linux/amd64`, `linux/arm64`) image `ghcr.io/kriyanshii/fuss`, with `fuse3`/`fusermount3` plus `bash`, `curl`, `jq`, and `procps`. Published on `v*` tags. `--device /dev/fuse --cap-add SYS_ADMIN` is required only for `crashfs` `power_cut`.

## v1.1.0

- **`-junit-xml`:** `-junit-xml <path>` writes a JUnit XML report for GitHub Actions, GitLab, or Jenkins. Stdout and `-json` stay the same. The file is still written when fuss exits 1.
- **Docker image:** The published multi-arch (`linux/amd64`, `linux/arm64`) image bundles `fuss` with `fuse3`/`fusermount3` and shell utilities (`bash`, `curl`, `jq`, `procps`): `ghcr.io/kriyanshii/fuss:v1.1.0`.

## v1.0.0

- **Stability contract:** Exit codes, `-json` fields, failure bundles, and accepted YAML keys are documented in [STABILITY.md](STABILITY.md).

## v0.9.0

- **`run_command` nemesis:** Runs a target's own command during the fault window and, when `heal_cmd` is set, the paired restore after `duration`. `on_error` is `record` (default) or `fail_trial`. Shrink and replay keep an inject and its heal as one unit.
- **`fuss shrink -attempts` (default `3`):** Sequential replays of each candidate schedule. `-attempts=1` is the fast deterministic check. Exit `0` when the shrunk bundle is written, `1` when the baseline verdict is not reproduced, `2` for invalid flags and setup/I/O errors (for example `-attempts` less than 1, or the bundle cannot be loaded). `SIGINT`/`SIGTERM` cancel shrink with cleanup and exit `130`/`143`, matching live multi-seed runs. The top-level flag for `-shrink-bundle` and `-auto-shrink` is `-shrink-attempts` (default `3`).
- **Cold-triage addresses:** `evidence.topology` records `client_proxy_addr` and `peer_proxy_addr`. `op_excerpt[].node_id` names the node for an operation target.
- **`power_cut` removal telemetry:** each cut's detail includes `removed_inodes`, counting unsynced directory removals, unlinks, and overwrite renames still in the crashfs journal.
- **rqlite membership:** [`examples/rqlite/rqlite-membership.yaml`](examples/rqlite/rqlite-membership.yaml) demotes a voter with `POST /demote` and restores it with `POST /promote`. `fault_action_fired` for `run_command` requires a successful inject (`exit_code` 0, not timed out). Five seeds from seed 1, `examples/rqlite/rqlited` v10.8.1, local v0.9.1 re-run: exit 0 in 221.82s. Seeds 1–5 `PASS`. Summary `acks` 3936 (`788`, `727`, `847`, `788`, `786`). `porcupine`, `set`, `eventually_available`, and `fault_action_fired_run_command` each hit 5.

## v0.7.0

- **Parallel multi-seed runner (`-jobs N`, default `1`):** Runs up to `N` seeds concurrently with identical per-seed RNG derivation and deterministic seed-ordered output. Ephemeral topology ports (`base: 0`, `client_base: 0`) are reserved per trial and released after teardown, fixed-port configs serialize automatically, and `SIGINT`/`SIGTERM` cleanly tears down all active topologies and FUSE mounts (exiting `128 + sig`).
- **Automatic shrinking (`-auto-shrink`, default `false`):** Delta-debugs the first correctness failure in seed order (capped to one failing seed under `-jobs > 1`), saves the minimized bundle under `<trial-dir>/minimized/`, and prints a `-replay-bundle` reproducer command in the summary without masking the original failure verdict or exit code.
- **Default process-group teardown (`Setpgid: true`):** Every Unix topology node starts in its own process group (`-pgid` `SIGTERM` with `SIGKILL` fallback and process-group drain) so shell wrappers and backgrounded child processes cannot leak as orphans, backed by per-trial leftover process auditing.
- Builds on v0.6.0: rootless Linux `power_cut` durability testing (`topology.crash_fs: true`, `scope: single|majority|all`), native `resp_kv` and `min_ok`, `-shrink-bundle <dir>`, `vcas`, `bank` (`history.CheckBank`), and zero-Go GitHub Actions (`kriyanshii/fuss@v0.7.0`).

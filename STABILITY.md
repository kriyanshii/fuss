# Stability (v1.0.0)

This is the v1.0.0 contract. A change to the exit codes, the `-json` keys below, the failure-bundle files, or an accepted YAML key is a new major version. Field meaning for scenario authors stays in `skills/fuss/CONFIG.md`.

## Strict YAML

`unmarshalStrictYAML` decodes with `KnownFields(true)`. An unknown mapping key, at any depth, is a setup error (exit 2). An empty document is an error. Nested keys that `yaml.Node` would otherwise ignore are rejected the same way.

Accepted keys are the `yaml` struct tags in `internal/engine/yaml_config.go` at this tag. Top-level keys:

`name`, `binary`, `args`, `env`, `data_dir`, `port_base`, `port_mod`, `start`, `health`, `workload`, `kill`, `restart`, `steps`, `topology`, `fault`, `nemesis`, `check`, `properties`, `controls`.

## Exit codes

| Code | When |
| --- | --- |
| 0 | Every trial is `PASS` and every `sometimes` check met its minimum, or `-replay-bundle` matched the saved verdict and check reason. |
| 1 | A trial is not `PASS`, a `sometimes` check is unmet, or a replay does not match. With `-strict-exit`, code 1 is a correctness failure (or an unmet `sometimes` check, or a replay mismatch). |
| 2 | The scenario, flags, bundle, or environment cannot be loaded. No verdict was produced. |
| 3 | A control is broken. No seeds were run. |
| 4 | `-strict-exit` only. At least one inconclusive trial and no correctness failure. Without the flag, that run exits `1`. |
| 130 | `SIGINT` (`128+2`) after topologies and FUSE mounts are torn down. |
| 143 | `SIGTERM` (`128+15`) after the same cleanup. |

Without `-strict-exit`, codes `0`, `1`, `2`, `3`, `130`, and `143` match v1.1.2. 130 and 143 replace the trial code. Shrink uses those six codes. Exit `4` is only a live sweep with `-strict-exit`.

## `-json`

Stdout is one JSON object per line. Human text, including a non-PASS `summary.txt`, stays on stderr.

`control`: `type`, `name`, `ok`. `seed` when the control is per-seed. `error` when `ok` is false.

`trial`: `type`, `mode`, `seed`, `label`, `verdict`, `dir`, `dir_kept`, `evidence`. `reason` only when it starts with `bank_`. `dir_kept` is false when `verdict` is `PASS`. `evidence` always has `delay_ms`, `killed`, `status`, `exit`, `took_ms`, `acks`, and may add `topology`, `isolate`, `pause`, `check`.

`summary`: `type`, `mode`, `seeds`, `pass`, `fail`, `acks`, `correctness_fail`, `inconclusive`. `properties` when any property ran. `failed_bundles` when any were saved. `auto_shrink` when auto-shrink ran. Each property object has `name`, `kind`, `hits`, `total_trials`, `passed`. `sometimes` also has `min_hits`. A calibration skip adds `skipped`. `correctness_fail` and `inconclusive` are integers on every summary line, including when `-strict-exit` is off. They count trials in those classes. `fail` remains the count of trials whose verdict is not `PASS` (`correctness_fail` + `inconclusive`).

`shrink`: `type`, `before`, `after`, `trials`, `attempts_limit`, `trials_run`, `capped`, `out`, `events`.

## Failure bundle

`-save-failed-bundle <dir>` writes `<dir>/seed-<seed>/` for each non-PASS trial. `-save-bundle` is the same layout for one seed (`-n` must be 1).

| File | When |
| --- | --- |
| `bundle.json` | Always. `format` is `1`. Keys: `format`, `fuss_revision`, `target` (`name`, `binary`, `checksum`, optional `version`), `seed`, `scenario`, `scenario_sha256`, `inputs` (`seed`, `n`, `scenario`), `ack`, `cut`, `read`, `verdict`, optional `minimized`, `no_kill`, `check_reason`, `evidence.topology`. |
| `scenario.yaml` | Always. The checksum in `bundle.json` is of this copy. |
| `history.jsonl` | One operation per line: `process`, `op`, `key`, `value`, `call_ns`, `return_ns`, `status`. Optional: `old_value`, `expected_version`, `version`, `from`, `to`, `amount`, `balances`, `target`, `error`. `history.edn` is the same history. |
| `nemesis_events.json` | A JSON array. Each event has `timestamp_ns` and `action`. Optional: `targets`, `mode`, `direction`, `flow`, `details`, and the `run_command` fields (`name`, `phase`, `target_node_id`, `target_index`, `cmd`, `heal_cmd`, `at_ms`, `duration_ms`, `timeout_ms`, `on_error`, `exit_code`, `timed_out`, `stdout_tail`, `stderr_tail`, `pair`). |
| `summary.txt` | The non-PASS checker text, when there is any. |
| `porcupine.html` | When Porcupine wrote a trace. |
| `triage.json` | Non-PASS only. `format` is `1`, and the file is at most 64 KiB. Keys: `verdict`, `seed`, `target`, `config_path`, `replay_command`, `failed_checks`, `unobserved_sometimes`, `fault_window`, `fault_window_truncated`, `op_excerpt`, `op_excerpt_truncated`, `log_tails`. |
| `target.log`, `node_<id>.log` | Combined trial output, and one file per node when the trial wrote node logs. |

`triage.json` `replay_command` is `fuss -replay-bundle .`, run from the bundle directory. A `PASS` bundle has no `triage.json`.

### Replay

`-replay-bundle` replays the nemesis schedule recorded in `nemesis_events.json`. `actionForReplay` applies the saved node indices for `power_cut`, `pause_node`, and every other targeted action. It does not re-read `node_file` for `target: leader`. A target with non-deterministic leader election can diverge on replay unless the initial leader is stabilized before the schedule runs.

Exit `0` means the replay matched the saved verdict. Replaying a saved failure after a fix that now returns `PASS` is a mismatch, so the process exits `1` and the replay line is `verdict PASS (), bundle NONLINEARIZABLE` (or whichever verdict the bundle saved). That exit is the check that the new run no longer reproduces the saved failure. There is no flag that turns a fixed replay into exit `0`.

## `exec_op` status exit codes (additive)

Fuss exports `FUSS_INFO_EXIT_CODE=120` (`engine.EnvInfoExitCode` / `engine.ExecOpInfoExitCode`) to every `exec_op` subprocess so adapters can signal indeterminate outcomes immediately without stalling until `workload.timeout`.

Exit classification precedence for `exec_op`:

| Outcome | Mutating ops (`put`, `cas`, `vcas`, `transfer`, `delete`) | Non-mutating reads (`get`, `read_all`) |
| --- | --- | --- |
| Exit `0` | `ok` | `ok` (empty stdout on `get` is absent) |
| Parent `workload.timeout` / context cancellation | `info` | `fail` |
| Exit `120` (`FUSS_INFO_EXIT_CODE`) | `info` | `fail` |
| Any other non-zero exit (`1–119`, `121–255`), signal death without timeout, or spawn error | `fail` | `fail` |

- Trimmed, whitespace-collapsed `stderr` (bounded to 512 bytes) from non-`ok` `exec_op` calls is recorded in the optional `error` field of `history.jsonl` (and carried into `triage.json` `op_excerpt`). Exit `120` is a normal workload `info` outcome, never a harness error.
- **Backwards compatibility:** Adapters that do not opt in to exit `120` continue to work identically—exiting `0` for `ok`, any other non-zero exit for `fail`, or blocking until `workload.timeout` to record `info` on mutating ops.

## `-junit-xml` (additive, v1.1.0)

`-junit-xml <path>` writes a UTF-8 JUnit XML report to `<path>` and nowhere else. An empty path leaves the flag off. The report is not written to stdout or stderr, so stdout is unchanged, including `-json` (one JSON object per line). When the file is written, the process exit code is the same as a run without `-junit-xml`, including `-strict-exit`.

The file is written for `-n` sweeps and for `-replay-bundle`, including runs that exit `1` or `4`. Combining `-junit-xml` with `-shrink-bundle`, `-self-check` (no target), or `-control` exits `2` without writing a file, and `fuss shrink` does not accept `-junit-xml`. The destination path and parent directory are validated before any trial runs: a whitespace-only path, a trailing separator, an existing directory, or a missing, non-directory, or non-writable parent directory prints an error on stderr and exits `2` with no verdict, the same setup failure as an invalid flag. The write itself is atomic (a temporary file in that directory, `fsync`, close, then rename). A write that still fails exits `2` and removes the temporary file.

The document is `<testsuites name="fuss">` with one `<testsuite>` named for the scenario. Its properties are `target`, `config`, `mode` (`live` or `replay`), `seed_start`, and `trials`. Each seed is `<testcase name="seed-<seed>">`, sorted by ascending seed. A replay is one `<testcase name="replay-<bundle_name>">`. `skipped` is `0`.

Each trial is classified by the same function that fills `correctness_fail` / `inconclusive` and `-strict-exit`. A `PASS` trial has no child element. A correctness failure is a `<failure>`: `NONLINEARIZABLE`, `LOST WRITE`, `FAIL` (including a bank invariant and post-fault `all_nodes_ready`), any other confirmed verdict, and a post-fault `eventually_available` miss (the cluster passed its initial ready check, a nemesis fault ran, and the quiet-window threshold was missed). An unmet `sometimes` check is also a `<failure>`. It is emitted only when it is unmet. It does not change the seed verdicts; it adds `<testcase name="sometimes-<name>">`, and `tests` counts that case. An inconclusive trial is an `<error>`: `UNAVAILABLE` without that post-fault recovery context, `UNKNOWN` (including a pre-fault startup `nodes_not_ready`, where the cluster never became ready before a fault ran, and `porcupine_timeout`), a vacuous `FAIL` (`bank_no_transfers` or `no_acknowledged_writes`), `all_nodes_ready` when the cluster never passed its initial ready check, and an empty verdict (`harness`). A replay that matches a correctness verdict is a passing testcase even when that verdict is not `PASS`. A replay whose trial is inconclusive is an `<error>` even when the saved bundle matches. For `-replay-bundle`, the process exit code is still the match result (`0` or `1`).

## `-strict-exit` (additive, v1.2.0)

`-strict-exit` defaults to off. Without it, a trial that is not `PASS` exits `1`, an unmet `sometimes` check exits `1`, and a replay mismatch exits `1`.

With `-strict-exit`, a live sweep uses the classes above:

| Outcome | Exit |
| --- | --- |
| A signal (`130` / `143`) | unchanged |
| Setup or usage error, including `-strict-exit` combined with `-replay-bundle`, `-shrink-bundle`, or `-self-check` | `2` |
| Broken control (`-control` or scenario pre-seed control) | `3` |
| `correctness_fail` ≥ 1 | `1` (a correctness failure wins over inconclusive trials: seed 3 `NONLINEARIZABLE` and seed 7 `UNAVAILABLE` exits `1`) |
| `correctness_fail` = 0 and `inconclusive` ≥ 1 | `4` |
| `correctness_fail` = 0 and `inconclusive` = 0 | `0` |

An unmet `sometimes` check still exits `1` in both modes. `-strict-exit` with `-replay-bundle`, `-shrink-bundle`, or `-self-check` prints an error on stderr and exits `2` before any trial or control runs. `-strict-exit` is allowed with `-control` and with a scenario's pre-seed controls; a broken one still exits `3`.

## `topology.crash_fs_io_mode` (additive, v1.1.0)

`topology.crash_fs_io_mode` selects the FUSE I/O mode for `crash_fs` mounts: `"write_through"` (default when omitted; cached reads and `MAP_SHARED` `mmap` with synchronous write-through `FUSE_WRITE` and `CAP_WRITEBACK_CACHE` disabled) or `"direct"` (opt-in v1.0.0 `FOPEN_DIRECT_IO` mode). Any other value—including whitespace-padded values—or setting `crash_fs_io_mode` when `topology.crash_fs` is `false` is a setup error (exit `2`). Existing v1.0.0 scenarios that omit `crash_fs_io_mode` default to `"write_through"` and remain valid unchanged.

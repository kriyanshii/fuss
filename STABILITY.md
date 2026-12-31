# Stability (v1.0.0)

This is the v1.0.0 contract. A change to the exit codes, the `-json` keys below, the failure-bundle files, or an accepted YAML key is a new major version. Field meaning for scenario authors stays in `skills/fuss/CONFIG.md`.

## Strict YAML

`unmarshalStrictYAML` decodes with `KnownFields(true)`. An unknown mapping key, at any depth, is a setup error (exit 2). An empty document is an error. Nested keys that `yaml.Node` would otherwise ignore are rejected the same way.

Accepted keys are the `yaml` struct tags in `internal/engine/yaml_config.go` at this tag. `workload.driver: s3_kv` adds the optional nested `workload.s3` block (`bucket`, `region`, `access_key`, `secret_key`, `key_prefix`, `key_count`, `payload_bytes`, `node_file`, `enable_conditional`, `enable_list_check`, `strict_etag_match`, `stale_etag_percent`, `weights`). Existing scenarios that omit `s3` still parse. Top-level keys:

`name`, `binary`, `args`, `env`, `data_dir`, `port_base`, `port_mod`, `start`, `health`, `workload`, `kill`, `restart`, `steps`, `topology`, `fault`, `nemesis`, `check`, `properties`, `controls`, `known_bugs`.

## Exit codes

| Code | When |
| --- | --- |
| 0 | Every trial is `PASS` and every `sometimes` check met its minimum, or `-replay-bundle` is `REPRODUCED` or `INTERMITTENT`. A live sweep whose every non-`PASS` trial matched `known_bugs` also exits `0`. `-regressions` exits `0` when every lock matches and every entry matches its expected verdict. |
| 1 | A trial is not `PASS` and did not match `known_bugs`, a `sometimes` check is unmet, or a replay is `NOT_REPRODUCED` or `REPLAY DIVERGED`. With `-strict-exit`, code 1 is an unmatched correctness failure (or an unmet `sometimes` check, or a replay mismatch). `-regressions` exits `1` on a verdict or label mismatch, or on `UNMET_SOMETIMES` for a `PASS`-expected entry. |
| 2 | The scenario, flags, bundle, manifest, or environment cannot be loaded. No verdict was produced. |
| 3 | A control is broken, or `-regressions` found a `lock_files` SHA-256 mismatch. No seeds were run. |
| 4 | `-strict-exit` only. At least one inconclusive trial and no correctness failure. Without the flag, that run exits `1`. `-regressions -strict-exit` uses the same split for pinned entries. A `-replay-bundle` trial whose non-`PASS` signature differs from the bundle is `REPLAY DIVERGED` and exits `1`, including with `-strict-exit`. |
| 130 | `SIGINT` (`128+2`) after topologies and FUSE mounts are torn down. |
| 143 | `SIGTERM` (`128+15`) after the same cleanup. |

Without `-strict-exit`, codes `0`, `1`, `2`, `3`, `130`, and `143` match v1.1.2. 130 and 143 replace the trial code. Shrink uses those six codes. Exit `4` is a live sweep or `-regressions` run with `-strict-exit`. A `-replay-bundle` miss that is `REPLAY DIVERGED` exits `1` even with `-strict-exit`.

## `-json`

Stdout is one JSON object per line. Human text, including a non-PASS `summary.txt`, stays on stderr. `-regressions -json` writes one compact object with `"mode": "regressions"` instead of the sweep `trial` / `summary` lines.

`control`: `type`, `name`, `ok`. `seed` when the control is per-seed. `error` when `ok` is false.

`trial`: `type`, `mode`, `seed`, `label`, `verdict`, `dir`, `dir_kept`, `evidence`. `reason` only when it starts with `bank_`. `known_bug` and `known_bug_issue` only when a live trial matched `known_bugs`. `dir_kept` is false when `verdict` is `PASS`. `evidence` always has `delay_ms`, `killed`, `status`, `exit`, `took_ms`, `acks`, and may add `topology`, `isolate`, `pause`, `check`. `commands` is present when the trial recorded at least one `run_command` inject. Each key is the action `name`. Each value has integer `attempted`, `landed`, and `timed_out`. `convergence` is present when `check.convergence.cmd` ran. It records `status`, `polls`, `elapsed_ms`, `agreeing_groups`, per-node `sha256` values, and `diff_preview` on divergence. `list_append` is present when `check.list_append.endpoint` ran. It records `valid`, `unknown`, `models`, `not_models`, `anomalies`, `stats`, and `proof`. The field is omitted when `check.list_append` is unset. `evidence.acks` still counts successful operations, including each `200 OK` list-append transaction with `"status": "ok"`.

`summary`: `type`, `mode`, `seeds`, `pass`, `fail`, `acks`, `correctness_fail`, `inconclusive`. `properties` when any property ran. `failed_bundles` when any were saved. `auto_shrink` when auto-shrink ran. Each property object has `name`, `kind`, `hits`, `total_trials`, `passed`. `sometimes` also has `min_hits`. A calibration skip adds `skipped`. `correctness_fail` and `inconclusive` are integers on every summary line, including when `-strict-exit` is off. They count trials in those classes. `fail` is `correctness_fail` + `inconclusive`. With no `known_bugs` entries, or with `-no-known-bugs`, that is every trial whose verdict is not `PASS`. When known-bug matching is active, a matched trial is counted in `known_fail` instead, and `pass` + `fail` + `known_fail` = `seeds`.

`shrink`: `type`, `before`, `after`, `trials`, `attempts_limit`, `trials_run`, `capped`, `out`, `events`. After a successful shrink, `repro_matches` records candidate-acceptance matches, and `repro_hits`, `repro_attempts`, and `repro_rate` record the final verification of the minimal schedule.

`replay`: emitted by `-replay-bundle -json` with `-repeat=1`. Keys: `type`, `expected` (`verdict`, `reason`, `label`), `matched`, `total`, `passed`, `diverged`, `outcome`, `label_checked`, `reason_checked`, `min_matches`. `divergent_trials` is present when any trial diverged. With `-repeat N` and N>1, the same keys sit on the summary object.

## Failure bundle

`-save-failed-bundle <dir>` writes `<dir>/seed-<seed>/` for each non-PASS trial. `-save-bundle` is the same layout for one seed (`-n` must be 1).

| File | When |
| --- | --- |
| `bundle.json` | Always. `format` is `1`. Keys: `format`, `fuss_revision`, `target` (`name`, `binary`, `checksum`, optional `version`), `seed`, `scenario`, `scenario_sha256`, `inputs` (`seed`, `n`, `scenario`), `ack`, `cut`, `read`, `verdict`, optional `minimized`, `no_kill`, `check_reason`, optional `label`, optional `known_bug`, optional `known_bug_issue`, `evidence.topology`. A shrunk bundle also records `repro_matches` and `repro_attempts` from candidate acceptance. |
| `scenario.yaml` | Always. The checksum in `bundle.json` is of this copy. |
| `history.jsonl` | One operation per line: `process`, `op`, `key`, `value`, `call_ns`, `return_ns`, `status`. Optional: `found`, `old_value`, `expected_version`, `version`, `from`, `to`, `amount`, `balances`, `target`, `error`, `s3`. `history.edn` is the same history. Non-S3 records omit `s3`. An `s3_kv` record sets `s3.outcome_class` and may set `s3.expected_match_etag`, `s3.expected_write_etag`, `s3.returned_etag`, `s3.prefix`, `s3.listed_keys`, `s3.http_status`, `s3.s3_code`, and `s3.endpoint`. |
| `nemesis_events.json` | A JSON array. Each event has `timestamp_ns` and `action`. Optional: `targets`, `mode`, `direction`, `flow`, `details`, and the `run_command` fields (`name`, `phase`, `target_node_id`, `target_index`, `cmd`, `heal_cmd`, `at_ms`, `duration_ms`, `timeout_ms`, `on_error`, `expect_exit`, `exit_code`, `timed_out`, `landed`, `stdout_tail`, `stderr_tail`, `pair`). |
| `summary.txt` | The non-PASS checker text, when there is any. |
| `invariants.json` | When `check.kind: invariants` produced valid JSONL invariant records. |
| `convergence.json` | When `check.convergence.cmd` ran. Same object as the trial `-json` `convergence` field. |
| `list_append_history.json` | When `check.list_append.endpoint` ran. Jepsen/elle-cli-compatible JSON array of invoke/ok/fail/info transactions. |
| `list_append.json` | When `check.list_append.endpoint` ran. Structured Elle result plus the `elle.Explain` text. |
| `porcupine.html` | When Porcupine wrote a trace. |
| `triage.json` | Non-PASS only. `format` is `1`, and the file is at most 64 KiB. Keys: `verdict`, `seed`, `target`, `config_path`, `replay_command`, `failed_checks`, `unobserved_sometimes`, `fault_window`, `fault_window_truncated`, `op_excerpt`, `op_excerpt_truncated`, `log_tails`. Optional `repro_hits`, `repro_attempts`, and `repro_rate` are written by `fuss shrink` after the final verification. Older bundles omit them. |
| `target.log`, `node_<id>.log` | Combined trial output, and one file per node when the trial wrote node logs. |

Additive optional fields in `bundle.json` are minor, backwards-compatible additions, not a breaking major change. Current examples are `nemesis_events_sha256`, `known_bug`, `known_bug_issue`, `label`, `repro_matches`, and `repro_attempts`. Older readers ignore unknown keys. A missing or empty `label` skips the label check on replay. A missing or empty `check_reason` skips the reason check the same way. Omitting an empty `evidence` object is the same kind of compatible addition: a reader treats a missing `evidence` like an empty one.

`triage.json` `replay_command` is `fuss -replay-bundle .`, run from the bundle directory. A `PASS` bundle has no `triage.json`.

### Replay

`-replay-bundle` replays the nemesis schedule recorded in `nemesis_events.json`. `actionForReplay` applies the saved node indices for `power_cut`, `pause_node`, and every other targeted action. It does not re-read `node_file` for `target: leader`. A target with non-deterministic leader election can diverge on replay unless the initial leader is stabilized before the schedule runs.

Exit `0` means the replay is `REPRODUCED` or `INTERMITTENT`. Replaying a saved failure after a fix that now returns `PASS` is `NOT_REPRODUCED`, so the process exits `1`. A non-`PASS` trial whose verdict, reason, or saved label differs is `REPLAY DIVERGED` and also exits `1`. An empty saved `check_reason` skips the reason check. There is no flag that turns a fixed replay into exit `0`.

`-repeat N` (default `1`) runs the saved schedule N times. N below 1 exits `2` with empty stdout. Visited `-repeat` is accepted only with `-replay-bundle` or `-shrink-bundle`; a live sweep, `-regressions`, `-self-check`, `-version`, or any other mode exits `2` with empty stdout. `-repeat=1` and `-repeat=N` use the same `(verdict, reason, label)` match. An empty saved label skips the label check and sets `label_checked` to false. An empty saved `check_reason` skips the reason check and sets `reason_checked` to false. For N>1, controls run once; a broken control exits `3` and skips the remaining attempts. An attempt counts as a hit when `replayMatches` succeeds. `repro_verdicts` still records the raw verdict of every attempt. `-json` then writes one summary object with the usual keys plus `repro_hits`, `repro_attempts`, `repro_rate` (`"k/N"`), `repro_verdicts`, and the replay trust fields, including `reason_checked` and `min_matches`. The human report adds `Reproduced: k/N (X%)` and the outcome line. Exit `0` means `REPRODUCED` or `INTERMITTENT`. Exit `1` means `NOT_REPRODUCED` or `REPLAY DIVERGED`. `-replay-min-matches N` (`1 <= N <= -repeat`) exits `0` only when `matched >= N` and `diverged == 0`; otherwise the CLI exits `1`. When `1 <= matched < repeat` and `diverged == 0`, `-json` `outcome` remains `INTERMITTENT` even if `-replay-min-matches N` causes the CLI to exit `1`. `-strict-exit` with `-replay-bundle` and `-repeat=1` still exits `2`. Replay does not modify the input bundle.

## `exec_op` status exit codes (additive)

Fuss exports `FUSS_INFO_EXIT_CODE=120` (`engine.EnvInfoExitCode` / `engine.ExecOpInfoExitCode`) to every `exec_op` subprocess so adapters can signal indeterminate outcomes immediately without stalling until `workload.timeout`.

Exit classification precedence for `exec_op`:

| Outcome | Mutating ops (`put`, `cas`, `vcas`, `transfer`, `delete`) | Non-mutating reads (`get`, `read_all`) |
| --- | --- | --- |
| Exit `0` | `ok` | `ok` (empty stdout on `get` is absent) |
| Parent `workload.timeout` / context cancellation | `info` | `fail` |
| Exit `120` (`FUSS_INFO_EXIT_CODE`) | `info` | `fail` |
| Any other non-zero exit (`1-119`, `121-255`), signal death without timeout, or spawn error | `fail` | `fail` |

- Trimmed, whitespace-collapsed `stderr` (bounded to 512 bytes) from non-`ok` `exec_op` calls is recorded in the optional `error` field of `history.jsonl` (and carried into `triage.json` `op_excerpt`). Exit `120` is a normal workload `info` outcome, never a harness error.
- **Backwards compatibility:** Adapters that do not opt in to exit `120` continue to work identically, exiting `0` for `ok`, any other non-zero exit for `fail`, or blocking until `workload.timeout` to record `info` on mutating ops.

## `-step-summary` (additive)

`-step-summary <path>` appends a GitHub-flavored Markdown run summary to `<path>`. An empty path (`""`) leaves the flag off, so `-step-summary="$GITHUB_STEP_SUMMARY"` is a no-op in a local shell. `"-"` writes the Markdown to stderr. A file path appends with mode `0644`. The summary is never written to stdout, so `-json` stays one JSON object per line and exit codes `0`-`4` stay unchanged. The summary is written for exits `0`, `1`, `3`, and `4`. A write error prints one warning on stderr and leaves the trial exit code unchanged.

## `-regressions` (additive)

`-regressions PATH` loads a `version: 1` YAML manifest and runs each entry's pinned `(scenario, seed)` once. `flag.Visit` allows only `-regressions`, `-json`, `-step-summary`, and `-strict-exit`. Any other explicitly passed flag, including `-target-config`, `-adapter`, `-replay-bundle`, `-self-check`, `-seed`, `-n`, and `-save-failed-bundle`, exits `2`. Default flag values are ignored.

Paths in the manifest resolve relative to the manifest directory. Each entry must lock its own scenario file. Before any control or seed runs, Fuss hashes every unique `lock_files` path. A digest mismatch prints the path, expected SHA-256, and actual SHA-256, prints `CONTROL BROKEN: Fuss cannot be trusted; no seeds run`, and exits `3` with zero controls and zero seeds. After the locks match, Fuss runs each unique scenario's existing control checks once, in manifest order. A broken control exits `3` with zero regression seeds.

`-json` writes one compact object: `mode` (`regressions`), `manifest`, `exit_code`, `locks_verified`, optional `control_error`, and `entries`. Each entry keeps the verbatim trial verdict. An entry matches when `actual_verdict` equals `expected_verdict`, `expected_label` is empty or equals the trial label, and a `PASS`-expected trial has no `UNMET_SOMETIMES`. Exit `0` means every lock matched and every entry matched. Exit `1` is a correctness mismatch or `UNMET_SOMETIMES` on a `PASS`-expected entry. Exit `4` is `-strict-exit` with only inconclusive mismatches. Exit `2` writes the setup error to stderr and nothing to stdout. `-step-summary` records the same exit, including a `> [!CAUTION]` block on a lock mismatch.

## `-junit-xml` (additive, v1.1.0)

`-junit-xml <path>` writes a UTF-8 JUnit XML report to `<path>` and nowhere else. An empty path leaves the flag off. The report is not written to stdout or stderr, so stdout is unchanged, including `-json` (one JSON object per line). When the file is written, the process exit code is the same as a run without `-junit-xml`, including `-strict-exit`.

The file is written for `-n` sweeps and for `-replay-bundle`, including runs that exit `1` or `4`. Combining `-junit-xml` with `-shrink-bundle`, `-self-check` (no target), or `-control` exits `2` without writing a file, and `fuss shrink` does not accept `-junit-xml`. The destination path and parent directory are validated before any trial runs: a whitespace-only path, a trailing separator, an existing directory, or a missing, non-directory, or non-writable parent directory prints an error on stderr and exits `2` with no verdict, the same setup failure as an invalid flag. The write itself is atomic (a temporary file in that directory, `fsync`, close, then rename). A write that still fails exits `2` and removes the temporary file.

The document is `<testsuites name="fuss">` with one `<testsuite>` named for the scenario. Its properties are `target`, `config`, `mode` (`live` or `replay`), `seed_start`, and `trials`. Each seed is `<testcase name="seed-<seed>">`, sorted by ascending seed. A replay is one `<testcase name="replay-<bundle_name>">`. The suite `skipped` attribute is `0` when no trial is a known failure. The root `skipped` attribute is omitted when it is `0`, so a report with no known failure matches a report from before known bugs.

Each trial is classified by the same function that fills `correctness_fail` / `inconclusive` and `-strict-exit`. A `PASS` trial has no child element. A correctness failure is a `<failure>`: `NONLINEARIZABLE`, `LOST WRITE`, `FAIL` (including a bank invariant and post-fault `all_nodes_ready`), `ISOLATION VIOLATION`, any other confirmed verdict, and a post-fault `eventually_available` miss (the cluster passed its initial ready check, a nemesis fault ran, and the quiet-window threshold was missed). An unmet `sometimes` check is also a `<failure>`. It is emitted only when it is unmet. It does not change the seed verdicts; it adds `<testcase name="sometimes-<name>">`, and `tests` counts that case. An inconclusive trial is an `<error>`: `UNAVAILABLE` without that post-fault recovery context, `UNKNOWN` (including a pre-fault startup `nodes_not_ready`, where the cluster never became ready before a fault ran, and `porcupine_timeout`), default `CONVERGENCE TIMEOUT` (`on_timeout: inconclusive`), `ISOLATION UNKNOWN`, a vacuous `FAIL` (`bank_no_transfers` or `no_acknowledged_writes`), `all_nodes_ready` when the cluster never passed its initial ready check, and an empty verdict (`harness`). A replay that matches a correctness verdict is a passing testcase even when that verdict is not `PASS`. A replay whose trial is inconclusive is an `<error>` even when the saved bundle matches. For `-replay-bundle`, the process exit code is still the match result (`0` or `1`).

## `-strict-exit` (additive, v1.2.0)

`-strict-exit` defaults to off. Without it, a trial that is not `PASS` exits `1`, an unmet `sometimes` check exits `1`, and a replay mismatch exits `1`.

With `-strict-exit`, a live sweep uses the classes above:

| Outcome | Exit |
| --- | --- |
| A signal (`130` / `143`) | unchanged |
| Setup or usage error, including `-strict-exit` combined with `-replay-bundle` and `-repeat=1`, `-shrink-bundle`, or `-self-check`. `-replay-bundle -repeat N -strict-exit` with N>1 is allowed and exits `4` when every attempt is an inconclusive miss | `2` |
| Broken control (`-control` or scenario pre-seed control) | `3` |
| `correctness_fail` ≥ 1 | `1` (a correctness failure wins over inconclusive trials: seed 3 `NONLINEARIZABLE` and seed 7 `UNAVAILABLE` exits `1`) |
| `correctness_fail` = 0 and `inconclusive` ≥ 1 | `4` |
| `correctness_fail` = 0 and `inconclusive` = 0 | `0` |

An unmet `sometimes` check still exits `1` in both modes. `-strict-exit` with `-replay-bundle` and `-repeat=1`, with `-shrink-bundle`, or with `-self-check` prints an error on stderr and exits `2` before any trial or control runs. `-replay-bundle -repeat N -strict-exit` with N>1 is allowed and uses the replay exit rules above. `-strict-exit` is allowed with `-control` and with a scenario's pre-seed controls; a broken one still exits `3`.

## `known_bugs` (additive, v1.2.0)

`known_bugs` is an optional top-level list. With no entries, or with `-no-known-bugs`, exit codes, `-json`, and `-junit-xml` match a run that has no known bugs. Field meaning for authors is in `skills/fuss/CONFIG.md`.

```yaml
known_bugs:
  - name: liftbridge-empty-state-panic
    issue: https://github.com/liftbridge-io/liftbridge/issues/569
    verdict: FAIL
    property: all_nodes_ready
    reason_regex: "all_nodes_ready"
    log_regex: "panic: failed to start Raft node: nats: invalid subject"
```

Load rejects the file (stderr, empty stdout, exit `2`) before any node starts when:

- `name` is missing, blank, or duplicated, or is not a token of letters, digits, `_`, `.`, and `-`.
- `issue` is missing, blank, or contains whitespace. A URL or an issue reference such as `#569` is accepted.
- `verdict` or `property`, when set, is blank after trimming or is not a known value for the scenario. `verdict` accepts `NONLINEARIZABLE`, `LOST WRITE`, `FAIL`, `UNAVAILABLE`, `REPLICA DIVERGENCE`, `CONVERGENCE TIMEOUT`, or a custom non-`PASS`/non-`UNKNOWN` verdict declared in the scenario's check or `properties.always` rules (`PASS`, `UNKNOWN`, `porcupine_timeout`, and undeclared values fail at load with exit `2`). `property` accepts built-in check reasons and property names (`nonlinearizable`, `lost_write`, `eventually_available`, `all_nodes_ready`, `bank_conservation`, `bank_negative`, `bank_agreement`, `porcupine`, `set`, `bank`, `rules`, `s3_linearizability_violation`, `s3_corrupt_body`, `s3_protocol_error`, `s3_indeterminate_branch_limit`, `s3_list_missing_key`, `s3_list_ghost_deleted_key`, `s3_list_phantom_key`, `s3_list_duplicate_key`, `s3_list_prefix_mismatch`, `s3_durability_sweep`) or a `properties.always`/`properties.eventually` name declared in the scenario; undeclared values fail at load with exit `2`.
- Both `reason_regex` and `log_regex` are empty. An entry cannot match on `verdict` or `property` alone.
- `reason_regex` or `log_regex` does not compile. An unknown key is the same strict-YAML setup error as any other unknown field.

Matching runs only on a live sweep, and only after `ClassifyTrial` returns a correctness failure. A `PASS` trial and an inconclusive trial are never rewritten. `-no-known-bugs` skips matching without editing the YAML. Rules are tried in order. The first rule whose every non-empty constraint matches wins:

- `verdict` equals the trial verdict.
- `property` equals the check reason, or the name of a failed `always` or `eventually` property.
- `reason_regex` matches the checker summary, the check reason, problem text, captured check values, or a failed property name.
- `log_regex` matches one line of `node_<id>.log`, `coordinator.log`, or `coordinator/coordinator.log` in the trial directory. `target.log` is not scanned. A line longer than 1 MiB is skipped and the next line is read.

A match is `ClassKnownFail`. The trial verdict in `-json` stays the real verdict. The trial object adds `known_bug` and `known_bug_issue`. `-save-failed-bundle` and `-save-bundle` still save the bundle and add those two keys to `bundle.json`. `-auto-shrink` selects only `ClassCorrectnessFail`, so a matched trial is not shrunk.

`correctness_fail` and `inconclusive` count unmatched trials only. `fail` is their sum. On a live sweep with at least one `known_bugs` entry and without `-no-known-bugs`, the summary also has integer `known_fail` (`0` when nothing matched) and `known_bug_hits`, an object of every configured rule name to its match count, including `0`. Those two keys are omitted when matching is off, including `-no-known-bugs` and replay. `pass` + `fail` + `known_fail` equals `seeds` when the keys are present.

Exit precedence for a live sweep is `130`/`143`, then `2`, then `3`, then `1`, then `4`, then `0`. Code `1` is an unmatched correctness failure, an unmet `sometimes` check, or any inconclusive trial when `-strict-exit` is off. Code `4` is `-strict-exit` with `correctness_fail` = 0 and `inconclusive` ≥ 1. Code `0` is every trial `PASS` or `ClassKnownFail`, with every `sometimes` check met. Replay and shrink exit codes are unchanged: they compare the saved verdict and do not reclassify.

`-no-known-bugs` with `-replay-bundle`, `-shrink-bundle`, or `-self-check` (including the default self-check when no target is set) prints the error on stderr, writes nothing to stdout, and exits `2`.

`-junit-xml` renders `ClassKnownFail` as `<skipped message="known bug: <name> (<issue>)"/>` inside the testcase, with no `<failure>` and no `<error>`. The `<testsuite>` and `<testsuites>` `skipped` counts include that trial. A replay report does not use `<skipped>` for this; a matched replay of a correctness verdict stays a passing testcase.

`fuss explain` reads `known_bug` and `known_bug_issue` from `bundle.json`. Older bundles omit them. Text prints `known_bug: <name> (<issue>)` in the header (omitting ` (<issue>)` when `known_bug_issue` is empty). Markdown adds `- **Known bug:** <name> (<issue>)` to the metadata bullets (with the same guard). JSON adds the two fields, omitted when empty.

## `topology.crash_fs_io_mode` (additive, v1.1.0)

`topology.crash_fs_io_mode` selects the FUSE I/O mode for `crash_fs` mounts: `"write_through"` (default when omitted; cached reads and `MAP_SHARED` `mmap` with synchronous write-through `FUSE_WRITE` and `CAP_WRITEBACK_CACHE` disabled) or `"direct"` (opt-in v1.0.0 `FOPEN_DIRECT_IO` mode). Any other value, including whitespace-padded values, or setting `crash_fs_io_mode` when `topology.crash_fs` is `false` is a setup error (exit `2`). Existing v1.0.0 scenarios that omit `crash_fs_io_mode` default to `"write_through"` and remain valid unchanged.

## `check.kind: invariants` (additive)

`check.kind: invariants` runs an external checker command after post-fault recovery and evaluates structured JSONL invariant records from its stdout:

```yaml
check:
  kind: invariants
  command: ["./scripts/check-invariants.sh"]
  timeout: 60s
  env:
    CHECK_EXTRA: "1"
```

- **Validation (exit `2`):** `check.kind` accepts `""` or `"invariants"`. `kind: invariants` requires a non-empty `command` (argv list or `{command: [...]}` without `as`/`contains`), optional positive `timeout` (default `60s`), and optional `env` map. It cannot be combined with `for_each`, `http`, `miss_verdict`, `file_count`, `record_count`, `rules`, `porcupine`, `set`, or `eventually_available`.
- **Read-only environment variables:** Before running the command, Fuss writes `nemesis_events.json` into the trial directory and exports `FUSS_TRIAL_DIR`, `FUSS_DATA_DIR`, `FUSS_FAULT_EVENTS_PATH`, `FUSS_NODE_URLS`, `FUSS_SEED`, and `FUSS_IS_CONTROL` (`"1"` for control trials, `"0"` otherwise).
- **Strict JSONL stdout protocol:** Blank lines are ignored; each non-blank line must be a JSON object with non-empty `name`, `kind` (`"always"` or `"sometimes"`), required boolean `passed`, and optional `detail` (unknown keys and duplicate `name`s are rejected). Non-zero exit, timeout, zero lines, or invalid JSONL classifies as `UNKNOWN` (`ClassInconclusive`, exit `4` under `-strict-exit`).
- **Classification & sweep aggregation:** All `always` passing with exit `0` is `PASS` (subject to workload ack evidence when a workload driver ran). Any `always` with `passed: false` is `FAIL` (`ClassCorrectnessFail`) with `check_reason` set to the first failed invariant's `name` so `known_bugs` (`property` / `reason_regex` / `log_regex`), `-replay-bundle`, and `-auto-shrink` target it cleanly. When multiple `always` invariants fail in the same trial, `known_bugs` classifies the trial as `ClassKnownFail` only when every failed invariant is matched by a rule. An unmatched novel invariant keeps the trial as `ClassCorrectnessFail`. `sometimes` records aggregate across live trials (`min_hits: 1`), surfacing in `-json` `summary.properties`, `UNMET_SOMETIMES`, and `-junit-xml`. Saved bundles include `invariants.json` and `fuss explain` renders failed `always` invariants and unobserved `sometimes` entries.

## `topology.roles` (additive)

`topology.roles` defines heterogeneous multi-role clusters (such as `forge` sidecar + `server` + `agent`) as an alternative to homogeneous `topology.nodes`. Existing `topology.nodes` scenarios, bundles, and exit codes remain unchanged.

- **Schema & validation (exit `2`):** `topology.nodes` and `topology.roles` are mutually exclusive. Each role declares `name` (lowercase identifier `^[a-z][a-z0-9_-]*$`, unique, non-reserved), optional `count` (default `1`, must be `>= 1`), optional `sidecar` (`bool`, default `false`), optional `binary` (path or env-expanded path/command; inherits top-level binary when omitted), optional `data_dir` (default `${dir}/${id}`), optional `ports`, optional `client_via_proxy`, required `start` argv, optional `ready` (mapping or argv shorthand where exit `0` passes), optional `env`, and optional `stop_grace`. At least one non-sidecar role is required. Generated node IDs (`<role>` when `count == 1`, `<role>_<k>` when `count > 1`) must not collide with each other or with any role name, and static port ranges must not overlap across roles.
- **Sidecar lifecycle & exclusions:** Sidecars (`sidecar: true`) start and must pass their `ready` probe before any non-sidecar role launches (a sidecar ready failure aborts startup cleanly), and stop after non-sidecar roles during teardown. Sidecars receive zero peer/client/object-store proxies and no `crash_fs` mounts; `sidecar: true` with `client_via_proxy: true` and peer-link/`isolate_client`/`isolate_object_store`/`power_cut` faults targeting a sidecar are rejected at load time (exit `2`). Sidecars are excluded from `target: random`, `majority`/`all` scopes, `partition_halves`, `${client_addrs}`, and `FUSS_NODE_URLS`.
- **Addressing, logs, and invariants:** Role topologies expose `${id}`, `${role}`, `${addr_<id>}`, `${client_addr_<id>}`, and `${peer_proxy_to_<id>}` (peer proxies are automatically created between non-sidecar roles when two or more cluster nodes exist). Per-node logs are written to `<id>.log` (e.g. `server.log`), scanned by `known_bugs` `log_regex`, copied into bundles, and referenced by `triage.json` and `fuss explain`. `check.kind: invariants` exports `FUSS_ROLE_ADDRS` (`<id>=<addr>,...` in declaration order, including sidecars) alongside `FUSS_NODE_URLS` (cluster roles only).
- **Bundle compatibility:** Saved `bundle.json` records `role_binaries` (map of role name to `sha256:` digest, omitted when `topology.roles` is not used) and optional `role` / `sidecar` fields on `evidence.topology[]`. Older v1.2.0 bundles without `role_binaries` remain valid for `-replay-bundle` and `fuss explain`.

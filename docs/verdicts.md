# Fuss verdicts

Read the `verdict` on each `type: "trial"` JSON line. It describes one seed under the scenario's configured fault and check. YAML rules can also emit scenario-specific verdicts, such as `STRANDED`.

## Verdicts

| Verdict | Meaning |
| --- | --- |
| `PASS` | The configured checks passed for this trial with sufficient evidence. |
| `NONLINEARIZABLE` | Porcupine could find no legal ordering of the recorded operations that respects their real-time order. Inspect `summary.txt` and `porcupine.html` in the failure bundle. |
| `LOST WRITE` | A definitive read-back found an acknowledged value missing or replaced by an unexplained value. For the core `set` check, an indeterminate write that could explain the observed value is allowed. |
| `UNAVAILABLE` | Operations called during the post-recovery quiet window missed an `eventually_available` threshold. `n` requires consecutive successes, and `min_ok` requires a total number of successes. Each positive threshold must pass. The diagnostic reports the longest streak and the total successes. |
| `FAIL` | The scenario check failed without a more specific verdict, or a YAML rule selected `FAIL`. |
| `REPLICA DIVERGENCE` | After `heal_all`, at least two reachable replicas returned different `check.convergence` digests for the full timeout. |
| `CONVERGENCE TIMEOUT` | After `heal_all`, `check.convergence` did not observe `settle_reads` matching snapshots before `timeout`. Default `on_timeout: inconclusive` classifies this as inconclusive. `on_timeout: fail` classifies it as a correctness failure. |
| `ISOLATION VIOLATION` | `check.list_append` found a list-append history that rules out a configured consistency model. The failure bundle records `list_append_history.json` and `list_append.json`. |
| `ISOLATION UNKNOWN` | `check.list_append` could not decide: fewer than `min_ok_txns` successful transactions, or Elle cycle search timed out. |
| `UNKNOWN` | The trial could not establish a result. Common causes include an unverified fault, an inconclusive read-back, and a checker timeout. |

## Bank reasons

Bank trials report their reason in the trial JSON. A bank failure bundle includes `summary.txt` with the violating reads, their balance snapshots, targets, timestamps, and any overlapping nemesis events.

| Verdict | Reason | When it applies |
| --- | --- | --- |
| `FAIL` | `bank_conservation` | A successful `read_all` returned the wrong number of accounts or a total different from `accounts × initial_balance`. |
| `FAIL` | `bank_negative` | A successful `read_all` preserved the total and included an overdraft while `allow_negative` was false. |
| `FAIL` | `bank_agreement` | Successful reads from different targets returned different balances after recovery. |
| `UNKNOWN` | `bank_read_back` | The trial lacked a successful final `read_all` from each target. |

## UNKNOWN reasons

The engine also uses the reason codes below internally. For a command-based check, look in `evidence.check` for captured output under the configured `as` name. For example, [the repkv read-error scenario](../examples/repkv/repkv-read-error.yaml) includes `UNKNOWN reason=read_error` in `evidence.check.out`. Rule checks, unverified one-shot faults, and trials with no acknowledgements can yield `UNKNOWN` without an engine reason code.

| Engine reason | When it applies |
| --- | --- |
| `porcupine_timeout` | Porcupine reached its configured time limit. A saved bundle can still contain `porcupine.html`. |
| `empty_history` | The recorded history contained no `ok` operations for Porcupine to check. `info` operations alone are not a completed history. |
| `read_back` | The `set` check lacked a definitive read-back for at least one acknowledged key. |
| `eventually_available` | The quiet window was inverted. Missing a configured threshold in a valid window yields `UNAVAILABLE`. |
| `no_history` | A check that requires a workload history ran without a recorded history. |
| `nodes_not_ready` | At least one node failed the initial or post-recovery readiness check. |
| `nemesis_not_finished` | The trial reached its check before the nemesis schedule had finished. |
| `process_leftover` | The post-nemesis process audit found a leftover process and downgraded an otherwise passing trial. |
| `invariants_timeout` | A `check.kind: invariants` command exceeded `check.timeout`. |
| `invariants_exec_error` | A `check.kind: invariants` command failed to start or exited non-zero. |
| `invariants_empty` | A `check.kind: invariants` command exited 0 but emitted zero JSONL records. |
| `invariants_invalid_jsonl` | A `check.kind: invariants` command emitted malformed JSONL, unknown fields, missing `passed`, invalid `kind`, or a duplicate `name`. |
| `isolation_violation` | `check.list_append` found an Elle anomaly that rules out a configured model. |
| `min_ok_txns` | `check.list_append` completed fewer than `min_ok_txns` successful transactions. |
| `cycle_search_timeout` | Elle cycle search timed out before `check.list_append` could accept or reject the configured models. |

## Verdict precedence

When declared properties disagree, Fuss selects the highest-ranked failing verdict.

`NONLINEARIZABLE` > `LOST WRITE` > `FAIL` / `REPLICA DIVERGENCE` / `ISOLATION VIOLATION` > `UNAVAILABLE` > `UNKNOWN` / `CONVERGENCE TIMEOUT` / `ISOLATION UNKNOWN`

A property verdict at `FAIL` or above overrides a base `UNAVAILABLE` or `UNKNOWN`, including `nodes_not_ready`. Any other non-`PASS` base verdict stays. A YAML rule list uses the first matching rule.

## UNMET_SOMETIMES

`UNMET_SOMETIMES` means a `properties.sometimes` condition (or a `"kind": "sometimes"` record emitted by `check.kind: invariants`) hit fewer than `min_hits` times across the run. The default is one hit. For example, a run can pass every safety check and still exit 1 because no fault landed during an in-flight operation.

Fuss reports the unmet condition on stderr and leaves the individual trial verdicts intact. With `-json`, the summary's `properties` array reports `hits`, `min_hits`, `total_trials`, and `passed`. During calibration with `-kill=false`, an unmet `fault_during_inflight` or `fault_action_fired` assertion is marked `"skipped": "calibration"`.

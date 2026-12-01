# Fuss verdicts

Read the `verdict` on each `type: "trial"` JSON line. It describes one seed under the scenario's configured fault and check. YAML rules can also emit scenario-specific verdicts, such as `STRANDED`.

## Verdicts

| Verdict | Meaning |
| --- | --- |
| `PASS` | The configured checks passed for this trial with sufficient evidence. |
| `NONLINEARIZABLE` | Porcupine could find no legal ordering of the recorded operations that respects their real-time order. Inspect `summary.txt` and `porcupine.html` in the failure bundle. |
| `LOST WRITE` | A definitive read-back found an acknowledged value missing or replaced by an unexplained value. For the core `set` check, an indeterminate write that could explain the observed value is allowed. |
| `UNAVAILABLE` | The `eventually_available` check saw fewer than the required consecutive successful operations during the post-recovery quiet window. |
| `FAIL` | The scenario check failed without a more specific verdict, or a YAML rule selected `FAIL`. |
| `UNKNOWN` | The trial could not establish a result. Common causes include an unverified fault, an inconclusive read-back, and a checker timeout. |

## UNKNOWN reasons

The engine uses the exact reason codes below. The current CLI's `-json` trial records omit the engine's top-level `reason` field. For a command-based check, look in `evidence.check` for captured output under the configured `as` name. For example, [the repkv read-error scenario](../examples/repkv/repkv-read-error.yaml) includes `UNKNOWN reason=read_error` in `evidence.check.out`. Rule checks, unverified one-shot faults, and trials with no acknowledgements can yield `UNKNOWN` without an engine reason code.

| Engine reason | When it applies |
| --- | --- |
| `porcupine_timeout` | Porcupine reached its configured time limit. A saved bundle can still contain `porcupine.html`. |
| `empty_history` | The recorded history contained no `ok` or `info` operations for Porcupine to check. |
| `read_back` | The `set` check lacked a definitive read-back for at least one acknowledged key. |
| `eventually_available` | The quiet window was inverted. A valid window with too few consecutive successful operations yields `UNAVAILABLE`. |
| `no_history` | A check that requires a workload history ran without a recorded history. |
| `nodes_not_ready` | At least one node failed the initial or post-recovery readiness check. |
| `nemesis_not_finished` | The trial reached its check before the nemesis schedule had finished. |
| `process_leftover` | The post-nemesis process audit found a leftover process and downgraded an otherwise passing trial. |

## Verdict precedence

When declared properties disagree, Fuss selects the highest-ranked failing verdict.

`NONLINEARIZABLE` > `LOST WRITE` > `UNAVAILABLE` > `FAIL` > `UNKNOWN`

A non-`PASS` result from the base scenario check takes precedence over the declared properties. A YAML rule list uses the first matching rule.

## UNMET_SOMETIMES

`UNMET_SOMETIMES` means a `properties.sometimes` condition hit fewer than `min_hits` times across the run. The default is one hit. For example, a run can pass every safety check and still exit 1 because no fault landed during an in-flight operation.

Fuss reports the unmet condition on stderr and leaves the individual trial verdicts intact. With `-json`, the summary's `properties` array reports `hits`, `min_hits`, `total_trials`, and `passed`. During calibration with `-kill=false`, an unmet `fault_during_inflight` or `fault_action_fired` assertion is marked `"skipped": "calibration"`.

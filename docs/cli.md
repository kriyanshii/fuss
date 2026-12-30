# CLI

The eight flags most trials need are on the [README](../README.md#cli). `fuss -h` prints every flag. Trial exit codes are in [STABILITY.md](../STABILITY.md).

## Flags

| Flag | Default | What it does |
| --- | --- | --- |
| `-target-config` | | Path to a YAML scenario. |
| `-target` | | Target binary. Overrides `binary.default`. |
| `-adapter` | | `fake`. YAML targets use `-target-config`. |
| `-seed` | `1` | First seed. The same seed replays the same run. |
| `-n` | `1` | Number of seeds, starting at `-seed`. |
| `-jobs` | `1` | Concurrent seeds. Ephemeral ports are reserved per trial. |
| `-json` | off | One JSON line per trial, control, and summary. `-replay-bundle -json` also emits replay trust fields: `expected` (`verdict`, `reason`, `label`), `matched`, `total`, `passed`, `diverged`, `outcome`, `label_checked`, `reason_checked`, `min_matches`, and `divergent_trials` when any trial diverged. With `-repeat N` and N>1, those fields sit on the summary object with `repro_hits`, `repro_attempts`, `repro_rate`, and `repro_verdicts`. With `-repeat=1`, they are a separate `type=replay` object after the trial lines. |
| `-strict-exit` | off | Exit `4` when every non-PASS trial is inconclusive. A correctness failure still exits `1`. Rejected with `-replay-bundle` (unless `-repeat` is greater than 1), `-shrink-bundle`, or `-self-check` (exit `2`). |
| `-no-known-bugs` | off | Do not match `known_bugs`. A trial that would have been a known failure stays a correctness failure. Rejected with `-replay-bundle`, `-shrink-bundle`, or `-self-check` (exit `2`). |
| `-junit-xml` | | JUnit XML for GitHub Actions, GitLab, or Jenkins. Stdout and `-json` stay the same. The file is still written when fuss exits 1 or 4. |
| `-step-summary` | | Append a Markdown run summary to this path. Empty is a no-op. `-` writes to stderr. Stdout and `-json` stay the same. A write error is logged and does not change the exit code. |
| `-regressions` | | Run a pinned-seed regressions manifest after verifying `lock_files` SHA-256. May be combined only with `-json`, `-step-summary`, and `-strict-exit`. Any other explicit flag, including `-version`, exits `2`. |
| `-self-check` | on | With no target, run the zombie and stranded controls. |
| `-save-bundle` | | Record one seed. `-n` must be 1. |
| `-save-failed-bundle` | | Each non-PASS seed under `<dir>/seed-<seed>/`. |
| `-replay-bundle` | | Replay a saved bundle. Compares `(verdict, reason, label)` when the bundle recorded a label. An empty saved `check_reason` skips the reason check and sets `reason_checked` to false. Default exit 0 means `REPRODUCED` or `INTERMITTENT`. |
| `-repeat` | `1` | Attempts for `-replay-bundle`. Values below 1 exit `2`. Visited `-repeat` is accepted only with `-replay-bundle` or `-shrink-bundle`. A live sweep, `-regressions`, `-self-check`, `-version`, or any other mode exits `2` with empty stdout. `-repeat=1` and `-repeat=N` use the same tuple match. Default exit `0` is `REPRODUCED` or `INTERMITTENT`. Exit `1` is `NOT_REPRODUCED` or `REPLAY DIVERGED`. |
| `-replay-min-matches` | `0` | Minimum matching `-replay-bundle` attempts. `0` keeps the default: `REPRODUCED` and `INTERMITTENT` exit `0`. `N` (`1 <= N <= -repeat`) exits `0` only when `matched >= N` and `diverged == 0`. Values below 0 or above `-repeat` exit `2`. Visited `-replay-min-matches` is accepted only with `-replay-bundle`. CI examples: `-repeat 10 -replay-min-matches 10` or `-replay-min-matches 5`. |
| `-shrink-bundle` | | Delta-debug the nemesis schedule. Default output is `<dir>-shrunk`. |
| `-shrink-out` | | Directory for `-shrink-bundle` output. |
| `-shrink-attempts` | `3` | Replays of each candidate for `-shrink-bundle` and `-auto-shrink`. A candidate is kept only when every attempt matches `(verdict, reason, label)`, unless `-shrink-min-matches` lowers that bar. |
| `-shrink-min-matches` | `0` | Minimum matching candidate attempts. `0` requires every attempt. Values below 0 or above `-shrink-attempts` exit `2`. A divergent non-`PASS` signature still rejects the candidate. |
| `-auto-shrink` | off | Shrink the first correctness failure in seed order. |
| `-export-edn` | | Write `history.edn` for one seed (`-n` must be 1). |

`fuss shrink <bundle-dir>` is the same shrink with `-attempts` (default `3`), `-out`, `-repeat`, and `-min-matches` (default `0`, meaning every attempt). `-repeat` defaults to `-attempts` and must be at least 1. Each candidate must match the saved `(verdict, reason, label)` on the required attempts; a divergent non-`PASS` trial rejects it immediately. The shrunk `bundle.json` records `repro_matches` and `repro_attempts`. After the minimal schedule is found, shrink replays it `-repeat` times, writes `repro_hits`, `repro_attempts`, and `repro_rate` into the shrunk bundle's `triage.json`, and prints `reproduced k/N`. Exit `0` writes the shrunk bundle, `1` means the baseline verdict did not reproduce or the final `-repeat` verification pass got `0/N` (the shrunk `triage.json` still records `0/N`), and `2` is a setup error. `SIGINT`/`SIGTERM` exit `130`/`143` after cleanup.

`fuss init` writes a starter scenario. The default template is `kv` (one node). `--template raft` is a 3-node cluster with `all_nodes_ready: true`. `--from-compose <path>` scaffolds from a Compose file; optional `--service` picks a service or replica prefix. `--template` cannot be combined with `--from-compose`. `--binary` fills `topology.start` (default `./my-server`). With no `-o` / `--out`, the YAML goes to stdout, so `fuss init --binary ./my-server > my.yaml` works. `-o` / `--out` writes that file and exits `2` if it already exists, unless `--force` is set. Unknown templates and flags exit `2`. `-h` / `--help` exits `0`.

`fuss explain <bundle-dir>` reads a saved bundle and prints what broke, a short timeline, up to three log clues, and `fuss -replay-bundle <bundle-dir>`. `--format` is `text` (default), `md`, or `json`. `--max-ops` (default `4`, minimum `1`) is how many acknowledged writes before the failing operation are shown. `--no-logs` skips log clues. Exit `0` means the bundle was read, including when its verdict is not `PASS`. Exit `2` means the flags, the bundle directory, or the bundle files could not be loaded. `-h` / `--help` exits `0`.

`fuss faults --config <yaml>` reports which registered faults a scenario can run. `fuss matrix [dir]` reports per-repo coverage under `examples` by default. Both accept `--md` or `--json`. Details are in [cli-and-faults.md](cli-and-faults.md).

Add `-json` for one JSON line per trial, control and summary (seed, mode, where the fault landed, verdict, evidence, trial dir) instead of the human output. When `check.list_append.endpoint` is set, the trial object also has `list_append` (`valid`, `unknown`, `models`, `not_models`, `anomalies`, `stats`, `proof`). `evidence.acks` still counts successful operations, including `200 OK` list-append transactions. With `-replay-bundle -repeat N` and N>1, `-json` emits optional control lines plus one summary object containing the `repro_*` fields, and no per-attempt trial lines. Without `-json`, the output is unchanged.

`-strict-exit` is off by default. Without it, any trial that is not `PASS` and did not match `known_bugs` exits `1`. With it, an unmatched confirmed bug exits `1` and an inconclusive-only run exits `4`. A correctness failure wins: seed 3 `NONLINEARIZABLE` plus seed 7 `UNAVAILABLE` exits `1`. Signals (`130` / `143`), setup errors (`2`), and a broken control (`-control` or a scenario pre-seed control, exit `3`) are unchanged. Combining `-strict-exit` with `-replay-bundle` (unless `-repeat` is greater than 1), `-shrink-bundle`, or `-self-check` exits `2`. With `-replay-bundle -repeat N` and N>1, `-strict-exit` exits `4` when no attempt matched and every attempt was inconclusive. An unmet `sometimes` check still exits `1`.

The summary line always includes `correctness_fail` and `inconclusive` next to the existing fields. With no `known_bugs` entries, or with `-no-known-bugs`, `fail` is still every non-`PASS` trial. When matching is on, `fail` is the unmatched trials only (`correctness_fail` + `inconclusive`).

## Known bugs

`known_bugs` in the scenario names a failure that already has an upstream issue. The schema, the anti-masking rule, and the exit precedence are in [STABILITY.md](../STABILITY.md). A short field list is in [CONFIG.md](../skills/fuss/CONFIG.md).

`-no-known-bugs` turns matching off for a live sweep so a fix can be checked without editing the YAML. Combining it with `-replay-bundle`, `-shrink-bundle`, or `-self-check` exits `2`. Matching runs only after a trial is already a correctness failure. An inconclusive trial stays inconclusive. A match exits with the other trials: all passes and known failures exit `0`; a known failure plus an inconclusive trial exits `4` with `-strict-exit` and `1` without it; a known failure plus a new correctness failure exits `1` in both modes.

The summary then adds `known_fail` (an integer, `0` when nothing matched) and `known_bug_hits` (every configured rule name and how many trials it matched, including `0`). Both keys are omitted when matching is off. A matched trial line adds `known_bug` and `known_bug_issue`. The saved bundle records the same two keys. `-auto-shrink` does not shrink a matched trial.

`-junit-xml` writes that trial as `<skipped message="known bug: <name> (<issue>)"/>` and counts it in `skipped` on `<testsuite>` and `<testsuites>`. It does not also write `<failure>` or `<error>`. `fuss explain` prints the name and issue from `bundle.json` in text, Markdown, and JSON. A bundle saved before this field simply has no banner.

```json
{"acks":2,"correctness_fail":1,"fail":2,"inconclusive":1,"mode":"demo","pass":1,"seeds":3,"type":"summary"}
```

Without `-target`, a YAML scenario uses `binary.default` or `binary.extra` and stops with an error if that binary is not found. It prints the binary it resolved to stderr at startup (`fuss: <target> = … (from …)`), so a run never silently uses the wrong one. With no `-target-config` and no `-adapter`, `-self-check` (the default) runs the zombie and stranded controls on the built-in fake adapter and does not look up a target binary.

```bash
# Run 5 seeded trials in parallel, save failing bundles, and auto-shrink the first correctness failure
./fuss -target-config examples/hraftd/hraftd.yaml -n 5 -seed 1 -jobs 4 -auto-shrink -save-failed-bundle ./runs/hraftd

# Inspect any failing seed's Porcupine timeline
open ./runs/hraftd/seed-1/porcupine.html

# Replay a saved or minimized bundle.
# Exit 0 means the replay matched the saved verdict. A fix that now
# returns PASS against a saved NONLINEARIZABLE bundle exits 1:
# "verdict PASS (), bundle NONLINEARIZABLE".
./fuss -replay-bundle ./runs/hraftd/seed-1

# Plain-English breakdown of that same bundle.
./fuss explain ./runs/hraftd/seed-1
./fuss explain --format md ./runs/hraftd/seed-1

# Shrink a failure bundle to the smallest nemesis schedule that still fails.
# The source bundle is left unchanged. Output defaults to <bundle-dir>-shrunk.
# fuss shrink -attempts defaults to 3. -attempts=1 is one replay per candidate.
# Exit 0 writes the shrunk bundle, 1 means the baseline verdict did not reproduce,
# 2 is a setup error (-attempts less than 1, or the bundle cannot be loaded).
# SIGINT/SIGTERM exit 130/143 after cleanup (same as live multi-seed runs).
# -shrink-attempts is the top-level flag for -shrink-bundle and -auto-shrink.
./fuss shrink ./runs/hraftd/seed-1
./fuss shrink ./runs/hraftd/seed-1 -attempts=1 -out ./runs/hraftd/seed-1-min
./fuss -shrink-bundle ./runs/hraftd/seed-1 -shrink-attempts=1
```

```bash
./fuss -target-config yours.yaml -n 10 -seed 1 -json -junit-xml junit.xml
```

```bash
go build -o fuss .

# Test the fake adapter (no external binary needed)
./fuss -adapter=fake -n=5

# Harness controls (zombie and stranded) with no target binary
./fuss -self-check

# Run tests
go test ./...
```

To run the loop through an agent, see `skills/fuss/SKILL.md` and `skills/fuss/INSTALL.md` (Claude Code: `/fuss <target and what to test>`).

---
name: fuss
description: Crash-test an unmodified program against a promise in its own docs, using Fuss. Use when asked to find, check or reproduce a durability, recovery or crash-safety bug with seeded fault injection. Verdicts come only from Fuss, never from you.
---

# Fuss: seeded crash testing, as a loop

You help a person test whether a program keeps a promise written in its docs
when it is attacked from outside, for example killed at a bad moment. Fuss
injects the fault from a seed, judges the result, and replays it. Your job is
to run that loop carefully and report what Fuss's logs show. You never decide
whether the target passed or failed.

The full method is in `RULEBOOK.md` at the repo root. This file is the loop.
The YAML field reference is `skills/fuss/CONFIG.md`.

## Hard rules

These hold at every step. If a step would break one, stop and tell the person.

1. **Never modify the target's binary.** Do not patch, rebuild or wrap it to
   change its behaviour.
2. **Never write into the target's state directory.** Fuss gives every trial
   its own fresh temp home. Reading the target's files is allowed, but each
   place it is done must be listed in the README's limits.
3. **Change the target's settings only through options its docs describe.**
   Any exception must be written in the README first, with what it breaks and
   why.
4. **Verdicts come only from Fuss's `-json` verdict field.** Quote that
   field. Never turn your own reading of logs, code or output into a
   verdict, and never "correct" a verdict Fuss printed.
5. **People decide two things:** which promise to test, and whether a check
   is approved. You may suggest both. You may not choose for them.

## Before you start

- Build Fuss with `go build -o fuss .`.
- A new target is a YAML file, `<name>.yaml`. Scaffold it with
  `./fuss init --template kv|raft --binary /path/to/binary -o <name>.yaml`,
  or copy the closest file in Examples by shape, then refine it against
  `skills/fuss/CONFIG.md`. Run it with `./fuss -target-config <name>.yaml -json`.
- Pass the target's binary with `-target=/path/to/binary` when `binary.default`
  and `binary.extra` will not find it. Fuss prints the binary it resolved to
  stderr; check it is the one you meant.
- `dagu` and `rqlite` are YAML scenarios under `examples/dagu/` and
  `examples/rqlite/`. There is no built-in Go adapter for either.

## Examples by shape

Copy the closest file. Read that folder's README before changing flags.

| Shape | Copy |
| --- | --- |
| Single-node `power_cut` | `examples/icefiredb/icefiredb-p1-single.yaml` (`nodes: 1`). `examples/t4/t4-power-cut.yaml` is `power_cut` with `scope: single` on a 3-node cluster. |
| 3-node Raft, partitions and kills | `examples/rqlite/rqlite-partition.yaml`, `examples/oxia/oxia-leader-isolate.yaml`, `examples/liftbridge/liftbridge-partition.yaml`. |
| Admin faults: `run_command` or standby reads | `examples/openbao/openbao-snapshot-restore-rejoin.yaml` (`run_command`). `examples/openbao/openbao-standby-stale-read.yaml` (standby reads). |
| Planted-bug control | `examples/repkv/repkv-bug.yaml`. |

## The loop

### 1. Mine promises

Read the target's docs, comments, and code and quote candidate promises
yourself. Each quote is the exact text plus `file:line`. This path needs no
API key and no Python. Show the person the list. Do not rank or filter it
unless asked, and never pick a promise yourself.

A good promise uses absolute words ("must", "always", "never", "is not rolled
back") and names a fault ("fails", "crashes", "is killed"). If it leans on a
phrase the docs do not define, write down how it is being read.

**The person picks one promise.**

Optional deeper pass: `promise-miner/mine_promises.py` (stdlib only). It calls
an AI model, so show the person the files it will read and their total size,
and wait for their OK before running it. From `promise-miner/`, set
`ANTHROPIC_API_KEY`, then `python3 mine_promises.py --dry-run` (no API calls).
The script's default `--model` is `claude-opus-5-5`. Leave that default unless
the person names a different id. Do not invent a model id. For a target that
is not Dagu, pass `--specs` (the docs directory), `--target` (the program's
name), and `--all-md` (without it, the script only reads Dagu's `NNN-*.md`
and `IMPLEMENTATION.md`). It writes `promises.<model>.jsonl` and
`promises.<model>.md`. Re-running skips specs already in that jsonl.

### 2. Draft the YAML config

Scaffold `<name>.yaml` before writing it by hand:

```
./fuss init --template kv --binary /path/to/binary -o <name>.yaml
```

`--template raft` is the 3-node starter. Or copy the closest file in Examples
by shape. Then refine the file against `skills/fuss/CONFIG.md`. Map the
promise the person picked onto these parts:

- **workload**: what gets acknowledged, and the line recorded outside the
  target when that acknowledgement arrives.
- **kill**: where the fault lands. `at: delay` is a seeded wait. `at: file`
  waits for a line the target writes. On a cluster of at least 3 replicas,
  `kill_node` may set `corrupt.mode` (`bitflip` or `truncate`) and
  `corrupt.glob`. `graceful_stop` sends `SIGTERM`, waits `grace_timeout`
  (default `2s`), escalates to `SIGKILL` if needed, and restarts. Use it
  for shutdown flushes; use `kill_node` for an immediate crash and
  `power_cut` for crashfs power loss. Linux `disk_error` needs `topology.crash_fs: true`,
  `error` (`enospc` or `eio`), `ops`, and `duration`.
- **topology**: either homogeneous `topology.nodes` or heterogeneous
  `topology.roles` (named roles with per-role `binary`, `ports`, `start`,
  `ready`, `env`, and optional `sidecar: true` helpers that start before and
  stop after cluster roles with zero proxies). Nemesis actions can target role
  names or node IDs (`target: server`, `cut_link` `from: agent` `to: server`).
- **restart**: how the target comes back so the check can read it.
- **check**: what is read back from outside the target (its own output, a
  documented command or API, or the record Fuss writes outside it).
  `miss_verdict` names the broken promise. A rules check names that promise
  with `rules[].verdict` instead. For custom domain invariants (such as
  workflow/queue durability), use `check.kind: invariants` with a command that
  prints JSONL `always` / `sometimes` records. `check.verify_acks: true`
  re-reads every acknowledged KV write. `pipe_op` cannot use `verify_acks`;
  a `check.convergence` probe reads acknowledged ops from `FUSS_HISTORY_PATH`.
  Cap overlapping ops on one key with `workload.max_in_flight_per_key`.
- **controls**: a planted record the check must catch. `expect_verdict` is
  the verdict that planted case must produce. A check is trusted only after
  this catches a broken state.

Show the YAML to the person and wait for them to approve it before running.
That approval is the check approval in hard rule 5.

### 3. Write a blind prediction

Before running anything, write a prediction to `notes/<target>-<topic>-prediction.md`:

- what you expect and why,
- what result would prove the prediction wrong.

Write it before the run and do not edit it afterwards. If the person also
wants to guess, add theirs under its own heading before showing any results.

### 4. Run and replay

Run Fuss on the approved file with `-target-config <file> -json` and read its
lines. Each line is one JSON object with a `type`:

- `control`: `name`, `ok`. If any control has `"ok": false`, stop. Fuss did
  not run seeds and nothing it says is trustworthy until the control is fixed.
- `trial`: `seed`, `mode`, `label` (where the fault landed), `verdict`,
  `dir` (kept unless PASS), `evidence`.
- `summary`: totals for the run.

Exit codes: 0 all PASS, 1 some trial not PASS, 2 setup broken (the config or
the environment, not the target), 3 a control is broken.

Replay one seed with `-replay-bundle -repeat 10`. Compare the saved
`(verdict, reason, label)` tuple. Then:

- **Tier 1 — Deterministic (`10/10`).** All 10 trials match the original
  tuple, with 0 `REPLAY DIVERGED` trials. A written promise broken is a bug.
- **Tier 2 — Timing-sensitive (`5/10` to `9/10`).** At least 5 trials match,
  every miss is a clean `PASS`, and there are 0 `REPLAY DIVERGED` trials.
  Label the finding timing-sensitive and quote the exact `M/10` ratio.
- **Rejected / unconfirmed.** Fewer than 5 matches, or any `REPLAY DIVERGED`
  outcome. Suggest a better trigger (for example a kill tied to an event the
  target writes, `kill: at: file`, see `CONFIG.md`), but do not report a bug.
- **Clean replay, no promise broken:** not a bug, however odd it looks.

Default `-replay-bundle` keeps `STABILITY.md`: `REPRODUCED` and `INTERMITTENT`
exit `0`. CI that wants a strict bar can pass `-repeat 10 -replay-min-matches 10`
or `-replay-min-matches 5`.

Whether a finding holds across *different* faults is a separate claim. Make it
with a separate run, such as a sweep of many seeds (`-seed=1 -n=20`).

Compare the results with your prediction and say plainly if it was wrong.

### 5. Report

- On a non-PASS trial, if a bundle was saved, run `./fuss explain <bundle-dir>`
  (or `./fuss explain --format md <bundle-dir>`) before you open the target's
  source. `--format` is `text` (default), `md`, or `json`. Take the timeline,
  which fault was active, and the log clues from that output. Exit 0 means
  the bundle was read, including when the verdict is not PASS. Exit 2 means
  the bundle did not load. That exit code is not a verdict. The verdict is
  still the `-json` `verdict` field. Explain does not replace it. To shorten
  that bundle's nemesis schedule, run `fuss shrink <bundle-dir>`. To sweep
  templates, shrink the first failure, and replay it, run
  `fuss explore <scenario.yaml>`. `fuss faults --config <scenario.yaml>`
  lists which registered faults that scenario can run, and
  `fuss matrix examples` shows per-repo coverage. Explore templates include `disk_error_enospc`
  when crashfs and 3+ replicas are present, and `kill_corrupt_bitflip` /
  `kill_corrupt_truncate` when `--corrupt-glob` is set. Field names are in
  `skills/fuss/CONFIG.md`.
- Make only claims a log shows. Every number must point to a Fuss JSON line
  or a count the person can rerun (for example a `grep -c` over the log).
  Count from the log; do not round or remember.
- Label anything you learned from reading the target's code as **reading**,
  not as a result.
- Keep claims as narrow as the evidence: the machine, the OS, the times
  actually waited.
- Give a plain reproducer that needs only the target and a shell, no Fuss. It
  must refuse to report a failure it did not produce (print MISSED and exit
  non-zero), like `scripts/strand_repro.sh`.
- Do not file issues or push anything. The person publishes.

## Config won't run

- **Exit 2.** The config or the environment is wrong: the YAML did not load,
  `-target-config` was combined with `-adapter`, the binary was not found, the
  process did not start, or a file kill timed out. Fix the YAML and tell the
  person what you changed. This is not a verdict on the target.
- **Exit 3.** A control did not catch its planted case (`"ok": false`). The
  check is not trusted. Stop and show the person the control line. Do not run
  seeds and do not report a bug.

## Worked example

IceFireDB `55ef6acf`, `README.md:245-246`: "an acknowledged write survives a
power loss or process crash on that node." The harness is
`examples/icefiredb/icefiredb-p1-single.yaml` (one process, `power_cut`,
default fsync, `--nosync` omitted). The three-node correlated cut is
`examples/icefiredb/icefiredb-powercut-all.yaml`.

Fuss printed `NONLINEARIZABLE` with `dropped_dir_ops=9`. Unsynced directory
entries on Raft storage init rolled the store back to `index=0 servers=[]`.
That is [IceFireDB#1082](https://github.com/IceFireDB/IceFireDB/issues/1082).

The fix is merged [PR #1083](https://github.com/IceFireDB/IceFireDB/pull/1083)
(`fb09fa23`). After it, `-replay-bundle` of the failure bundle was 10/10
`PASS`, a fresh single-node run was 5/5 `PASS` (`1,384` acks), and the
three-node power cut was 5/5 `PASS` (`510` acks). Those counts are in
`docs/benchmarks.md`. The verdict in each of those runs is the `-json`
`verdict` field.

`examples/toykv` is the five-minute YAML example. `toykv.yaml` is the config
the annotated example in `CONFIG.md` copies. `toykv-fsync.yaml` is that file
with `-fsync` added to `args`. Build and the two runs are in the repo README
and in `examples/toykv/README.md`.

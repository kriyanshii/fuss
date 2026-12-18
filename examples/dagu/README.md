# Dagu (optional)

This case study is optional. The main quickstart uses the fake adapter and
does not need Dagu.

Dagu human-task controls still live in the core and are moving behind the
adapter.

Finding: [dagu#3246](https://github.com/dagucloud/dagu/issues/3246).

Dagu was the first target. `notes/` holds a full run of the skill loop on
Dagu's human-task completion: the blind predictions (`piece5-prediction.md`,
`repro-prediction.md`) and the issue draft (`issue-stranded-queued.md`).
`RULEBOOK.md` sections 7 and 8 walk through it, including where it fell
short of the rules.

## Install

- [Dagu 2.21.0](https://github.com/dagucloud/dagu/releases/tag/v2.21.0)

## Reproduce

YAML fixture (preferred). Needs a Dagu binary on `PATH` (or `./dagu`):

```bash
./fuss -target-config=examples/dagu/human.yaml -seed=1 -n=10 -json
```

`complete-again` waits 35s past Dagu's stale lock window, then retries.
Queue items are counted by nested `dagRun.id`, not the filename.

The built-in `-dag` and `-adapter=dagu` paths have been removed. Run the YAML fixture above. `-self-check` with no target uses the fake adapter and does not need `dagu` on `PATH`.

## Power-cut durability (`crashfs`, Linux `/dev/fuse`)

These scenarios run `dagu start-all` with `DAGU_HOME` mounted on `crashfs` (`write_through`), enqueue runs via `POST /api/v1/dags/probe/enqueue`, inject `power_cut` faults (dropping un-`fsync`ed data and directory entries), and verify post-recovery invariants (`dagu status --format json`, corrupt `status.jsonl`, duplicate step execution, and stuck runs):

- `examples/dagu/dagu-powercut-warm.yaml` — warm steady-state scenario (runs one warmup DAG and recursively `fsync`s every baseline file and directory in `DAGU_HOME` before faults begin).
- `examples/dagu/dagu-powercut.yaml` — cold-boot scenario (fresh `DAGU_HOME` without pre-syncing baseline directories).

Reproduce with a Linux `dagu` binary (for example built from `dagucloud/dagu` `v2.30.1` and placed at `./dagu` in the repo root) using the published `fuss` container:

```bash
docker run --rm --device /dev/fuse --cap-add SYS_ADMIN \
  -v "$PWD:/work" -w /work \
  ghcr.io/kriyanshii/fuss:v1.2.0 \
  -target-config examples/dagu/dagu-powercut-warm.yaml \
  -target /work/dagu -seed 1 -n 3
```

Swap `dagu-powercut-warm.yaml` for `dagu-powercut.yaml` to run the cold-boot variant.

## Limits

### Reading Dagu's files

Spec 031 puts "the persistence format and run-store file layout" outside the
spec (`specs/031-human-task.md:443-444`). Fuss reads those files anyway in
these places. It only reads them; it never writes into `DAGU_HOME`.

| What | Read for | File |
|---|---|---|
| `status.jsonl` (run status) | when the YAML scenario decides the kill landed in Queued | `examples/dagu/human.yaml` |
| `data/queue/*/item_*_<run-id>.json` | the human-task labels, and the STRANDED verdict ("no queue item") | `examples/dagu/human.yaml` |

For `-kill-at=queued`, the status file only decides *when* to kill. Labels and
verdicts never use it. It also costs a read every millisecond while
`complete` runs, so Fuss's polling may shift Dagu's timing.

The STRANDED verdict does rely on the queue directory layout. That layout was
seen by hand, not read from a spec. Before any seed runs, the queue control
checks that an unkilled `complete` leaves exactly one item that Fuss can see.
If Fuss counts zero there, nothing runs.

Every other verdict comes from the outside record (`start after <run-id>`
lines) and `dagu status`.

If Dagu changes either layout, `-kill-at=queued` stops with an error (no
status file for a Waiting run), or the queue control fails. A changed status
encoding could instead mean Queued is never seen; those trials print
`queued-seen=never`.

### Undocumented env vars in the older modes (an exception)

Fuss's rule is to change Dagu's settings only through documented `DAGU_*`
env vars. The removed Go adapter set
`DAGU_PROC_HEARTBEAT_INTERVAL=1s` and `DAGU_PROC_STALE_THRESHOLD=5s`.
The YAML scenario does not.

Why: Dagu marks a dead run Failed only after its heartbeat is older than the
stale threshold, 90s by default. Lowering it makes rule 3 testable in seconds.
The settings themselves are documented as config-file keys
(`proc.heartbeat_interval`, `proc.stale_threshold` in Dagu's config schema),
but their env var form appears only in Dagu's code, not its README. This is
left as a documented exception rather than changed, because changing those
modes risks byte-for-byte replay of old `-dag=one` seeds.

The human-task finding does not use them. `-dag=human` runs every Dagu
command with only `DAGU_HOME` and `DAGU_AUTH_MODE=none` added to the inherited
environment, and it exits before the zombie control. The issue's shell
reproducer sets the same two. Both inherit the shell's environment, so a
`DAGU_PROC_*` already exported there would pass through. Check with
`env | grep DAGU_` before a run.

# CLI, faults, replay, and CI

The landing-page commands are on the [README](../README.md). The existing flag page is [cli.md](cli.md). `fuss -h` prints every flag. Trial exit codes are in [STABILITY.md](../STABILITY.md). YAML fields are in [skills/fuss/CONFIG.md](../skills/fuss/CONFIG.md).

## Flags

| Flag | Default | What it does |
| --- | --- | --- |
| `-target-config` | | Path to a YAML scenario. |
| `-target` | | Target binary. Overrides `binary.default`. |
| `-adapter` | | `fake`. YAML targets use `-target-config`. |
| `-seed` | `1` | First seed. The same seed replays the same run. |
| `-n` | `1` | Number of seeds, starting at `-seed`. |
| `-jobs` | `1` | Concurrent seeds. Ephemeral ports are reserved per trial. |
| `-json` | off | One JSON line per trial, control, and summary. `-replay-bundle -json` also emits `expected`, `matched`, `total`, `passed`, `diverged`, `outcome`, `label_checked`, `reason_checked`, and `min_matches`. With `-repeat N` and N>1, those fields sit on the summary with `repro_hits`, `repro_attempts`, `repro_rate`, and `repro_verdicts`. |
| `-strict-exit` | off | Exit `4` when every non-PASS trial is inconclusive. A correctness failure still exits `1`. Rejected with `-replay-bundle` (unless `-repeat` is greater than 1), `-shrink-bundle`, or `-self-check` (exit `2`). |
| `-save-bundle` | | Record one seed. `-n` must be 1. |
| `-save-failed-bundle` | | Each non-PASS seed under `<dir>/seed-<seed>/`. |
| `-replay-bundle` | | Replay a saved bundle. Default exit 0 means `REPRODUCED` or `INTERMITTENT` against the saved `(verdict, reason, label)`. An empty saved `check_reason` skips the reason check (`reason_checked: false`). |
| `-repeat` | `1` | Attempts for `-replay-bundle`. Values below 1 exit `2`. `-repeat=1` and `-repeat=N` use the same tuple match and `REPLAY DIVERGED` report. |
| `-replay-min-matches` | `0` | Minimum matching replay attempts. `0` keeps the default `INTERMITTENT` exit `0`. `N` exits `0` only when `matched >= N` and `diverged == 0`. Values below 0 or above `-repeat` exit `2`. CI: `-repeat 10 -replay-min-matches 10` or `5`. |
| `-shrink-min-matches` | `0` | Minimum matching candidate attempts for `-shrink-bundle` and `-auto-shrink`. `0` requires every attempt. `fuss shrink` uses `-min-matches`. |
| `-shrink-bundle` | | Delta-debug the nemesis schedule. Default output is `<dir>-shrunk`. |
| `-shrink-out` | | Directory for `-shrink-bundle` output. |
| `-auto-shrink` | off | Shrink the first correctness failure in seed order. |
| `-self-check` | on | With no target, run the zombie and stranded controls. |
| `-regressions` | | Run a pinned-seed regressions manifest after verifying `lock_files` SHA-256. |
| `-step-summary` | | Append a Markdown run summary to this path. Empty is a no-op. Stdout and `-json` stay the same. |
| `-junit-xml` | | JUnit XML for GitHub Actions, GitLab, or Jenkins. Stdout and `-json` stay the same. |

The rest of the flag list, including `-no-known-bugs`, `-export-edn`, and shrink flags, is in [cli.md](cli.md).

`fuss explain <bundle-dir>` prints a plain-English breakdown of a saved bundle (what broke, which fault was active, a short timeline, a few log clues, and the replay command). `--format` is `text` (default), `md`, or `json`. Exit 0 means the bundle was read. A failed verdict still exits 0. Exit 2 means the bundle could not be loaded. Read that before the target's source. The verdict stays the `-json` field.

`fuss init` writes a starter scenario. The default template is `kv` (one node). `--template raft` is a 3-node cluster. `--from-compose <path>` scaffolds from `docker-compose.yml` or `compose.yaml`; `--service` selects a service or replica prefix. `--template` and `--from-compose` cannot be combined. `--binary` fills `topology.start` (default `./my-server`, or `./<service>` with `--from-compose`). With no `-o` / `--out`, the YAML goes to stdout.

`fuss faults --config <yaml>` loads one scenario and prints each registered fault as `ready`, `guarded`, or `na`, plus whether the scenario's `nemesis` list already covers it. `--only ready|guarded|na` keeps one status. `--md` and `--json` select Markdown or JSON. Exit `2` means `--config` is missing, `--only` is invalid, `--json` and `--md` were combined, or the YAML did not load.

`fuss matrix [dir]` scans top-level `*.yaml` and `*.yml` scenario files in each `<dir>/<repo>/` folder (default `examples`) and prints one coverage row per repo. Nested directories and YAML files that are not Fuss scenarios are skipped. A cell is `covered` when any scenario in that repo uses the fault; otherwise it is the best applicability across those scenarios (`ready` > `guarded` > `na`). `--repo <name>` keeps one repo. `--missing-only` keeps repos that still have a `ready` uncovered fault. `--md` and `--json` select Markdown or JSON. Exit `2` means the flags are invalid, `--json` and `--md` were combined, or `<dir>` cannot be read.

Without `-target`, a YAML scenario uses `binary.default` or `binary.extra` and stops with an error if that binary is not found. It prints the binary it resolved to stderr at startup (`fuss: <target> = … (from …)`).

## fuss explore

```bash
fuss explore [flags] <scenario.yaml>
```

`fuss explore` loads one YAML scenario, sweeps capability-gated fault templates, shrinks the first violation, and optionally replays it. Template validation runs before live controls. `-h` / `--help` exits `0`. A missing scenario, a bad flag, or an illegal `--templates` value exits `3`.

| Flag | Default | What it does |
| --- | --- | --- |
| `--budget` | `5m` | Wall-clock cap for the search sweep. `0` bounds the sweep solely by `--max-trials`. At least one of `--budget` or `--max-trials` must be positive. |
| `--max-trials` | `20` | Hard upper bound on sweep trials. `0` bounds the sweep solely by `--budget`. |
| `--seed` | `1` | Base seed. Trial `i` uses `seed+i`. |
| `--templates` | `auto` | Comma-separated template filter. Empty or `auto` selects every template legal for the scenario. |
| `--corrupt-glob` | | Relative glob that enables `kill_corrupt_bitflip` and `kill_corrupt_truncate`. |
| `--repeat` | `10` | Replay runs against the shrunk reproducer. `0` skips replay. |
| `--no-shrink` | off | Skip ddmin shrinking and replay the original failing trial. |
| `--keep-passing` | off | Keep passing trial artifact directories. Passing trials are removed by default. |
| `--out` | | Output directory. Empty writes `fuss-explore-YYYYMMDD-HHMMSS`. |
| `--json` | off | Print `<out>/summary.json` to stdout. |

`--templates auto` emits templates in this order when the scenario allows them:

| Template | Emitted when |
| --- | --- |
| `base` | The scenario already has `nemesis.actions`. |
| `kill_node`, `graceful_stop`, `pause_node` | The cluster has at least 1 replica. |
| `power_cut` | `topology.crash_fs: true`. |
| `disk_error_enospc` | `topology.crash_fs: true`. Synthesizes one `disk_error` with `target: random`, `error: enospc`, `ops: [write, fsync]`, `duration: 4s`, and an empty `glob`. |
| `slow_disk` | Opt-in. `topology.crash_fs: true`. Synthesizes one `slow_disk` with `target: random`, `ops: [write, fsync]`, `latency: 50ms`, and `duration: 4s`. |
| `corrupt_read` | `topology.crash_fs: true` and `topology.crash_fs_io_mode: direct`. Synthesizes one `corrupt_read` with `target: random`, `duration: 4s`, `bits: 1`, `probability: 1.0`, and `mode: flip`. |
| `cut_link`, `partition_and_kill` | The cluster has at least 2 replicas. |
| `kill_corrupt_bitflip`, `kill_corrupt_truncate` | At least 3 replicas and a non-empty `--corrupt-glob`. |

An explicit `--templates` name that the cluster cannot run, including `disk_error_enospc` or `slow_disk` without crashfs, or `corrupt_read` without `crash_fs_io_mode: direct`, fails with `explore template "…" is illegal for this cluster` and exits `3` before controls start. `slow_disk` is omitted from `--templates auto`.

The sweep clones the scenario, replaces `nemesis.actions` with the template, and runs trial `i` at seed `seed+i`. Templates rotate until `--max-trials` or `--budget` is hit, or until the first non-`PASS` trial. That trial is moved to `<out>/failing`. Unless `--no-shrink` is set, Fuss shrinks it to `<out>/shrunk`. A shrink error leaves the original failing directory as the replay target and records `shrink_error`. `--repeat` greater than 0 then replays that directory into `<out>/replay`. `--repeat 0` skips replay and still reports a reproducible find.

`<out>/summary.json` records `status` (`clean`, `reproducible`, `flaky`, or `error`), `exit_code`, `trials`, and on a find `winning_template`, `winning_seed`, `verdict`, `failing_dir`, `shrunk_dir`, and `explain_cmd`. `explain_cmd` is `fuss explain` plus the shrunk directory, or the failing directory when shrink did not produce an artifact. Without `--json`, the same fields print as text, including `explain_cmd`.

| Code | When |
| --- | --- |
| 0 | Sweep finished with no violation (`status: clean`). |
| 1 | A violation was found and, when `--repeat` is greater than 0, at least one replay reproduced it (`status: reproducible`). `--repeat 0` also exits `1` after a find. |
| 2 | A violation was found, `--repeat` is greater than 0, and no replay reproduced it (`status: flaky`). |
| 3 | Setup, template, control, or infrastructure error (`status: error`). |
| 130 | `SIGINT` after the sweep context is cancelled. |
| 143 | `SIGTERM` after the same cancellation. |

## Replay and shrink

`-save-failed-bundle <dir>` captures `history.jsonl`, `history.edn`, `nemesis_events.json`, `porcupine.html`, `target.log`, `scenario.yaml`, `bundle.json`, and `triage.json` under `<dir>/seed-<seed>/` for any non-PASS trial, ready for `-replay-bundle` and `fuss explain`. `triage.json` is also written for a failing `-save-bundle` and for shrink output. Its `replay_command` is `fuss -replay-bundle .`, run from that bundle directory. The schema is in `skills/fuss/CONFIG.md`. `-save-bundle` still records one seed, so `-n` must be 1.

The four bundle modes are mutually exclusive. Replay and shrink load the scenario from the bundle and reject `-target-config` and `-adapter`.

```bash
fuss -target-config scenario.yaml -target ./my-server -n 20 -strict-exit -save-failed-bundle /tmp/failed
fuss explain /tmp/failed/seed-1
fuss -replay-bundle /tmp/failed/seed-1 -target ./my-server -repeat 3 -json
fuss shrink /tmp/failed/seed-1
```

Exit 0 on `-replay-bundle` means the replay matched the saved verdict. A fix that now returns `PASS` against a saved failure exits 1.

## Exit codes

| Code | When |
| --- | --- |
| 0 | Every trial is `PASS` and every `sometimes` check met its minimum, or `-replay-bundle` matched the saved verdict. |
| 1 | A trial is not `PASS` and did not match `known_bugs`, a `sometimes` check is unmet, or a replay does not match. |
| 2 | The scenario, flags, bundle, manifest, or environment cannot be loaded. |
| 3 | A control is broken, or `-regressions` found a `lock_files` SHA-256 mismatch. |
| 4 | `-strict-exit` only. At least one inconclusive trial and no correctness failure. |
| 130 | `SIGINT` after topologies and FUSE mounts are torn down. |
| 143 | `SIGTERM` after the same cleanup. |

The v1.0.0 contract for exit codes, `-json` fields, failure bundles, and accepted YAML keys is [STABILITY.md](../STABILITY.md). Verdict meanings are in [verdicts.md](verdicts.md).

## Check `verify_acks`

```yaml
check:
  verify_acks: true
```

`check.verify_acks` is off unless set. After the primary checkers and `check.convergence`, Fuss reads every key that has a `StatusOK` write and judges those observations with `history.CheckFinalValues`. A failed read-back is `LOST WRITE`. An indeterminate read-back is `UNKNOWN`. Zero successful writes is `FAIL` with reason `no_acknowledged_writes`.

`CheckFinalValues` uses the causal-frontier rule. A `StatusOK` write is a legal final value when it returned at or after the latest `StatusOK` call on that key, so overlapping acknowledged writes may each linearize last. A `StatusOK` write that returned before that call is superseded. Every mutating `StatusInfo` write stays legal, because it can still commit at the end of the history, and it does not advance the `StatusOK` frontier. `StatusFail` writes, including a rejected CAS, are excluded. Absence is legal only when the key has no mutating `StatusOK` write, so unanimous amnesia fails. An acknowledged empty-string write (`""`) is a present value: a read-back of `""` is legal, and a missing key is still a lost write.

YAML load and the runtime check both require a KV driver with get read-back. `http_kv` needs `workload.get`. `exec_op` needs `workload.exec.get` or `workload.exec.command`, and rejects bank mode. `resp_kv` and `pipe_kv` are accepted. `pipe_op` is rejected (`check.verify_acks is not supported for pipe_op; verify acks via FUSS_HISTORY_PATH in check.convergence`). `s3_kv` is rejected (`check.verify_acks is not supported for s3_kv; durability is checked by the S3 sweep`). `list_append` is rejected. A missing `workload.driver` is rejected.

`check.convergence` probes receive `FUSS_HISTORY_PATH` in template variables and `cmd.Env`. The path is a temporary NDJSON file of every `StatusOK` and `StatusInfo` op from the trial history. Fuss removes that file on every convergence exit path. Use it for an external durability probe when `verify_acks` cannot run, including `pipe_op`. See [architecture-and-comparison.md](architecture-and-comparison.md#yaml-target-contract-boundary).

## Workload `max_in_flight_per_key`

```yaml
workload:
  driver: http_kv
  workers: 8
  keyspace: 4
  max_in_flight_per_key: 1
```

`workload.max_in_flight_per_key` caps concurrent in-flight operations on one key through `keyLimiter`. The default `0` leaves the cap off. A negative value is a setup error. When the drawn key is at the cap, the worker spills to the next free key in `k0`…`k{keyspace-1}` order from that draw. If every key is saturated, the worker waits on the original key until a slot opens or the trial context ends. Distinct keys still run in parallel, so a partition cannot pile unbounded overlapping ops onto one key and drive `PorcupineTimeout`, while a hot key can still take up to the configured number of concurrent operations.

## Network faults

Network actions affect TCP traffic routed through Fuss proxies. Enable `topology.peers.via_proxy` for peer links or `topology.client_via_proxy` for client links.

| Action | Effect |
| --- | --- |
| `isolate_node` | Faults the peer links to and from one node, as selected by `direction`. |
| `isolate_client` | Faults the client proxy for one node and leaves its peer links up. |
| `isolate_object_store` | Faults one node's proxy in front of `topology.object_store.upstream`. Peer links and client links stay up. |
| `partition_halves` | Splits the nodes into a seeded minority and the remaining nodes, then faults peer links between the groups. |
| `cut_link` | Faults the selected peer paths between `from` and `to`. Other peer and client links stay up. Use `per_pair` or `per_node_owned` for pair selection. |
| `heal_all` | Restores healthy forwarding on all peer and client proxies. Healing closes sockets that discarded bytes during a blackhole. |

- **`mode`** selects the behavior. A two-way `reset` closes open sockets and refuses new ones. `blackhole` discards bytes while leaving sockets open. `degraded` applies latency, seeded jitter, or a seeded DropRate that aborts both relay ends with TCP RST.
- **`direction`** selects which peer links receive the fault. For `cut_link`, `outbound` picks `from` → `to`, `inbound` picks `to` → `from`, and `both` picks both links.
- **`flow`** selects the byte direction on each chosen link. `a_to_b` is dialer to upstream, `b_to_a` is upstream to dialer, and `both` is the default. On a shared `per_node_owned` proxy, a source-specific `reset` closes and refuses whole sockets for that source. Use `blackhole` or `degraded` for a one-way fault there.

## Process faults and file triggers

| Action or trigger | Effect |
| --- | --- |
| `kill_node` | Sends `SIGKILL` to one node and restarts it after `restart_delay`. Omit the delay for an immediate restart. Optional `corrupt` mutates one regular file under that node's `data_dir` after the process exits and before restart. |
| `graceful_stop` | Sends `SIGTERM` to one node's process group, waits up to `grace_timeout` (default `2s`) for the leader and remaining group members to exit, escalates to `SIGKILL` if either is still alive, then restarts after `restart_delay`. Crashfs state is kept. |
| `pause_node` | Sends `SIGSTOP` to the targeted node process group(s) (`-pgid`, `scope: single`, `majority`, or `all`) to simulate GC pauses or VM stalls, and schedules `SIGCONT` after `pause_duration` (default `2s`). `heal_all`, end-of-schedule recovery, and teardown resume paused nodes immediately. |
| `fault.after.file` | Waits until a file matches the configured glob and contains the marker, then applies the one-shot `fault.isolate` or `fault.pause`. |
| `kill.at: file` | Uses the matching file and marker to time the trial's `SIGKILL`. For a topology, this ends the runner's hold process so the trial can enter its check. Use `kill.at: delay` for a seeded delay. |

For node-targeted nemesis actions, set `target` to an explicit index such as `"0"` or `node_0`, use `random` for a seeded draw, or use `leader` with a `node_file` on the action or nemesis. `cut_link` takes these selectors in `from` and `to`. A one-shot isolate can use a fixed `node` or read the target from `node_file` when its trigger fires.

### `kill_node` minority-replica corruption

Set `corrupt` on a `kill_node` action to flip one byte (`mode: bitflip`) or shorten one regular file (`mode: truncate`) under the killed node's `data_dir`:

```yaml
nemesis:
  actions:
    - type: kill_node
      target: "0"
      restart_delay: 2s
      corrupt:
        mode: bitflip
        glob: "*.db"
```

`corrupt` is valid only on `kill_node` and only when the cluster has at least 3 replicas. `glob` is relative to `data_dir`, must not contain `..`, and matches regular files only. YAML load rejects `corrupt` on `cut_link`, `isolate_client`, `power_cut`, and other non-`kill_node` actions, and rejects an explicit schedule that names more than `(N-1)/2` distinct replicas. `random` and `leader` stay load-legal; at runtime Fuss refuses a newly resolved replica that would exceed that minority budget, records `corrupt refused: node N would exceed minority budget B`, skips the write, and still restarts the killed node. Re-corrupting a replica already inside the budget is allowed.

The mutation runs after `SIGKILL` and process exit, then calls `Sync()` before restart. The nemesis event records `corrupt_path`, `corrupt_mode`, `corrupt_offset`, `corrupt_bytes`, and `corrupt_at`. The mutation RNG hashes the trial seed, scheduled fire offset, node index, mode, and glob, so shrinking the schedule does not change the chosen file or offset.

## Clock and process faults

Process faults are `kill_node` (`SIGKILL` plus restart, with optional minority-replica `corrupt`), `graceful_stop` (`SIGTERM`, optional `grace_timeout`, then `SIGKILL` escalation and restart), and `pause_node` (`SIGSTOP` / `SIGCONT` on the node process group). `graceful_stop` tests shutdown flushes and leadership transfer. `kill_node` is an immediate crash. `power_cut` discards unsynced crashfs writes. `pause_node` is the stall used to simulate GC pauses or VM freezes. `heal_all`, end-of-schedule recovery, and teardown resume paused nodes immediately.

### `graceful_stop`

```yaml
nemesis:
  actions:
    - type: graceful_stop
      target: "0"
      grace_timeout: 2s
      restart_delay: 1s
```

`target` matches `kill_node`: `random`, `leader` (needs `node_file`), or a node index. `grace_timeout` defaults to `2s` and must be `>= 0`. Negative or unparseable values are rejected at load. The wait covers the leader and any remaining process-group members. The event records `signal=SIGTERM`, `exit_ms`, `exit_status`, and `escalated_to_sigkill`. A hang past `grace_timeout` records `escalated_to_sigkill=true` after `SIGKILL`. Crashfs mounts stay live, so unsynced writes remain.

Fuss does not inject clock skew or warp time. Go reads clocks via vDSO, so faking time on unmodified binaries would need VMs, `ptrace`, or root, which is a [roadmap non-goal](../ROADMAP.md). Target clocks stay non-deterministic. Histories and `nemesis_events.json` share one monotonic `scheduleStart` clock. Pick Workers IO or Antithesis when you need virtualized clock skew; see [architecture-and-comparison.md](architecture-and-comparison.md).

## crashfs power-cut faults

Enable `topology.crash_fs: true` to mount a per-node rootless FUSE crash filesystem. Mechanics are in [architecture-and-comparison.md](architecture-and-comparison.md#crashfs).

| Action | Effect |
| --- | --- |
| `power_cut` | Freezes the targeted mount(s), kills and drains each targeted node's process group, discards unsynced regular-file writes and truncations (bytes not persisted via `fsync`/`fdatasync` or `O_SYNC`/`O_DSYNC`) and unsynced directory operations (`Fsyncdir`; reported as `dropped_dir_ops`), unfreezes, and restarts the node(s) after `restart_delay`. Opt-in `torn_writes: true` instead persists a seeded prefix of unsynced dirty sectors (`sector_size`, default 4096) and reports `torn_files` and `torn_bytes` when they are non-zero. |
| `disk_error` | Returns `ENOSPC` or `EIO` from matching `write` and `fsync` calls, or `EIO` from matching `read` calls, on one replica for a bounded `duration`. Default `ops` stay `[write, fsync]`. `read` faults require `topology.crash_fs_io_mode: direct`. Details are in [`disk_error` storage faults](#disk_error-storage-faults). |
| `slow_disk` | Adds seeded latency to matching `write` and `fsync` calls on one replica for a bounded `duration`. Default `ops` are `[write, fsync]`. `read` faults require `topology.crash_fs_io_mode: direct`. Details are in [`slow_disk` latency](#slow_disk-latency). |
| `corrupt_read` | Flips bits or zeros bytes in FUSE `Read` responses on one replica for a bounded `duration` without mutating backing files. Requires `topology.crash_fs_io_mode: direct`. Details are in [`corrupt_read` faults](#corrupt_read-faults). |

**`scope`** selects blast radius: `single` (default, one node via `target`), `majority` (`floor(N/2)+1` running nodes simultaneously), or `all` (all running nodes simultaneously, simulating a rack/cluster power outage).

Linux `/dev/fuse` does not deliver `FUSE_SYNCFS`: kernel 6.12 sets `fc->sync_fs` only for `virtiofs`. crashfs therefore tracks `fsync`, `fdatasync`, `fsyncdir`, and `O_DSYNC`. Whole-filesystem `sync(2)` and `syncfs(2)` do not commit the crashfs journals.

### `disk_error` storage faults

```yaml
nemesis:
  actions:
    - type: disk_error
      target: random
      error: enospc
      ops: [write, fsync]
      duration: 4s
```

`target` is required (`random`, `leader` with `node_file`, or an explicit replica). `error` is required and must be `enospc` or `eio`. `duration` is required and must be greater than 0. `ops` defaults to `[write, fsync]` and must be a non-empty subset of `read`, `write`, and `fsync`, with no duplicates. `ops` that include `read` require `error: eio` and `topology.crash_fs_io_mode: direct`, because `write_through` serves hot reads from the kernel page cache and bypasses FUSE `Read`. Optional `glob` is relative to the node data directory and must not contain `..`.

YAML load rejects `disk_error` unless `topology.crash_fs: true`. A 1-node or 2-node cluster may use `disk_error`. `disk_error` cannot target a sidecar. The storage-fault budget is `max(1, (N-1)/2)` distinct replicas, so a 2-node schedule cannot fault both replicas. On clusters of 3 or more replicas, `disk_error` and `kill_node` `corrupt` share that budget. An explicit schedule that names more replicas than that budget is rejected at load. `random` and `leader` stay load-legal; at runtime Fuss refuses a newly resolved replica that would exceed the budget and records `disk_error refused: node N would exceed minority budget B`.

On the mount, `ops: [write]` faults `Write`. `ops: [fsync]` faults `Fsync`, `Fsyncdir`, and writes opened with `O_SYNC` or `O_DSYNC`. `ops: [read]` returns `EIO` from `Read`. An empty `glob` faults every file and every directory `Fsyncdir`. A non-empty `glob` matches the operation path: a glob with no `/` matches the basename, otherwise the slash-normalized relative path. A file glob such as `*.wal` therefore faults matching files and does not match parent-directory `Fsyncdir` calls, whose path is the directory itself.

The active rule lives on the crashfs controller, so a `power_cut` remount within the duration window keeps returning the same error. The fault clears when `duration` expires, when the trial context is cancelled, on `heal_all`, on end-of-schedule recovery, or on teardown. Clear records `disk_error_clear` with `disk_error_hits`. After a successful clear, crashfs issues `syncfs` on the mount root so a later `syncfs` does not replay the fault-window `EIO`/`ENOSPC`.

### `slow_disk` latency

```yaml
nemesis:
  actions:
    - type: slow_disk
      target: random
      ops: [write, fsync]
      latency: 50ms
      jitter: 10ms
      duration: 4s
```

`slow_disk` requires `topology.crash_fs: true`. `target` is required. `latency` is required and must be greater than 0. Optional `jitter` must be `>= 0` and adds a seeded extra delay in `[0, jitter]`. `duration` is required and must be greater than 0. `ops` defaults to `[write, fsync]`. `ops` that include `read` require `topology.crash_fs_io_mode: direct`, because `write_through` serves hot reads from the kernel page cache and bypasses FUSE `Read`. Optional `glob` follows the same rules as `disk_error`. Sleeps hold no crashfs lock. `ClearSlowDisk`, duration expiry, and `heal_all` cancel in-flight sleeps and deactivate the rule. Unmount wakes in-flight sleeps and leaves the rule active, so a `power_cut` remount keeps delaying matching I/O for the rest of the duration window. Clear records `slow_disk_clear` with `slow_disk_hits` and `total_delay_ms`.

### `corrupt_read` faults

```yaml
nemesis:
  actions:
    - type: corrupt_read
      target: random
      duration: 4s
      glob: "**/*.wal"
      bits: 1
      probability: 1.0
      mode: flip
```

`corrupt_read` requires `topology.crash_fs: true` and `topology.crash_fs_io_mode: direct`, because `write_through` serves hot reads from the kernel page cache and bypasses FUSE `Read`. `target` is required. `duration` is required and must be greater than 0. Optional `glob` follows the same rules as `disk_error`. `bits` defaults to 1 and must be in `1..64`. `probability` defaults to 1.0 and must be in `(0, 1]`. `mode` defaults to `flip`; `zero` writes `0x00`, or `0xFF` when the byte is already `0`. Corruption applies only to the FUSE `Read` buffer and never writes the backing file. YAML load rejects `corrupt_read` unless crashfs is enabled and I/O mode is `direct`. A 1-node or 2-node cluster may use it. The storage-fault budget is `max(1, (N-1)/2)` distinct replicas, shared with `disk_error` and `kill_node` `corrupt`. The controller survives a `power_cut` remount. The fault clears when `duration` expires, when the trial context is cancelled, on `heal_all`, on end-of-schedule recovery, or on teardown. Clear records `corrupt_read_clear` with `corrupt_read_hits` and `corrupt_read_bytes`. Replay restores `corrupt_read_glob`, `corrupt_read_bits`, `corrupt_read_probability`, `corrupt_read_mode`, `corrupt_read_seed`, and `corrupt_read_duration` from `nemesis_events.json`.

## Membership commands

`run_command` execs `cmd` directly (no shell unless `cmd` starts one). `target` is `random`, `none`, or a node id such as `node_1`. The default `on_error` is `record`: an exit outside `expect_exit` is stored on the nemesis event and the trial continues. `fail_trial` aborts the nemesis when the inject does not land. `timeout` defaults to `10s`. `expect_exit` defaults to `[0]`. An inject lands only when it exits with a listed code and does not time out; `fault_action_fired` for `run_command` or the action `name` counts landed injects only.

`heal_cmd` requires `duration` greater than zero. Fuss runs `heal_cmd` for the same target after that hold. Replay fires the recorded inject and heal in order. Shrink drops or keeps that pair together.

The process receives `FUSS_PHASE` (`inject` or `heal`), `FUSS_TARGET_ID`, `FUSS_TARGET_INDEX`, `FUSS_TARGET_CLIENT_ADDR`, `FUSS_TARGET_CLIENT_PROXY_ADDR`, `FUSS_TARGET_PEER_ADDR`, `FUSS_TARGET_DATA_DIR`, `FUSS_ALL_CLIENT_ADDRS`, `FUSS_OTHER_CLIENT_ADDRS`, and `FUSS_OTHER_CLIENT_ADDR`. Client lists are direct client addresses in node-index order. `FUSS_OTHER_*` omits the target. `target: none` leaves the target fields empty.

```yaml
nemesis:
  actions:
    - type: run_command
      name: rqlite_demote_promote
      target: random
      duration: 4s
      timeout: 5s
      on_error: record
      cmd: ["/bin/sh", "-c", "curl -fsS -XPOST http://$FUSS_OTHER_CLIENT_ADDR/demote"]
      heal_cmd: ["/bin/sh", "-c", "curl -fsS -XPOST http://$FUSS_OTHER_CLIENT_ADDR/promote"]
```

The rqlite scenario loops `FUSS_OTHER_CLIENT_ADDRS` and follows a follower `301` with `curl -L --post301 --post302`, so the POST body reaches the leader. A bare `301` is not a successful demote.

[`rqlite-partition.yaml`](../examples/rqlite/rqlite-partition.yaml) isolates a node. [`rqlite-membership.yaml`](../examples/rqlite/rqlite-membership.yaml) uses the same cluster and workload and demotes one voter, then promotes it. Five seeds from seed 1 against `examples/rqlite/rqlited` v10.8.1: exit 0, 221.82s, 5 `PASS`, summary `acks` 3936.

## Five minutes with toykv

Go 1.27.2+.

```bash
go install github.com/kriyanshii/fuss@latest
git clone https://github.com/kriyanshii/fuss.git
cd fuss
go build -o fuss .
go build -o toykv ./examples/toykv
```

Default toykv returns 200 before the write is on disk. `-target-config=examples/toykv/toykv.yaml` loads that scenario.

```bash
./fuss -target-config=examples/toykv/toykv.yaml -seed=1 -n=10 -json
```

Each trial prints `"verdict":"LOST WRITE"` (exit 1). The `lost-write` control must show `"ok":true` first.

Same binary with fsync on, so a 200 means the write is on disk (`examples/toykv/toykv-fsync.yaml` passes `-fsync`):

```bash
./fuss -target-config=examples/toykv/toykv-fsync.yaml -seed=1 -n=10 -json
```

Each trial prints `"verdict":"PASS"` (exit 0). Do not write into the target's data dir. Fuss does not. The demo server is [`examples/toykv/README.md`](../examples/toykv/README.md).

## Native S3 driver (`s3_kv`)

`s3_kv` is the in-process single-part S3 workload. It issues Put, Get,
PutIfAbsent, PutIfMatch, Delete, and ListObjectsV2 against
`workload.targets`, records one `history.jsonl` `OpRecord` per call, and
checks the history with the S3 linearizability and list checkers. YAML
fields are in [skills/fuss/CONFIG.md](../skills/fuss/CONFIG.md).

A linearizable S3 history is `PASS`. A split-brain or stale GET is
`NONLINEARIZABLE` with `check_reason` `s3_linearizability_violation`. A
corrupt body, protocol error, or ListObjectsV2 invariant break is `FAIL`
with the matching `s3_*` reason (`s3_corrupt_body`, `s3_protocol_error`,
`s3_list_missing_key`, `s3_list_ghost_deleted_key`, `s3_list_phantom_key`,
`s3_list_duplicate_key`, `s3_list_prefix_mismatch`). Too many unresolved
indeterminate writes is `UNKNOWN` / `s3_indeterminate_branch_limit`. A
failed post-restart durability sweep is `FAIL` / `s3_durability_sweep`.
`fault_during_inflight` still uses `call_ns`/`return_ns` overlap with the
nemesis timestamp.

## Persistent NDJSON workers (`pipe_kv` and `pipe_op`)

`exec_op` starts one process per operation. `pipe_kv` and `pipe_op` keep one synchronous worker per `workload.workers` slot and talk NDJSON on stdin/stdout. YAML fields are in [skills/fuss/CONFIG.md](../skills/fuss/CONFIG.md).

### Why and benchmark

`BenchmarkExecOpVsPipeKV` drives the production `exec_op` and `pipe_kv` call paths against one loopback `toykv` (`-data-dir`, `-addr 127.0.0.1:<port>`). Both helpers are the same compiled Go test binary. The mix is deterministic 50% `put` / 50% `get` over `k0`-`k7` with values `v0`-`v7`. Both drivers use a 1s per-op timeout. Setup starts `toykv` and, for `pipe_kv`, completes the `init` handshake before the timer. Command: `go test -bench='BenchmarkExecOpVsPipeKV' -benchmem -benchtime=2s -count=3 -run='^$' ./internal/engine`. Host: `go version go1.27.4 darwin/arm64`, `darwin arm64`, Apple M4.

| Driver | Workers | Median ops/s | Median ns/op | Speedup vs `exec_op` |
| --- | ---: | ---: | ---: | ---: |
| `exec_op` | 1 | 208.7 | 4,791,837 | 1.0x |
| `pipe_kv` | 1 | 21,957 | 45,543 | 105.2x |
| `exec_op` | 4 | 584.2 | 1,711,882 | 1.0x |
| `pipe_kv` | 4 | 31,380 | 31,867 | 53.7x |

Three-run `ops/s`: `exec_op` workers=1 `209.3`, `208.7`, `203.7`; `pipe_kv` workers=1 `21463`, `22006`, `21957`; `exec_op` workers=4 `633.0`, `556.2`, `584.2`; `pipe_kv` workers=4 `29953`, `31380`, `34712`.

### Process and environment contract

Fuss starts one persistent subprocess per worker slot with `Setpgid: true`. Each slot owns one Jepsen history PID at a time; a timeout, bad frame, or crash retires that PID and respawns the slot. The host writes one JSON object per line to stdin and reads one JSON object per line from stdout. Stderr is diagnostics only and is kept in a 4 KiB ring buffer. The worker environment includes `FUSS_WORKER_ID`, `FUSS_CLIENT_ADDRS`, and `FUSS_NODE_COUNT`, plus any `workload.env` entries.

Workers must write protocol frames only to stdout. Send incidental logs to stderr. In Go, keep the protocol writer, then set `os.Stdout = os.Stderr` before serving NDJSON so a stray print cannot corrupt the frame stream.

### v1 wire frames

Init handshake (`id` 0, protocol 1):

```json
{"id":0,"op":"init","worker_id":0,"addrs":["127.0.0.1:8001"]}
{"id":0,"status":"ok","protocol":1}
```

`pipe_kv` put, get, cas, and delete. A successful get must include `"found": true` or `"found": false`. Omitting `found` is a protocol error.

```json
{"id":1,"op":"put","target":"127.0.0.1:8001","key":"k0","value":"v0","timeout_ms":2000}
{"id":1,"status":"ok"}
{"id":2,"op":"get","target":"127.0.0.1:8001","key":"k0","timeout_ms":2000}
{"id":2,"status":"ok","found":true,"value":"v0"}
{"id":3,"op":"get","target":"127.0.0.1:8001","key":"missing","timeout_ms":2000}
{"id":3,"status":"ok","found":false}
{"id":4,"op":"cas","target":"127.0.0.1:8001","key":"k0","old":"v0","new":"v1","timeout_ms":2000}
{"id":4,"status":"ok"}
{"id":5,"op":"delete","target":"127.0.0.1:8001","key":"k0","timeout_ms":2000}
{"id":5,"status":"ok"}
```

`pipe_op` txn uses canonical `pkg/elle` 3-element tuples. Invoke reads send `null`; a committed read returns a JSON array.

```json
{"id":6,"op":"txn","target":"127.0.0.1:8001","mops":[["r","k0",null],["append","k0",7]],"timeout_ms":2000}
{"id":6,"status":"ok","mops":[["r","k0",[]],["append","k0",7]]}
```

On `"status":"ok"`, Fuss rejects a missing or `null` read payload, a `[null]` element, a non-integer token, and any tuple whose arity is not 3. An empty read stays a non-nil `[]`. Duplicate integers such as `[1,1]` are preserved for Elle.

`"ok"` records a successful history op. `"fail"` records a definite failure. `"info"` records an indeterminate result and retires the Jepsen `pid` without counting a crash. A timeout, bad JSON, ID mismatch, stray stdout line, or malformed `"ok"` `mops` records `OpInfo`, kills the worker `-pgid`, retires `pid`, and respawns. Repeated init or crash failures trip `worker_crash_loop`.

Graceful shutdown writes `{"id":-1,"op":"shutdown"}`, closes stdin (EOF), waits `stop_grace`, then unconditionally reaps `-pgid`.

### Minimal adapter

```python
#!/usr/bin/env python3
import json, sys, urllib.error, urllib.request

for line in sys.stdin:
    req = json.loads(line)
    op, rid = req["op"], req["id"]
    if op == "init":
        print(json.dumps({"id": rid, "status": "ok", "protocol": 1}), flush=True)
        continue
    if op == "shutdown":
        print(json.dumps({"id": rid, "status": "ok"}), flush=True)
        break
    target, key = req.get("target", ""), req.get("key", "")
    url = (target if "://" in target else "http://" + target).rstrip("/") + "/k/" + key
    try:
        if op == "put":
            urllib.request.urlopen(urllib.request.Request(url, data=req.get("value", "").encode(), method="PUT")).read()
            print(json.dumps({"id": rid, "status": "ok"}), flush=True)
        elif op == "get":
            value = urllib.request.urlopen(url).read().decode()
            print(json.dumps({"id": rid, "status": "ok", "found": True, "value": value}), flush=True)
    except urllib.error.HTTPError as err:
        if op == "get" and err.code == 404:
            print(json.dumps({"id": rid, "status": "ok", "found": False}), flush=True)
        else:
            print(json.dumps({"id": rid, "status": "fail", "error": str(err)}), flush=True)
```

## CI

A GitHub Actions step can keep stdout machine-readable, save failing bundles, and append the Markdown summary:

```yaml
    - run: fuss -target-config path/to/your.yaml -target ./your-binary -seed 1 -n 10 -json -save-failed-bundle bundles -step-summary="$GITHUB_STEP_SUMMARY"
```

GitHub Actions can append the same run summary with `-step-summary="$GITHUB_STEP_SUMMARY"`. The flag never writes to stdout.

Pin known seeds in `regressions.yaml`. `expected_verdict` is the verbatim `-json` verdict (`PASS`, `LOST WRITE`, …). `lock_files` SHA-256 values are checked before any seed; a tampered locked file exits `3` and runs no seeds.

```yaml
version: 1
entries:
  - id: toykv-fsync-seed-1
    scenario: examples/toykv/toykv-fsync.yaml
    seed: 1
    expected_verdict: PASS
    lock_files:
      - path: examples/toykv/toykv-fsync.yaml
        sha256: "75b3c7e3605632ee69ab6434d78e924219966e5d0e474e69bebc825aeea349d6"
```

```bash
fuss -regressions=regressions.yaml -json -step-summary="$GITHUB_STEP_SUMMARY"
```

Other repos can call this composite action from a workflow. Pin the release: `kriyanshii/fuss@v1.2.0` automatically downloads and SHA256-verifies the prebuilt GoReleaser binary on Linux and macOS (no Go toolchain needed, with `go build` fallback on branches/SHAs):

```yaml
    - uses: kriyanshii/fuss@v1.2.0
      with:
        config: path/to/your.yaml
        target: ./your-binary
        seed: "1"
        n: "10"
```

Every trial's `verdict` must match `expected-verdict` (default `PASS`). Set it to lock in a known failure such as toykv's `LOST WRITE`.

The repository workflow also runs repkv on Linux and macOS: correct mode, bug mode, and a read that is forced to fail. The job checks the verdict, that the partition landed, and that a PASS or LOST WRITE read came from the surviving leader. The failed read must be UNKNOWN.

The image is multi-arch (`linux/amd64`, `linux/arm64`) and bundles `fuss` with `fuse3`/`fusermount3` and `bash`, `curl`, `jq`, and `procps`.

```bash
docker run --rm --device /dev/fuse --cap-add SYS_ADMIN ghcr.io/kriyanshii/fuss:v1.2.0 -self-check
docker run --rm ghcr.io/kriyanshii/fuss:v1.2.0 init --binary ./my-server > my.yaml
docker run --rm --device /dev/fuse --cap-add SYS_ADMIN -v "$PWD:/work" ghcr.io/kriyanshii/fuss:v1.2.0 -target-config /work/target.yaml -n 5 -junit-xml /work/report.xml
```

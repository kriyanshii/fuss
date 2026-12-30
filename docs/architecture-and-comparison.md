# Architecture and comparison

Fuss tests unmodified distributed system binaries under reproducible network and process faults on a laptop or in standard CI, without root, iptables, Docker-in-Docker, or a JVM/Clojure setup.

It does not replace a full-stack deterministic hypervisor like [Antithesis](https://antithesis.com/) (target goroutines, clocks, and disk I/O remain non-deterministic), nor does it replace multi-host [Jepsen](https://github.com/jepsen-io/jepsen) clusters. Instead, Fuss gives you a single static Go binary for seeded, reproducible black-box fault injection with built-in [Porcupine](https://github.com/anishathalye/porcupine) linearizability checking and failure bundles.

## Jepsen, Antithesis, and fuss

| | Jepsen | Antithesis | fuss |
| --- | --- | --- | --- |
| Setup overhead | Multi-host cluster and a Clojure/JVM toolchain | Full-stack deterministic hypervisor | One static Go binary and one YAML file |
| Root / VM requirements | Separate hosts | A hypervisor around the target | No root, no iptables, no VMs, no Docker-in-Docker |
| Deterministic replay / shrinking | Multi-host histories in `history.edn` | Deterministic threads, clocks, and disk I/O | `--seed`, `-replay-bundle`, and `fuss shrink` replay and shrink the fault schedule. Target goroutines, clocks, and disk I/O stay non-deterministic |
| CI speed | Multi-host jobs | Hypervisor jobs | GitHub Actions on a standard runner. `-self-check` is one command. `-jobs` runs seeds in parallel |

## Fuss vs. deterministic hypervisors

Fuss is a seeded, zero-root checker for unmodified binaries. Workers IO and Antithesis run the system inside a deterministic hypervisor. The table uses each product's published positioning as of December 2026.

| | Fuss | Workers IO | Antithesis |
| --- | --- | --- | --- |
| License & Pricing | MIT, `$0`, on a laptop or standard GitHub Actions | Closed source. Professional is `$1,750/mo` billed annually or `$2,500/mo` monthly for managed cloud or BYOC; Enterprise is sales-led | Closed source. Teams is a published monthly plan; Enterprise is custom / sales-led |
| Target Integration | Unmodified binaries, zero SDK | Python SDK (`flows`, `resources`, `promises`) plus a digital-twin model of the system | Containerized x86 system in the hypervisor; SDK assertions are optional |
| Fault & Execution Model | Userspace FUSE power-cut (`crashfs`), TCP proxy, process signals. Target threads, clocks, and disk I/O stay non-deterministic | Deterministic hypervisor, virtual clocks, snapshot branching | Deterministic hypervisor, virtual clocks, snapshot branching |
| Unsynced Parent-Dir Power-Cut | Built-in `crashfs` directory-sync tracking. Parent-directory `fsync` bugs found in OpenBao, VaultS3, and IceFireDB; Dagu `crashfs` `power_cut` scenarios drop unsynced directory entries | Hypervisor-level disk and crash models | Hypervisor-level storage and fault models |
| Linearizability | Built-in Porcupine (`history.CheckPorcupine`) | User-authored checks | User-authored properties / SDK assertions |
| Proof the Run Explored | `fault_action_fired`, `dropped_dir_ops`, exit `1` on `UNMET_SOMETIMES`, exit `3` (`CONTROL BROKEN`), `-step-summary` | Managed dashboards and run reports | Managed dashboards and reports |
| Anti-Gaming & CI Regressions | `-regressions` pinned seeds with SHA-256 `lock_files` check locking, plus `-replay-bundle` | `workersio/skills`, handoff bundles, and deterministic seeds | Deterministic replay of hypervisor seeds |

When to choose a deterministic hypervisor instead: pick Workers IO or Antithesis when you need thread-interleaving determinism, virtualized clock skew, massive VM snapshot branching, or syscall-level injection. Fuss replays the fault schedule from `--seed`; it does not freeze the target's goroutines, clocks, or disk I/O.

## What fuss provides

- **Zero-root L4 chaos proxy** (`proxy/`): Routes peer-to-peer and client-to-node (`client_via_proxy: true`) TCP traffic in userspace using PID-attributed sockets (`per_node_owned`). Supports reset (close + refuse), blackhole (discard bytes so peers hit read deadlines, closing dirty sockets on Heal()), and degraded (seeded one-way latency, jitter, and DropRate that aborts both relay ends with TCP RST) with independent direction (`both`, `inbound`, `outbound`) and byte flow (`both`, `a_to_b`, `b_to_a`).
- **Composable YAML nemesis:** Runs a seeded schedule (warmup → weighted `isolate_node`, `isolate_client`, `partition_halves`, `cut_link`, `kill_node` + restart, `power_cut` on Linux rootless FUSE, `pause_node`, `heal_all` → mandatory `heal_all` + `quiet_period` + ready re-probe) while concurrent `http_kv`, `resp_kv` (native Redis/RESP2), or `exec_op` workers hammer the cluster.
- **Unified histories and [Porcupine](https://github.com/anishathalye/porcupine) traces:** Records client operations (`ok`, `fail`, and open-ended `info` timeouts) in `history.jsonl` and Jepsen-compatible `history.edn` on the same monotonic `scheduleStart` clock as `nemesis_events.json`. Any `NONLINEARIZABLE` or checker-timeout run automatically emits `porcupine.html`.
- **Property telemetry (ALWAYS / EVENTUALLY / SOMETIMES)** enforces safety (`porcupine`, `set`, `bank`) and post-recovery liveness (`eventually_available` with consecutive streak `n` and/or total successes `min_ok`, and opt-in `all_nodes_ready: true`, which requires every node in `topology.nodes` to pass `topology.ready` with `FUSS_NODE_ID` set before the recovery deadline; a node that is still unready fails the trial and names that node). A run reports `UNMET_SOMETIMES` when a required observation falls short of `min_hits`.
- **CI-ready failure bundles:** `-save-failed-bundle <dir>` captures `history.jsonl`, `history.edn`, `nemesis_events.json`, `porcupine.html`, `target.log`, `scenario.yaml`, `bundle.json`, and `triage.json` under `<dir>/seed-<seed>/` for any non-PASS trial, ready for `-replay-bundle` and `fuss explain`.

`pkg/elle` is the standalone zero-dependency Adya 8-model `list-append` checker. See [`pkg/elle/README.md`](../pkg/elle/README.md).

## YAML target contract boundary

Legacy YAML data-assertion matchers (`jsonPathEquals`, `countMatchingFiles`, `waitFileContains`, and `matchYAMLRule`) are frozen. Do not extend them. New target-specific checks belong in an external worker or a `check.convergence` probe.

External convergence probes receive `FUSS_HISTORY_PATH` in both template variables and `cmd.Env`. The path points to a temporary NDJSON file of every `StatusOK` and `StatusInfo` op from the trial history. Fuss removes that file on every convergence exit path. Custom targets can use the file to verify durability without a sidecar ack log. Probe commands and `kill_node` `corrupt` are listed in [cli-and-faults.md](cli-and-faults.md).

## crashfs

Enable `topology.crash_fs: true` to mount a per-node rootless FUSE crash filesystem (`/dev/fuse` + `fusermount3`/`fusermount`, no `sudo`) at each node's `${data_dir}`. See [internal/crashfs/README.md](../internal/crashfs/README.md) for full semantics.

`--device /dev/fuse --cap-add SYS_ADMIN` is required only for `crashfs` `power_cut` scenarios, and lets macOS users run Linux `crashfs` power-cut tests inside Docker without native Linux FUSE.

- Unsynced directory entries roll back on a cut. Sync the parent directory after creating, replacing or removing a name. See the [crashfs model](../internal/crashfs/README.md).
- Cached write-through FUSE supports shared mappings and local file locks. A power cut drains the affected process groups, unmounts each old session, rolls back offline, and remounts before restart. See [crashfs](../internal/crashfs/README.md) for mmap accounting.

The `power_cut` action, scopes, and torn-write option are listed in [cli-and-faults.md](cli-and-faults.md#crashfs-power-cut-faults).

## Limits

`crashfs` injects userspace storage faults on the FUSE mount. `disk_error` returns `ENOSPC` or `EIO` from matching `write` and `fsync` calls, and `EIO` from matching `read` calls. `corrupt_read` flips or zeros FUSE `Read` bytes without mutating backing files, and requires `topology.crash_fs_io_mode: direct` (as do `read` faults). These are zero-root FUSE injections, not kernel, firmware, or hardware disk emulation, and not Antithesis-style deterministic hypervisor replay. Writeback reordering and backing-device failures remain outside the crashfs model. Opt-in `kill_node` `corrupt` mutates one regular file on a minority replica after `SIGKILL`; it is not a FUSE or disk-firmware fault. Torn writes are opt-in on `power_cut` (`torn_writes: true`) for POSIX `write`/`fsync` WAL and block-file engines. Network faults are limited to the TCP traffic routed through its proxies. Details are in [cli-and-faults.md](cli-and-faults.md#crashfs-power-cut-faults).

Target goroutines, clocks, and disk I/O stay non-deterministic. Fuss is a seeded fault schedule and a checker, which is the boundary with a full-stack deterministic hypervisor. Architecture notes and non-goals are in [roadmap.md](roadmap.md).

A `PASS` means the configured checks passed for the faults exercised in that trial.

## Why the AI never judges

Fuss is also a skill for Claude Code, Cursor, Codex, and Gemini CLI. The skill runs this same loop. People pick the promise and approve the check. Verdicts come from Fuss.

An agent running the skill can suggest promises to test, draft code and draft reports. It never decides whether the target passed or failed. Every verdict comes from Fuss's own check, printed in its `-json` output:

- **A verdict has to replay.** A seed replays the same fault, and the check reads the same evidence the same way each time. A model's answer can change between two runs on the same input, so it cannot be replayed or audited.
- **A check is proven before it is trusted.** Each check must first catch a known broken state (a control). If a control fails, Fuss runs no seeds and exits 3. There is no such test for a model's judgement.
- **Models misread logs with confidence.** A wrong count or an overstated claim reads just as convincingly as a right one. The check counts the log the same way every time.

People pick which promise to test and approve each check. The model helps with the work around them; the code decides.

Paste this into a coding agent:

> Read `https://raw.githubusercontent.com/kriyanshii/fuss/main/llms.txt` and `https://raw.githubusercontent.com/kriyanshii/fuss/main/skills/fuss/SKILL.md` and follow them to crash-test this program.

Or type `/fuss` in Claude Code and let it draft the config. See `skills/fuss/SKILL.md` and `skills/fuss/INSTALL.md`.

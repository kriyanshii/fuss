# `fuss` Roadmap

## Positioning

`fuss` tests your unmodified distributed-systems binaries as normal processes (**no VMs, no Docker, no root**) and gives you a linearizability and durability verdict directly in GitHub Actions.

Our core promise is the complete verification loop:
1. **Test unmodified binaries** using composable building blocks (network, process, storage, and membership faults).
2. **Verify real guarantees** (linearizability, durability, liveness) rather than just injecting chaos.
3. **Replay fault schedules** via `--seed` and emit self-contained failure bundles (`triage.json` + Porcupine counterexamples + correlated logs) built for fast human and AI-agent debugging.

---

## Explicit Non-Goals

To keep `fuss` fast, zero-flake, and dependable in CI, we intentionally do **not** aim to be:

* **A Deterministic Simulation Testing (DST) engine.** `fuss` runs real binaries on the host OS. `--seed` replays the exact fault schedule, not bit-identical OS thread scheduling.
* **A VM, Docker, or root-dependent runner.** Default `fuss` runs must work out of the box on standard unprivileged GitHub Actions runners (`ubuntu-latest`) and macOS.
* **A clock-skew or time-warping harness (`#44`).** Go reads clocks via vDSO, so faking time on unmodified binaries requires VMs, `ptrace`, or root privileges, which violates our zero-flake CI constraint.
* **A generic fault injector without oracles.** Every fault profile in `fuss` exists to test a verifiable correctness or liveness invariant.
* **An invasive testing framework.** Teams should never have to rewrite their transport, clock, or storage layers to run `fuss`.
* **`MAP_SHARED` `mmap` on `crashfs`.** The mount uses direct I/O and disables shared file mappings. Engines that require `MAP_SHARED` `mmap` (`bbolt`, etcd's BoltDB, the rqlite Raft store) fail at startup with `ENODEV` if that file is on the mount. POSIX `write`/`fsync` WAL and block-file engines are supported. A target with a separate WAL flag keeps the `mmap` files off the mount and the WAL on it.

---

## Architecture Principles

* **4-Way Separation:** `ClusterDriver`, `FaultInjector`, `WorkloadClient`, and `Oracle` remain strictly decoupled.
* **Strict CI Exit Codes:** `0` = passed, `1` = correctness/liveness violation, `2` = harness/config/environment error.
* **Zero-Flake Hygiene:** Deterministic readiness checks, ephemeral ports/temp directories, and guaranteed cleanup of child processes, proxies, and FUSE mounts on `SIGINT`/`SIGTERM`.

---

## Milestones

### `v0.8`: Trust, Durability & Agent Triage
*Goal: Prove `fuss` reliably catches real consensus and durability bugs, and close the 2-minute debug loop.*

* **Planted-Bug CI Suite:** Intentionally broken targets in `fuss`'s own CI, starting with (1) stale read from an isolated old leader and (2) acknowledged write before `fsync` lost under `power_cut`, to continuously prove zero false negatives and zero false positives.
* **Structured Failure Triage (`#42`):** Emit `triage.json` in every failure bundle (verdict, replay seed/command, offending operations, correlated fault timeline, and node log slices) alongside Porcupine HTML visualizations.
* **Per-Node Log Attribution:** Prefix or split node stdout/stderr logs so failure bundles identify which node emitted each line instead of relying on a single unlabeled `target.log`.
* **LazyFS-Style `power_cut` Semantics & Torn Writes (`#43`):** Buffer writes in userspace, flush to backing storage only on `fsync`/`fsyncdir`, drop all unsynced dirty pages on `power_cut`, and simulate torn writes and partial dirty-page flushes in `crashfs`. This covers POSIX `write`/`fsync` WAL and block-file engines. It does not cover `MAP_SHARED` `mmap` stores (`bbolt`, etcd's BoltDB, the rqlite Raft store), which cannot open on the mount.

### `v0.9`: Membership Changes & Cold Triage
*Goal: Attribute proxy traffic to nodes, report crashfs removals, and drive a target's own membership API from the nemesis.*

Completed in `v0.9.0`:

* **Proxy-to-node attribution:** `evidence.topology` records `client_proxy_addr` and `peer_proxy_addr`. `op_excerpt[].node_id` names the node for an operation target so a cold bundle can be triaged without rereading every log line.
* **`crashfs` `removedInodes` telemetry:** `power_cut` details include `removed_inodes`, counting unsynced directory removals, unlinks, and overwrite renames still in the journal.
* **Multi-attempt `fuss shrink`:** `fuss shrink -attempts` defaults to `3`. `-attempts=1` is the fast deterministic check. Exit `0` writes the shrunk bundle, `1` means the baseline verdict was not reproduced, and `2` is a setup error (bad `-attempts`, unloadable bundle). `SIGINT`/`SIGTERM` cancel with cleanup and exit `130`/`143`, matching live multi-seed runs. Top-level `-shrink-bundle` and `-auto-shrink` use `-shrink-attempts` (default `3`).
* **`run_command` nemesis:** `cmd` runs during the fault window. `heal_cmd` plus `duration` restores the same target. `on_error` is `record` or `fail_trial`. `fault_action_fired` counts only a successful inject (`exit_code` 0, not timed out). Replay and shrink keep each inject/heal pair together.
* **rqlite membership-change validation:** `examples/rqlite/rqlite-membership.yaml` against `rqlited` v10.8.1. Local v0.9.1 re-run after B1 (`run_command` vacuous fire) fix: exit 0 in 221.82s, 5 `PASS`, summary `acks` 3936. `porcupine`, `set`, `eventually_available`, and `fault_action_fired_run_command` each hit 5.

Deferred:

* `run_command` membership scenarios for `etcd` and `nats-server`.
* Dynamic mid-trial process spawning (`add_node` / `replace_node`), if that is scoped later.

Completed in `v1.1.0`:

* **`junit.xml`:** `-junit-xml` shipped in `v1.1.0`.

Still open, and not part of this `v0.9.0` cut:

* **Versioned `fuss.yaml` (`version: 1`) + Promise-to-YAML Skill.**
* **CI-native packaging:** `pr-fast` and `nightly-soak` presets, GitHub Job Summaries, and a reusable GitHub Action.

### `v1.0+`: Stable Contract & Deep Exploration
*Goal: Freeze the v1 contract, grow real-world CI adoption, and expand `fuss` into a universal correctness suite.*

* **SemVer Freeze & Real-World Proof:** Lock `fuss.yaml` v1, CLI flags, and exit codes; validate against 10+ real open-source distributed systems and publish concrete bug case studies.
* **Statistical Fault-Schedule Shrinking (`#41`):** Automatically bisect long failing schedules down to minimal reproducers using N-retry confirmation.
* **Expanded Oracle Building Blocks (Pull-Only):** First-class checkers for **Queue/Log** (no lost acked messages, ordering), **Lock/Lease** (mutual exclusion, monotonic fencing tokens), and transactional isolation checks over `history.edn`. Added only when a real target binary requires them (pull-only, not speculative).
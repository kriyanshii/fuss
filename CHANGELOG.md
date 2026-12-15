# Changelog

Release notes moved from the README. The v1.0.0 contract for exit codes, `-json` fields, failure bundles, and accepted YAML keys is [STABILITY.md](STABILITY.md).

## v1.1.0

- **`-junit-xml`:** `-junit-xml <path>` writes a JUnit XML report for GitHub Actions, GitLab, or Jenkins. Stdout and `-json` stay the same. The file is still written when fuss exits 1.
- **Docker image:** The published multi-arch (`linux/amd64`, `linux/arm64`) image bundles `fuss` with `fuse3`/`fusermount3` and shell utilities (`bash`, `curl`, `jq`, `procps`): `ghcr.io/kriyanshii/fuss:v1.1.0`.

## v1.0.0

- **Stability contract:** Exit codes, `-json` fields, failure bundles, and accepted YAML keys are documented in [STABILITY.md](STABILITY.md).

## v0.9.0

- **`run_command` nemesis:** Runs a target's own command during the fault window and, when `heal_cmd` is set, the paired restore after `duration`. `on_error` is `record` (default) or `fail_trial`. Shrink and replay keep an inject and its heal as one unit.
- **`fuss shrink -attempts` (default `3`):** Sequential replays of each candidate schedule. `-attempts=1` is the fast deterministic check. Exit `0` when the shrunk bundle is written, `1` when the baseline verdict is not reproduced, `2` for invalid flags and setup/I/O errors (for example `-attempts` less than 1, or the bundle cannot be loaded). `SIGINT`/`SIGTERM` cancel shrink with cleanup and exit `130`/`143`, matching live multi-seed runs. The top-level flag for `-shrink-bundle` and `-auto-shrink` is `-shrink-attempts` (default `3`).
- **Cold-triage addresses:** `evidence.topology` records `client_proxy_addr` and `peer_proxy_addr`. `op_excerpt[].node_id` names the node for an operation target.
- **`power_cut` removal telemetry:** each cut's detail includes `removed_inodes`, counting unsynced directory removals, unlinks, and overwrite renames still in the crashfs journal.
- **rqlite membership:** [`examples/rqlite/rqlite-membership.yaml`](examples/rqlite/rqlite-membership.yaml) demotes a voter with `POST /demote` and restores it with `POST /promote`. `fault_action_fired` for `run_command` requires a successful inject (`exit_code` 0, not timed out). Five seeds from seed 1, `examples/rqlite/rqlited` v10.8.1, local v0.9.1 re-run: exit 0 in 221.82s. Seeds 1–5 `PASS`. Summary `acks` 3936 (`788`, `727`, `847`, `788`, `786`). `porcupine`, `set`, `eventually_available`, and `fault_action_fired_run_command` each hit 5.

## v0.7.0

- **Parallel multi-seed runner (`-jobs N`, default `1`):** Runs up to `N` seeds concurrently with identical per-seed RNG derivation and deterministic seed-ordered output. Ephemeral topology ports (`base: 0`, `client_base: 0`) are reserved per trial and released after teardown, fixed-port configs serialize automatically, and `SIGINT`/`SIGTERM` cleanly tears down all active topologies and FUSE mounts (exiting `128 + sig`).
- **Automatic shrinking (`-auto-shrink`, default `false`):** Delta-debugs the first correctness failure in seed order (capped to one failing seed under `-jobs > 1`), saves the minimized bundle under `<trial-dir>/minimized/`, and prints a `-replay-bundle` reproducer command in the summary without masking the original failure verdict or exit code.
- **Default process-group teardown (`Setpgid: true`):** Every Unix topology node starts in its own process group (`-pgid` `SIGTERM` with `SIGKILL` fallback and process-group drain) so shell wrappers and backgrounded child processes cannot leak as orphans, backed by per-trial leftover process auditing.
- Builds on v0.6.0: rootless Linux `power_cut` durability testing (`topology.crash_fs: true`, `scope: single|majority|all`), native `resp_kv` and `min_ok`, `-shrink-bundle <dir>`, `vcas`, `bank` (`history.CheckBank`), and zero-Go GitHub Actions (`kriyanshii/fuss@v0.7.0`).

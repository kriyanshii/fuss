# CLI

The eight flags most trials need are on the [README](../README.md#cli). `fuss -h` prints every flag. Trial exit codes are in [STABILITY.md](../STABILITY.md).

## Flags

| Flag | Default | What it does |
| --- | --- | --- |
| `-target-config` | | Path to a YAML scenario. |
| `-target` | | Target binary. Overrides `binary.default`. |
| `-adapter` | | `fake`, or `examples/<name>/<name>.yaml` when that file exists. |
| `-seed` | `1` | First seed. The same seed replays the same run. |
| `-n` | `1` | Number of seeds, starting at `-seed`. |
| `-jobs` | `1` | Concurrent seeds. Ephemeral ports are reserved per trial. |
| `-json` | off | One JSON line per trial, control, and summary. |
| `-strict-exit` | off | Exit `4` when every non-PASS trial is inconclusive. A correctness failure still exits `1`. Rejected with `-replay-bundle`, `-shrink-bundle`, or `-self-check` (exit `2`). |
| `-junit-xml` | | JUnit XML for GitHub Actions, GitLab, or Jenkins. Stdout and `-json` stay the same. The file is still written when fuss exits 1 or 4. |
| `-self-check` | on | With no target, run the zombie and stranded controls. |
| `-save-bundle` | | Record one seed. `-n` must be 1. |
| `-save-failed-bundle` | | Each non-PASS seed under `<dir>/seed-<seed>/`. |
| `-replay-bundle` | | Replay a saved bundle. Exit 0 means the replay matched the saved verdict. |
| `-shrink-bundle` | | Delta-debug the nemesis schedule. Default output is `<dir>-shrunk`. |
| `-shrink-out` | | Directory for `-shrink-bundle` output. |
| `-shrink-attempts` | `3` | Replays of each candidate for `-shrink-bundle` and `-auto-shrink`. |
| `-auto-shrink` | off | Shrink the first correctness failure in seed order. |
| `-export-edn` | | Write `history.edn` for one seed (`-n` must be 1). |

`fuss shrink <bundle-dir>` is the same shrink with `-attempts` (default `3`) and `-out`. Exit `0` writes the shrunk bundle, `1` means the baseline verdict did not reproduce, and `2` is a setup error. `SIGINT`/`SIGTERM` exit `130`/`143` after cleanup.

`fuss init` writes a starter scenario. The default template is `kv` (one node). `--template raft` is a 3-node cluster with `all_nodes_ready: true`. `--binary` fills `topology.start` (default `./my-server`). With no `-o` / `--out`, the YAML goes to stdout, so `fuss init --binary ./my-server > my.yaml` works. `-o` / `--out` writes that file and exits `2` if it already exists, unless `--force` is set. Unknown templates and flags exit `2`. `-h` / `--help` exits `0`.

`fuss explain <bundle-dir>` reads a saved bundle and prints what broke, a short timeline, up to three log clues, and `fuss -replay-bundle <bundle-dir>`. `--format` is `text` (default), `md`, or `json`. `--max-ops` (default `4`, minimum `1`) is how many acknowledged writes before the failing operation are shown. `--no-logs` skips log clues. Exit `0` means the bundle was read, including when its verdict is not `PASS`. Exit `2` means the flags, the bundle directory, or the bundle files could not be loaded. `-h` / `--help` exits `0`.

Add `-json` for one JSON line per trial, control and summary (seed, mode, where the fault landed, verdict, evidence, trial dir) instead of the human output. Without it, the output is unchanged.

`-strict-exit` is off by default. Without it, any trial that is not `PASS` exits `1`. With it, a confirmed bug exits `1` and an inconclusive-only run exits `4`. A correctness failure wins: seed 3 `NONLINEARIZABLE` plus seed 7 `UNAVAILABLE` exits `1`. Signals (`130` / `143`), setup errors (`2`), and a broken control (`-control` or a scenario pre-seed control, exit `3`) are unchanged. Combining `-strict-exit` with `-replay-bundle`, `-shrink-bundle`, or `-self-check` exits `2`. An unmet `sometimes` check still exits `1`.

The summary line always includes `correctness_fail` and `inconclusive` next to the existing fields. `fail` is still every non-`PASS` trial.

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

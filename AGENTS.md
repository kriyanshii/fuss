# Agent instructions

## Repository map

- `main.go` is the thin CLI entrypoint. Keep it at the repo root so
  `go install github.com/kriyanshii/fuss@latest` installs the CLI.
- `internal/engine/` contains the core runner. `yaml_config.go` loads and
  validates scenarios, and `yaml_target.go` implements the YAML adapter.
  `topology.go` manages nodes and links, `nemesis.go` schedules faults,
  `workload.go` runs operations, and `check.go` evaluates results.
  `control.go` runs controls, `trial.go` handles trial helpers, and
  `bundle.go` saves, replays, and shrinks bundles (`-shrink-bundle`).
- `proxy/` is the public zero-root L4 TCP proxy. It supports `reset`,
  `blackhole`, and `degraded` profiles. `Heal()` closes sockets that
  discarded bytes under a blackhole. The engine's `per_node_owned` topology
  uses the proxy's socket-owner lookup, which can return `ErrOwnerGone`.
- `history/` is the public JSONL and EDN history package. It provides the
  Porcupine checker, `FailureWindow`, and `CheckSet`.
- `docs/` contains `quickstart.md`, `roadmap.md`, and `war-stories.md`.
- `examples/` holds 36 target directories on current `main`. Treat
  `fuss matrix examples` (or `ls examples/`) as the source of truth; the
  count drifts as new targets land.
- Leave `promise-miner/` untouched unless asked.

## Development checks

```sh
go vet ./...
go test -race ./...
go run . -self-check
```

The self-check runs the zombie and stranded controls on the built-in fake
adapter and requires no `dagu` on `PATH`. Keep tests fast, deterministic,
zero-root, and race-clean on macOS and Linux. Use explicitly seeded local
random generators. Never draw from the global `math/rand` generator.

## CLI contracts

- Exit `0` for success, `1` for non-PASS trials or a failed replay,
  `2` for setup errors, and `3` for a broken control.
- `-save-bundle <dir>` records one YAML trial and requires `-n=1`.
- `-save-failed-bundle <dir>` writes each non-PASS YAML trial to
  `<dir>/seed-<seed>/`.
- `-replay-bundle <dir>` loads the saved scenario and seed and checks
  the replay against the saved facts.
- `-shrink-bundle <dir>` loads a failing bundle and reduces its nemesis
  schedule while preserving the verdict. The default output is
  `<dir>-shrunk`. Use `-shrink-out` to override it.
- The four bundle modes are mutually exclusive. Replay and shrink load the
  scenario from the bundle and reject `-target-config` and `-adapter`.

## Crash testing

When asked to crash-test a program, find or reproduce a durability or recovery
bug, or run Fuss, follow `skills/fuss/SKILL.md` step by step. Its hard rules
apply throughout. Never modify the target binary or write into its state
directory. Change settings only through documented options, and take verdicts
only from Fuss's JSON output. The user chooses the promise and approves the
check before a target run.

## Upstream filing gate

Before drafting any upstream issue or adding a new `docs/trophy-case.md` row,
complete all nine checks in `docs/filing-gate.md`.

## Required Adversarial Checks (Every Core PR)

Before marking any change in `internal/engine/`, `proxy/`, or `history/` done, add tests covering:
- **Vacuous pass:** Checkers must fail (or report `UNMET_SOMETIMES`) when 0 writes/transfers succeed or faults are no-ops.
- **Verdict precedence:** Safety failures (`NONLINEARIZABLE`, `LOST WRITE`, `bank_*`) must always outrank `UNAVAILABLE` and preserve `summary.txt`.
- **Boundaries & cancellation:** Test pre-cancelled `ctx` (always set `conn.SetDeadline` before `context.AfterFunc`), 0-element inputs, trailing slashes (`filepath.Clean`), and same-path overwrite rejection.
- **Replay & RNG parity:** Derive independent sub-RNGs (`deriveRand`) before conditional draws so live, replay, and shrink runs produce identical workloads for the same seed.
- **Cleanup on error:** Every error path after `MkdirTemp` or `cmd.Start` must remove temp dirs and reap child process groups.

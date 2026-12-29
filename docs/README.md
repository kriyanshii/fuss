# Fuss documentation

Start from the [README](../README.md), the [YAML field reference](../skills/fuss/CONFIG.md), or the [examples](../examples/).

## Start

- [quickstart.md](quickstart.md): Point Fuss at your own binary and replay a seeded run.

## Reference

- [cli.md](cli.md): Flag list and defaults for a trial.
- [cli-and-faults.md](cli-and-faults.md): CLI, faults, replay, shrink, and CI.
- [verdicts.md](verdicts.md): Trial verdicts, `UNKNOWN`, and `UNMET_SOMETIMES`.

## Proof & Benchmarks

- [trophy-case.md](trophy-case.md): Source of truth for reported bugs, status, and harnesses.
- [benchmarks.md](benchmarks.md): Seeded runs, acknowledgement counts, and found-in-the-wild reports.
- [war-stories.md](war-stories.md): Failures that showed up only with a real process and recorded history.
- [deposed-leader-stale-reads.md](deposed-leader-stale-reads.md): NATS JetStream KV and Oxia stale-read cases without root.

## Standards & Internals

- [filing-gate.md](filing-gate.md): Checks that must pass before drafting an upstream issue or adding a trophy-case row.
- [architecture-and-comparison.md](architecture-and-comparison.md): How Fuss compares with Jepsen and Antithesis, and how `crashfs` works.
- [roadmap.md](roadmap.md): Product direction, architecture notes, and non-goals.

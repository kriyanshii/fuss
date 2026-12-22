# Contributing

Thanks for helping improve Fuss. Keep changes small, reviewable, and easy to replay.

## Local verification

From the repository root:

```bash
go vet ./...
go test -race ./...
go run . -self-check
```

`go test -race ./...` includes `docs_sync_test.go`, which checks that `README.md` still documents `fuss init`, `fuss explain`, and `fuss shrink`, and that install pins match the latest `CHANGELOG.md` release.

`-self-check` runs the zombie and stranded controls on the built-in fake adapter. Tests must stay fast, deterministic, zero-root, and race-clean on macOS and Linux.

## `pkg/elle`

`pkg/elle` is a zero-external-dependency checker. It may import only the Go standard library. Do not add third-party modules to `pkg/elle` or `pkg/elle/gen`.

## Hygiene

- Leave `PROCS=0` after a local run: no leftover target, proxy, or helper processes.
- Do not commit compiled binaries such as `./fuss`, `./toykv`, or `./toytxn`.
- Do not commit secrets, trial directories, or generated failure bundles unless a change explicitly needs a fixture.

Scenario fields live in [`skills/fuss/CONFIG.md`](skills/fuss/CONFIG.md). CLI and CI notes live in [`docs/cli-and-faults.md`](docs/cli-and-faults.md).

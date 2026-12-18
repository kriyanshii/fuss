# Woodpecker CI

Native macOS/Linux fault-injection scenarios for unmodified [Woodpecker CI](https://github.com/woodpecker-ci/woodpecker) `v3.21.0` (`ba33b167`) using Fuss's `check.kind: invariants` JSONL checker and TCP proxy (no Docker, root, or `crashfs` required). Not run in CI.

Upstream report: <https://github.com/woodpecker-ci/woodpecker/issues/REPLACE_ME>.

## Topology

Both scenarios run three processes managed by Fuss:

- **Node 0 (`woodpecker-server`)**: SQLite backend with persisted `WOODPECKER_GRPC_SECRET`.
- **Node 1 (`woodpecker-agent`)**: `WOODPECKER_BACKEND=local`, connected to Node 0's gRPC port through Fuss's TCP proxy (`peer_addr_0`).
- **Node 2 (`mockforge`)**: stdlib-only mock Gitea forge (`examples/woodpecker/mockforge/`) serving OAuth, repo activation, and a `skip_clone: true` `.woodpecker.yaml` whose step appends execution records to `${dir}/markers.log`.

## Scenarios

| Scenario | Fault | Observed on `v3.21.0` (`ba33b167`) |
| --- | --- | --- |
| `woodpecker-server-kill-orphan.yaml` | `kill_node` (`SIGKILL`) on `woodpecker-server` with `100ms` forge API latency (`4 req/s`) | **3/3 FAIL (`no_orphaned_workflows`)**: `4–5` pipelines/seed permanently stranded in `status=created` with `tasks=0`; `POST /api/repos/1/pipelines/<n>/cancel` returns `HTTP 400`. Deterministic replay (`-replay-bundle`) matches. |
| `woodpecker-grpc-partition.yaml` | `cut_link` (`blackhole`, `reset`, `degraded`) between `woodpecker-agent` and `woodpecker-server` gRPC | **5/5 PASS**: `130` workload pipelines + `10` post-heal canaries drained cleanly (`0` orphans, `0` duplicates). |

### Root cause (`woodpecker-server-kill-orphan.yaml`)

1. `server/pipeline/create.go:66-69` commits the pipeline row with `Status = model.StatusCreated` before external forge HTTP calls (`configService.Fetch`, `create.go:78`) and before transitioning to `StatusPending` (`create.go:139`) and inserting queue tasks (`start()` at `create.go:143` -> `server/pipeline/start.go:49` -> `server/queue/persistent.go:132`).
2. On restart, `queue.WithTaskStore` (`server/queue/persistent.go:38-49`) only reloads rows from `tasks`; nothing reconciles orphaned `status=created` (or pre-`TaskInsert` `status=pending`) pipelines.
3. `server/pipeline/cancel.go:32-34` rejects cancelling `StatusCreated` (`HTTP 400: Cannot cancel a non-running or non-pending or non-blocked pipeline`).

## Build

From a Woodpecker `v3.21.0` checkout (no source edits; uses the documented `external_web` build tag with a minimal HTML stub):

```sh
git clone --depth 1 --branch v3.21.0 https://github.com/woodpecker-ci/woodpecker.git
mkdir -p web-stub && printf '<!doctype html><title>woodpecker</title>\n' > web-stub/index.html
cd woodpecker
CGO_ENABLED=1 go build -tags "sqlite external_web" \
  -ldflags "-X go.woodpecker-ci.org/woodpecker/v3/version.Version=3.21.0 -X go.woodpecker-ci.org/woodpecker/v3/web.webUIRoot=$PWD/../web-stub" \
  -o ../woodpecker-server ./cmd/server
CGO_ENABLED=0 go build \
  -ldflags "-X go.woodpecker-ci.org/woodpecker/v3/version.Version=3.21.0" \
  -o ../woodpecker-agent ./cmd/agent
```

Optionally prebuild the stdlib mock forge from the Fuss repository root (otherwise `start-node.sh` falls back to `go run ./examples/woodpecker/mockforge`):

```sh
go build -o examples/woodpecker/bin/mockforge ./examples/woodpecker/mockforge
```

## Run

Run from the Fuss repository root (requires `bash`, `curl`, and `jq`). Pass `woodpecker-server` via `-target`; `start-node.sh` finds `woodpecker-agent` alongside it (or via `WOODPECKER_AGENT_BIN` / `PATH`):

```sh
# Primary reproducer (exits 1 on unpatched v3.21.0)
go run . \
  -target /path/to/woodpecker-server \
  -target-config examples/woodpecker/woodpecker-server-kill-orphan.yaml \
  -seed 1 -n 3 -strict-exit -json

# Passing gRPC partition baseline
go run . \
  -target /path/to/woodpecker-server \
  -target-config examples/woodpecker/woodpecker-grpc-partition.yaml \
  -seed 1 -n 3 -strict-exit -json
```

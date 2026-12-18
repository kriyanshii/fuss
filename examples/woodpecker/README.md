# Woodpecker CI

Native macOS/Linux fault-injection scenarios for unmodified [Woodpecker CI](https://github.com/woodpecker-ci/woodpecker) `v3.21.0` (`ba33b167`) using Fuss's `topology.roles`, `check.kind: invariants` JSONL checker, and TCP proxy (no Docker, root, or `crashfs` required). Not run in CI.

Upstream report: <https://github.com/woodpecker-ci/woodpecker/issues/7760>.

## Topology (`topology.roles`)

Both scenarios declare three named roles directly in YAML (with per-role binaries recorded in `bundle.json` under `role_binaries` and per-role logs written to `forge.log`, `server.log`, and `agent.log`):

- **`forge` (`sidecar: true`, `MOCKFORGE_BIN`)**: stdlib-only mock Gitea forge (`examples/woodpecker/mockforge/`) serving OAuth, repo activation, and a `skip_clone: true` `.woodpecker.yaml` whose step appends execution records to `${dir}/markers.log`. Starts and passes `/healthz` before `server`/`agent` launch, stops last, has zero proxies, and is excluded from fault targeting.
- **`server` (`WOODPECKER_SERVER_BIN`)**: SQLite backend with persisted `WOODPECKER_GRPC_SECRET`, direct HTTP (`${client_port}` / `${client_addr_server}`) and gRPC (`${port}`), pointing at `http://${addr_forge}`.
- **`agent` (`WOODPECKER_AGENT_BIN`)**: `WOODPECKER_BACKEND=local`, connected to `server`'s gRPC port through Fuss's TCP proxy (`${peer_proxy_to_server}`).

## Scenarios

| Scenario | Fault | Observed on `v3.21.0` (`ba33b167`) |
| --- | --- | --- |
| `woodpecker-server-kill-orphan.yaml` | `kill_node` (`SIGKILL`) on `target: server` with `100ms` forge API latency (`4 req/s`) | **3/3 FAIL (`no_orphaned_workflows`)**: `4–5` pipelines/seed permanently stranded in `status=created` with `tasks=0`; `POST /api/repos/1/pipelines/<n>/cancel` returns `HTTP 400`. Deterministic replay (`-replay-bundle`) matches. |
| `woodpecker-grpc-partition.yaml` | `cut_link` (`from: agent`, `to: server`; `blackhole`, `reset`, `degraded`) on gRPC | **PASS**: workload pipelines and post-heal canaries drain cleanly (`0` orphans, `0` duplicates). |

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

Build the stdlib mock forge from the Fuss repository root (`examples/woodpecker/bin/` is gitignored):

```sh
go build -o examples/woodpecker/bin/mockforge ./examples/woodpecker/mockforge
```

## Run

Run from the Fuss repository root (requires `bash`, `curl`, and `jq`) with all three role binary env vars set so Fuss records per-role SHA-256 digests in `bundle.json`:

```sh
export MOCKFORGE_BIN="$PWD/examples/woodpecker/bin/mockforge"
export WOODPECKER_SERVER_BIN="/path/to/woodpecker-server"
export WOODPECKER_AGENT_BIN="/path/to/woodpecker-agent"

# Primary reproducer (exits 1 on unpatched v3.21.0)
go run . \
  -target-config examples/woodpecker/woodpecker-server-kill-orphan.yaml \
  -seed 1 -n 3 -strict-exit -json

# Passing gRPC partition baseline
go run . \
  -target-config examples/woodpecker/woodpecker-grpc-partition.yaml \
  -seed 1 -n 3 -strict-exit -json
```

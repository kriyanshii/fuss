#!/usr/bin/env bash
set -euo pipefail

NODE_IDX="$1"
DATA_DIR="$2"
PORT="$3"
CLIENT_PORT="$4"
TRIAL_DIR="$5"
PEER_ADDR_0="$6"
FORGE_ADDR="$7"
SERVER_BIN="${8:-}"

SCRIPT_DIR="$(cd "$(dirname "$0")" && pwd)"
EXAMPLE_DIR="$(cd "${SCRIPT_DIR}/.." && pwd)"
REPO_ROOT="$(cd "${EXAMPLE_DIR}/../.." && pwd)"

mkdir -p "${DATA_DIR}"
touch "${TRIAL_DIR}/markers.log"

resolve_server_bin() {
  if [ -n "${SERVER_BIN}" ] && [ -x "${SERVER_BIN}" ]; then
    printf '%s' "${SERVER_BIN}"
    return 0
  fi
  if [ -n "${WOODPECKER_SERVER_BIN:-}" ] && [ -x "${WOODPECKER_SERVER_BIN}" ]; then
    printf '%s' "${WOODPECKER_SERVER_BIN}"
    return 0
  fi
  command -v woodpecker-server
}

resolve_agent_bin() {
  if [ -n "${WOODPECKER_AGENT_BIN:-}" ] && [ -x "${WOODPECKER_AGENT_BIN}" ]; then
    printf '%s' "${WOODPECKER_AGENT_BIN}"
    return 0
  fi
  if [ -n "${SERVER_BIN}" ]; then
    local sibling
    sibling="$(dirname "${SERVER_BIN}")/woodpecker-agent"
    if [ -x "${sibling}" ]; then
      printf '%s' "${sibling}"
      return 0
    fi
  fi
  command -v woodpecker-agent
}

case "${NODE_IDX}" in
  2)
    # Node 2: stdlib mock Gitea forge
    MOCKFORGE="${WOODPECKER_MOCKFORGE_BIN:-${EXAMPLE_DIR}/bin/mockforge}"
    if [ -x "${MOCKFORGE}" ]; then
      exec "${MOCKFORGE}" \
        -addr "127.0.0.1:${CLIENT_PORT}" \
        -markers-file "${TRIAL_DIR}/markers.log" \
        -step-sleep "${WOODPECKER_PROBE_STEP_SLEEP:-1.5}" \
        -api-delay "${WOODPECKER_PROBE_FORGE_DELAY:-0s}"
    fi
    cd "${REPO_ROOT}"
    exec go run ./examples/woodpecker/mockforge \
      -addr "127.0.0.1:${CLIENT_PORT}" \
      -markers-file "${TRIAL_DIR}/markers.log" \
      -step-sleep "${WOODPECKER_PROBE_STEP_SLEEP:-1.5}" \
      -api-delay "${WOODPECKER_PROBE_FORGE_DELAY:-0s}"
    ;;
  0)
    # Node 0: woodpecker-server (SQLite default)
    BIN="$(resolve_server_bin)" || {
      echo "woodpecker-server binary not found; pass -target /path/to/woodpecker-server or set WOODPECKER_SERVER_BIN" >&2
      exit 1
    }
    printf '127.0.0.1:%s\n' "${CLIENT_PORT}" > "${TRIAL_DIR}/server_addr"
    for _ in $(seq 1 40); do
      if curl -fsS --connect-timeout 1 --max-time 1 "http://${FORGE_ADDR}/healthz" >/dev/null 2>&1; then
        break
      fi
      sleep 0.25
    done

    export WOODPECKER_SERVER_ADDR="127.0.0.1:${CLIENT_PORT}"
    export WOODPECKER_GRPC_ADDR="127.0.0.1:${PORT}"
    export WOODPECKER_HOST="http://127.0.0.1:${CLIENT_PORT}"
    export WOODPECKER_AGENT_SECRET="probe-secret-1234567890"
    export WOODPECKER_GRPC_SECRET="probe-grpc-secret-1234567890"
    export WOODPECKER_DATABASE_DRIVER="sqlite3"
    export WOODPECKER_DATABASE_DATASOURCE="${DATA_DIR}/woodpecker.sqlite"
    export WOODPECKER_GITEA="true"
    export WOODPECKER_GITEA_URL="http://${FORGE_ADDR}"
    export WOODPECKER_GITEA_CLIENT="probe"
    export WOODPECKER_GITEA_SECRET="probe"
    export WOODPECKER_OPEN="true"
    export WOODPECKER_ADMIN="probe"
    export WOODPECKER_KEEPALIVE_MIN_TIME="2s"
    export WOODPECKER_LOG_LEVEL="${WOODPECKER_PROBE_LOG_LEVEL:-info}"

    exec "${BIN}"
    ;;
  1)
    # Node 1: woodpecker-agent (local backend, connected via fuss gRPC proxy -> Node 0)
    BIN="$(resolve_agent_bin)" || {
      echo "woodpecker-agent binary not found; place beside woodpecker-server, on PATH, or set WOODPECKER_AGENT_BIN" >&2
      exit 1
    }
    export WOODPECKER_SERVER="${PEER_ADDR_0}"
    export WOODPECKER_AGENT_SECRET="probe-secret-1234567890"
    export WOODPECKER_BACKEND="local"
    export WOODPECKER_AGENT_CONFIG_FILE="${DATA_DIR}/agent.conf"
    export WOODPECKER_MAX_WORKFLOWS="2"
    export WOODPECKER_CONNECT_RETRY_DELAY="1s"
    export WOODPECKER_CONNECT_RETRY_COUNT="30"
    export WOODPECKER_KEEPALIVE_TIME="5s"
    export WOODPECKER_KEEPALIVE_TIMEOUT="3s"
    export WOODPECKER_HEALTHCHECK="true"
    export WOODPECKER_HEALTHCHECK_ADDR="127.0.0.1:${CLIENT_PORT}"
    export WOODPECKER_LOG_LEVEL="${WOODPECKER_PROBE_LOG_LEVEL:-info}"

    exec "${BIN}"
    ;;
  *)
    echo "unexpected node index: ${NODE_IDX}" >&2
    exit 1
    ;;
esac

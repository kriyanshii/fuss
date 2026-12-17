#!/usr/bin/env bash
set -euo pipefail

DATA_DIR="$1"
BINARY="$2"
CLIENT_PORT="$3"
TRIAL_DIR="$4"

SCRIPT_DIR="$(cd "$(dirname "$0")" && pwd)"
DAGS_DIR="${TRIAL_DIR}/dags"
MARKER_FILE="${TRIAL_DIR}/markers.log"
SENTINEL="${TRIAL_DIR}/warm_bootstrapped"

mkdir -p "${DAGS_DIR}" "${DATA_DIR}"
touch "${MARKER_FILE}"

cat > "${DAGS_DIR}/probe.yaml" <<EOF
max_active_runs: 1
steps:
  - name: mark
    command: |
      printf '%s %s %s\n' "\${DAG_RUN_ID}" "\$\$" "\$(date +%s%N)" >> "${MARKER_FILE}"
      sleep 0.5
EOF

export DAGU_HOME="${DATA_DIR}"
export DAGU_AUTH_MODE="none"
export DAGU_COORDINATOR_ENABLED="false"

if [ ! -f "${SENTINEL}" ]; then
  "${BINARY}" start-all \
    --dagu-home "${DATA_DIR}" \
    --dags "${DAGS_DIR}" \
    --host 127.0.0.1 \
    --port "${CLIENT_PORT}" > "${TRIAL_DIR}/warm_bootstrap.log" 2>&1 &
  BOOT_PID=$!

  for _ in $(seq 1 60); do
    if curl -fsS --connect-timeout 1 --max-time 2 "http://127.0.0.1:${CLIENT_PORT}/api/v1/health" 2>/dev/null | grep -q '"healthy"'; then
      break
    fi
    sleep 0.25
  done

  curl -fsS --connect-timeout 2 --max-time 5 \
    -X POST "http://127.0.0.1:${CLIENT_PORT}/api/v1/dags/probe/enqueue" \
    -H 'Content-Type: application/json' \
    -d '{"dagRunId":"run-warmup-0"}' >/dev/null

  for _ in $(seq 1 40); do
    ST=$("${BINARY}" status --dagu-home "${DATA_DIR}" --format json --run-id run-warmup-0 probe 2>/dev/null | jq -r '.status // empty' 2>/dev/null || true)
    if [ "${ST}" = "succeeded" ]; then
      break
    fi
    sleep 0.5
  done

  kill -TERM "${BOOT_PID}" 2>/dev/null || true
  wait "${BOOT_PID}" 2>/dev/null || true

  # Explicitly fsync every baseline file and directory through crashfs.
  perl "${SCRIPT_DIR}/fsync-tree.pl" "${DATA_DIR}"

  # Clear warmup marker so only trial runs appear in markers.log.
  : > "${MARKER_FILE}"
  touch "${SENTINEL}"
fi

exec "${BINARY}" start-all \
  --dagu-home "${DATA_DIR}" \
  --dags "${DAGS_DIR}" \
  --host 127.0.0.1 \
  --port "${CLIENT_PORT}"

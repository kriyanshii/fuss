#!/usr/bin/env bash
set -euo pipefail

DATA_DIR="$1"
BINARY="$2"
CLIENT_PORT="$3"
TRIAL_DIR="$4"

DAGS_DIR="${TRIAL_DIR}/dags"
MARKER_FILE="${TRIAL_DIR}/markers.log"

mkdir -p "${DAGS_DIR}" "${DATA_DIR}"
touch "${MARKER_FILE}"

# Generate the probe DAG outside the crashfs mount, appending run_id, pid, and
# nanosecond timestamp to the host-side external marker file.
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

exec "${BINARY}" start-all \
  --dagu-home "${DATA_DIR}" \
  --dags "${DAGS_DIR}" \
  --host 127.0.0.1 \
  --port "${CLIENT_PORT}"

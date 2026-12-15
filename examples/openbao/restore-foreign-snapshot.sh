#!/usr/bin/env bash
# Restore a foreign Raft snapshot onto the active OpenBao leader during a fuss
# run_command nemesis action.
set -euo pipefail

SNAP_PATH="${1:-/tmp/openbao-foreign-cluster.snap}"
SNAP_TOKEN_PATH="${SNAP_PATH}.token"
SCRIPT_DIR="$(cd "$(dirname "$0")" && pwd)"

if [[ ! -f "$SNAP_PATH" ]]; then
  echo "foreign snapshot missing at $SNAP_PATH (generate with examples/openbao/make-foreign-snapshot.sh)" >&2
  exit 1
fi

if [[ -n "${BAO_BIN:-}" ]]; then
  BAO="$BAO_BIN"
elif [[ -x "${SCRIPT_DIR}/bao" ]]; then
  BAO="${SCRIPT_DIR}/bao"
else
  BAO="$(command -v bao)"
fi

if [[ -z "$BAO" || ! -x "$BAO" ]]; then
  echo "restore-foreign-snapshot: bao binary not found" >&2
  exit 1
fi

# Resolve the current active leader from fuss's FUSS_ALL_CLIENT_ADDRS so
# snapshot restore always targets the live leader even after leadership moves.
LEADER_ADDR=""
if [[ -n "${FUSS_ALL_CLIENT_ADDRS:-}" ]]; then
  IFS=',' read -r -a ADDRS <<< "$FUSS_ALL_CLIENT_ADDRS"
  for addr in "${ADDRS[@]}"; do
    [[ -z "$addr" ]] && continue
    code="$(curl -s -o /dev/null -w '%{http_code}' --connect-timeout 1 --max-time 2 "http://${addr}/v1/sys/health" || true)"
    if [[ "$code" == "200" ]]; then
      LEADER_ADDR="http://${addr}"
      break
    fi
  done
fi

if [[ -z "$LEADER_ADDR" && -n "${FUSS_TARGET_CLIENT_ADDR:-}" ]]; then
  LEADER_ADDR="http://${FUSS_TARGET_CLIENT_ADDR}"
fi
if [[ -z "$LEADER_ADDR" ]]; then
  LEADER_ADDR="${OPENBAO_NODE_0_ADDR:-http://127.0.0.1:8200}"
fi

TRIAL_DIR="${FUSS_TRIAL_DIR:-}"
if [[ -z "$TRIAL_DIR" && -n "${FUSS_TARGET_DATA_DIR:-}" ]]; then
  TRIAL_DIR="$(dirname "$FUSS_TARGET_DATA_DIR")"
fi

if [[ -n "$TRIAL_DIR" && -f "${TRIAL_DIR}/root_token" ]]; then
  CURRENT_TOKEN="$(tr -d '[:space:]' < "${TRIAL_DIR}/root_token")"
else
  CURRENT_TOKEN="${BAO_TOKEN:-fuss-root-token}"
fi

BAO_ADDR="$LEADER_ADDR" BAO_TOKEN="$CURRENT_TOKEN" \
  "$BAO" operator raft snapshot restore -force "$SNAP_PATH"

# If the caller uses a per-trial root_token file, hand off Cluster A's token.
if [[ -n "$TRIAL_DIR" && -f "$SNAP_TOKEN_PATH" && -f "${TRIAL_DIR}/root_token" ]]; then
  cp "$SNAP_TOKEN_PATH" "${TRIAL_DIR}/root_token"
fi

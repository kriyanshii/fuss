#!/usr/bin/env bash
# Leader-write / standby-read exec_op client for OpenBao v2.5+ read-enabled
# standbys. Routes writes to the active Raft leader (recording X-Vault-Index)
# and routes reads directly to standby nodes (never forwarding to the leader).
#
# Usage:
#   standby-kv-op.sh put <client_addrs_csv> <trial_dir> <key> <value>
#   standby-kv-op.sh get <client_addrs_csv> <trial_dir> <key>
#
# Set OPENBAO_STANDBY_READ_MODE=indexed to send the leader's latest
# X-Vault-Index header on reads (causal-consistency check). Default: "default".
set -euo pipefail

OP="${1:?missing op (put|get)}"
CLIENT_ADDRS="${2:?missing client_addrs}"
TRIAL_DIR="${3:-/tmp}"
KEY="${4:?missing key}"
VALUE="${5:-}"

TOKEN="${OPENBAO_ROOT_TOKEN:-fuss-root-token}"
INFO_EXIT="${FUSS_INFO_EXIT_CODE:-120}"
READ_MODE="${OPENBAO_STANDBY_READ_MODE:-default}"
INDEX_STATE_FILE="${TRIAL_DIR}/last_vault_index_${KEY}"

IFS=',' read -r -a RAW_ADDRS <<< "$CLIENT_ADDRS"
ADDRS=()
for a in "${RAW_ADDRS[@]}"; do
  [[ -z "$a" ]] && continue
  case "$a" in
    http://*|https://*) ADDRS+=("$a") ;;
    *) ADDRS+=("http://${a}") ;;
  esac
done

LEADER_ADDR=""
STANDBYS=()
for addr in "${ADDRS[@]}"; do
  code="$(curl -s -o /dev/null -w '%{http_code}' --connect-timeout 1 --max-time 2 "${addr}/v1/sys/health" || echo "000")"
  if [[ "$code" == "200" ]]; then
    LEADER_ADDR="$addr"
  elif [[ "$code" == "429" ]]; then
    STANDBYS+=("$addr")
  fi
done

if [[ "$OP" == "put" || "$OP" == "write" ]]; then
  if [[ -z "$LEADER_ADDR" ]]; then
    echo "no_leader_found" >&2
    exit "$INFO_EXIT"
  fi

  HDR_FILE="$(mktemp)"
  BODY_FILE="$(mktemp)"
  trap 'rm -f "$HDR_FILE" "$BODY_FILE"' EXIT

  payload="$(python3 -c 'import json, sys; print(json.dumps({"data": {"val": sys.argv[1]}}))' "$VALUE")"
  curl_rc=0
  http_code="$(curl -s -D "$HDR_FILE" -o "$BODY_FILE" -w '%{http_code}' \
    --connect-timeout 1 --max-time 2 \
    -X POST \
    -H "X-Vault-Token: ${TOKEN}" \
    -H "Content-Type: application/json" \
    --data-binary "$payload" \
    "${LEADER_ADDR}/v1/secret/data/${KEY}")" || curl_rc=$?

  if [[ "$curl_rc" -ne 0 ]]; then
    if [[ "$curl_rc" -eq 7 ]]; then
      exit 1
    fi
    echo "ambiguous_transport curl_rc=${curl_rc}" >&2
    exit "$INFO_EXIT"
  fi

  case "$http_code" in
    200|204)
      vault_idx="$(awk -F': ' 'tolower($1)=="x-vault-index"{gsub(/\r/,"",$2); print $2}' "$HDR_FILE" | head -n 1)"
      if [[ -n "$vault_idx" ]]; then
        tmp_idx="${INDEX_STATE_FILE}.tmp.$$"
        printf '%s' "$vault_idx" > "$tmp_idx" && mv -f "$tmp_idx" "$INDEX_STATE_FILE"
      fi
      exit 0
      ;;
    400|403|404|405|409|412)
      exit 1
      ;;
    *)
      echo "ambiguous_http status=${http_code}" >&2
      exit "$INFO_EXIT"
      ;;
  esac
fi

if [[ "$OP" != "get" && "$OP" != "read" ]]; then
  echo "standby-kv-op: unknown op ${OP}" >&2
  exit 2
fi

# Read path: target a standby directly (never forward to leader).
if [[ ${#STANDBYS[@]} -eq 0 ]]; then
  for addr in "${ADDRS[@]}"; do
    if [[ "$addr" != "$LEADER_ADDR" ]]; then
      STANDBYS+=("$addr")
    fi
  done
fi
if [[ ${#STANDBYS[@]} -eq 0 ]]; then
  exit 1
fi

TARGET_STANDBY="${STANDBYS[$((RANDOM % ${#STANDBYS[@]}))]}"

EXTRA_HEADERS=(-H "X-Vault-Token: ${TOKEN}")
if [[ "$READ_MODE" == "indexed" && -f "$INDEX_STATE_FILE" ]]; then
  want_idx="$(tr -d '[:space:]' < "$INDEX_STATE_FILE" 2>/dev/null || true)"
  if [[ -n "$want_idx" ]]; then
    EXTRA_HEADERS+=(-H "X-Vault-Index: ${want_idx}")
  fi
fi

BODY_FILE="$(mktemp)"
trap 'rm -f "$BODY_FILE"' EXIT

curl_rc=0
http_code="$(curl -s -o "$BODY_FILE" -w '%{http_code}' \
  --connect-timeout 1 --max-time 2 \
  "${EXTRA_HEADERS[@]}" \
  "${TARGET_STANDBY}/v1/secret/data/${KEY}")" || curl_rc=$?

if [[ "$curl_rc" -ne 0 ]]; then
  exit 1
fi

case "$http_code" in
  200)
    python3 -c '
import json, sys
doc = json.load(open(sys.argv[1], "r", encoding="utf-8"))
if doc.get("errors"):
    raise SystemExit(1)
val = ((doc.get("data") or {}).get("data") or {}).get("val")
if val is None:
    raise SystemExit(1)
sys.stdout.write(str(val))
' "$BODY_FILE"
    exit 0
    ;;
  404)
    # Key not created yet (absent read for Porcupine).
    exit 0
    ;;
  *)
    # 412 (stale X-Vault-Index), 500/502/503, 000 -> read fail (non-mutating).
    exit 1
    ;;
esac

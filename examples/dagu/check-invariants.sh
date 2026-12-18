#!/usr/bin/env bash
set -euo pipefail

BINARY="$1"
DATA_DIR="$2"
TRIAL_DIR="$3"
DRAIN_TIMEOUT="${DAGU_PROBE_DRAIN_SEC:-90}"

ACK_FILE="${TRIAL_DIR}/acked_runs.log"
MARKER_FILE="${TRIAL_DIR}/markers.log"

if [ ! -s "${ACK_FILE}" ]; then
  echo "RESULT=NO_ACKS acked=0"
  exit 0
fi

ACKED_IDS=()
while IFS= read -r rid; do
  if [ -n "${rid}" ]; then
    ACKED_IDS+=("${rid}")
  fi
done < <(sort -u "${ACK_FILE}")
ACKED_COUNT="${#ACKED_IDS[@]}"

START_TS=$(date +%s)
DEADLINE=$((START_TS + DRAIN_TIMEOUT))

# Poll until no acked run remains queued or running, or drain deadline expires.
while true; do
  PENDING=0
  for rid in "${ACKED_IDS[@]}"; do
    OUT=$("${BINARY}" status --dagu-home "${DATA_DIR}" --format json --run-id "${rid}" probe 2>/dev/null || true)
    ST=$(printf '%s' "${OUT}" | jq -r '.status // empty' 2>/dev/null || true)
    if [ "${ST}" = "queued" ] || [ "${ST}" = "running" ]; then
      PENDING=$((PENDING + 1))
    fi
  done
  if [ "${PENDING}" -eq 0 ]; then
    break
  fi
  NOW=$(date +%s)
  if [ "${NOW}" -ge "${DEADLINE}" ]; then
    break
  fi
  sleep 2
done

ELAPSED=$(( $(date +%s) - START_TS ))

SUCCEEDED=0
FAILED=0
OTHER_TERMINAL=0
STUCK_QUEUED=0
STUCK_RUNNING=0
MISSING=0
BAD_JSON=0

MISSING_LIST=()
STUCK_QUEUED_LIST=()
STUCK_RUNNING_LIST=()
FAILED_LIST=()

for rid in "${ACKED_IDS[@]}"; do
  ERR_FILE="${TRIAL_DIR}/status_err.tmp"
  set +e
  OUT=$("${BINARY}" status --dagu-home "${DATA_DIR}" --format json --run-id "${rid}" probe 2>"${ERR_FILE}")
  RC=$?
  set -e
  if [ "${RC}" -ne 0 ]; then
    MISSING=$((MISSING + 1))
    MISSING_LIST+=("${rid}")
    continue
  fi
  if ! ST=$(printf '%s' "${OUT}" | jq -er '.status' 2>/dev/null); then
    BAD_JSON=$((BAD_JSON + 1))
    continue
  fi
  case "${ST}" in
    succeeded) SUCCEEDED=$((SUCCEEDED + 1)) ;;
    failed)
      FAILED=$((FAILED + 1))
      FAILED_LIST+=("${rid}")
      ;;
    aborted|cancelled|canceled|rejected|partially_succeeded)
      OTHER_TERMINAL=$((OTHER_TERMINAL + 1))
      ;;
    queued)
      STUCK_QUEUED=$((STUCK_QUEUED + 1))
      STUCK_QUEUED_LIST+=("${rid}")
      ;;
    running)
      STUCK_RUNNING=$((STUCK_RUNNING + 1))
      STUCK_RUNNING_LIST+=("${rid}")
      ;;
    *)
      OTHER_TERMINAL=$((OTHER_TERMINAL + 1))
      ;;
  esac
done

# Check every status.jsonl under DAGU_HOME for corrupt/torn JSON lines.
CORRUPT_STATUS=0
CORRUPT_FILES=()
if [ -d "${DATA_DIR}/data/dag-runs" ]; then
  while IFS= read -r -d '' sf; do
    if [ ! -s "${sf}" ]; then
      CORRUPT_STATUS=$((CORRUPT_STATUS + 1))
      CORRUPT_FILES+=("${sf}")
      continue
    fi
    while IFS= read -r line || [ -n "${line}" ]; do
      if [ -n "${line}" ] && ! printf '%s\n' "${line}" | jq -e . >/dev/null 2>&1; then
        CORRUPT_STATUS=$((CORRUPT_STATUS + 1))
        CORRUPT_FILES+=("${sf}")
        break
      fi
    done < "${sf}"
  done < <(find "${DATA_DIR}/data/dag-runs" -name 'status.jsonl' -print0 2>/dev/null)
fi

# Check external append-only marker file for duplicate step execution.
MARKER_LINES=0
MARKER_UNIQUE=0
DUP_EXEC=0
DUP_LIST=()
if [ -s "${MARKER_FILE}" ]; then
  MARKER_LINES=$(wc -l < "${MARKER_FILE}" | tr -d ' ')
  MARKER_UNIQUE=$(awk '{print $1}' "${MARKER_FILE}" | sort -u | wc -l | tr -d ' ')
  while IFS= read -r dup; do
    if [ -n "${dup}" ]; then
      DUP_EXEC=$((DUP_EXEC + 1))
      DUP_LIST+=("${dup}")
    fi
  done < <(awk '{c[$1]++} END {for (k in c) if (c[k] > 1) print k ":" c[k]}' "${MARKER_FILE}" | sort)
fi

# Count remaining queue items, .proc files, and .dagu_lock owner files.
QUEUE_ITEMS=0
if [ -d "${DATA_DIR}/data/queue" ]; then
  QUEUE_ITEMS=$(find "${DATA_DIR}/data/queue" -name 'item_*.json' 2>/dev/null | wc -l | tr -d ' ')
fi
PROC_FILES=0
if [ -d "${DATA_DIR}/data/proc" ]; then
  PROC_FILES=$(find "${DATA_DIR}/data/proc" -type f 2>/dev/null | wc -l | tr -d ' ')
fi
LOCK_OWNERS=0
if [ -d "${DATA_DIR}/data" ]; then
  LOCK_OWNERS=$(find "${DATA_DIR}/data" -path '*/.dagu_lock/owner.*' 2>/dev/null | wc -l | tr -d ' ')
fi

echo "SUMMARY drain_sec=${ELAPSED} acked=${ACKED_COUNT} succeeded=${SUCCEEDED} failed=${FAILED} other_terminal=${OTHER_TERMINAL} stuck_queued=${STUCK_QUEUED} stuck_running=${STUCK_RUNNING} missing=${MISSING} bad_json=${BAD_JSON} corrupt_status=${CORRUPT_STATUS} marker_lines=${MARKER_LINES} marker_unique=${MARKER_UNIQUE} dup_exec=${DUP_EXEC} queue_items=${QUEUE_ITEMS} proc_files=${PROC_FILES} lock_owners=${LOCK_OWNERS}"
if [ "${#MISSING_LIST[@]}" -gt 0 ]; then
  echo "MISSING_IDS=${MISSING_LIST[*]}"
fi
if [ "${#STUCK_QUEUED_LIST[@]}" -gt 0 ]; then
  echo "STUCK_QUEUED_IDS=${STUCK_QUEUED_LIST[*]}"
fi
if [ "${#STUCK_RUNNING_LIST[@]}" -gt 0 ]; then
  echo "STUCK_RUNNING_IDS=${STUCK_RUNNING_LIST[*]}"
fi
if [ "${#FAILED_LIST[@]}" -gt 0 ]; then
  echo "FAILED_IDS=${FAILED_LIST[*]}"
fi
if [ "${#DUP_LIST[@]}" -gt 0 ]; then
  echo "DUP_EXEC_IDS=${DUP_LIST[*]}"
fi
if [ "${#CORRUPT_FILES[@]}" -gt 0 ]; then
  echo "CORRUPT_FILES=${CORRUPT_FILES[*]}"
fi

VERDICT="OK"
if [ "${CORRUPT_STATUS}" -gt 0 ] || [ "${BAD_JSON}" -gt 0 ]; then
  VERDICT="VIOLATION_CORRUPT"
elif [ "${MISSING}" -gt 0 ]; then
  VERDICT="VIOLATION_MISSING"
elif [ "${DUP_EXEC}" -gt 0 ]; then
  VERDICT="VIOLATION_DUP_EXEC"
elif [ "${STUCK_QUEUED}" -gt 0 ]; then
  VERDICT="VIOLATION_STUCK_QUEUE"
elif [ "${STUCK_RUNNING}" -gt 0 ]; then
  VERDICT="VIOLATION_STUCK_RUNNING"
fi
echo "VERDICT=${VERDICT}"

#!/usr/bin/env bash
set -euo pipefail

TRIAL_DIR="${FUSS_TRIAL_DIR}"
FAULT_EVENTS="${FUSS_FAULT_EVENTS_PATH:-}"
DRAIN_TIMEOUT="${WOODPECKER_PROBE_DRAIN_SEC:-60}"

role_addr() {
  local want="$1" entry
  local -a entries=()
  IFS=',' read -r -a entries <<< "${FUSS_ROLE_ADDRS:-}"
  for entry in "${entries[@]+"${entries[@]}"}"; do
    if [ "${entry%%=*}" = "${want}" ]; then
      printf '%s' "${entry#*=}"
      return 0
    fi
  done
  return 1
}

SERVER_ADDR="${1:-$(role_addr server || true)}"
TOKEN=$(cat "${TRIAL_DIR}/api_token" 2>/dev/null || true)
REPO_ID=$(cat "${TRIAL_DIR}/repo_id" 2>/dev/null || true)
TRIG_FILE="${TRIAL_DIR}/triggered.log"
MARKER_FILE="${TRIAL_DIR}/markers.log"

emit() {
  jq -cn --arg name "$1" --arg kind "$2" --argjson passed "$3" --arg detail "$4" \
    '{name:$name,kind:$kind,passed:$passed,detail:$detail}'
}

if [ -z "${SERVER_ADDR}" ] || [ -z "${TOKEN}" ] || [ -z "${REPO_ID}" ]; then
  emit "no_orphaned_workflows" "always" false "missing server_addr/api_token/repo_id"
  emit "no_duplicate_step_exec" "always" true "no markers"
  emit "agent_recovers_polling" "always" false "server not bootstrapped"
  emit "status_matches_execution" "always" false "server not bootstrapped"
  emit "fault_hit_active_workflow" "sometimes" false "server not bootstrapped"
  exit 0
fi

# 1. Enqueue 2 post-fault canary pipelines to verify agent polling recovery.
CANARY_IDS=()
CANARY_TRIGGER_ERRORS=0
for c in 1 2; do
  set +e
  RESP=$(curl -sS --connect-timeout 2 --max-time 5 -w '\n%{http_code}' \
    -X POST "http://${SERVER_ADDR}/api/repos/${REPO_ID}/pipelines" \
    -H "Authorization: Bearer ${TOKEN}" \
    -H 'Content-Type: application/json' \
    -d "{\"branch\":\"main\",\"message\":\"canary-${c}\"}" 2>&1)
  RC=$?
  set -e
  if [ "${RC}" -ne 0 ]; then
    CANARY_TRIGGER_ERRORS=$((CANARY_TRIGGER_ERRORS + 1))
    continue
  fi
  CODE="${RESP##*$'\n'}"
  BODY="${RESP%$'\n'*}"
  if [ "${CODE}" = "200" ] || [ "${CODE}" = "201" ]; then
    NUM=$(printf '%s' "${BODY}" | jq -er '.number' 2>/dev/null || true)
    if [ -n "${NUM}" ]; then
      CANARY_IDS+=("${NUM}")
    else
      CANARY_TRIGGER_ERRORS=$((CANARY_TRIGGER_ERRORS + 1))
    fi
  else
    CANARY_TRIGGER_ERRORS=$((CANARY_TRIGGER_ERRORS + 1))
  fi
done

# Collect all triggered pipeline numbers (workload + canaries).
ALL_IDS=()
WORKLOAD_IDS=()
if [ -s "${TRIG_FILE}" ]; then
  while IFS=, read -r num _ts; do
    if [ -n "${num}" ]; then
      WORKLOAD_IDS+=("${num}")
    fi
  done < <(sort -t, -k1,1n -u "${TRIG_FILE}")
fi
for id in "${WORKLOAD_IDS[@]+"${WORKLOAD_IDS[@]}"}"; do ALL_IDS+=("${id}"); done
for id in "${CANARY_IDS[@]+"${CANARY_IDS[@]}"}"; do ALL_IDS+=("${id}"); done

fetch_all_pipelines() {
  local page=1
  local acc="[]"
  while true; do
    local chunk
    chunk=$(curl -fsS --connect-timeout 2 --max-time 5 \
      -H "Authorization: Bearer ${TOKEN}" \
      "http://${SERVER_ADDR}/api/repos/${REPO_ID}/pipelines?page=${page}&perPage=50" 2>/dev/null || echo "[]")
    local len
    len=$(printf '%s' "${chunk}" | jq 'if type=="array" then length else 0 end' 2>/dev/null || echo 0)
    if [ "${len}" -eq 0 ]; then
      break
    fi
    acc=$(jq -cn --argjson a "${acc}" --argjson b "${chunk}" '$a + $b')
    if [ "${len}" -lt 50 ]; then
      break
    fi
    page=$((page + 1))
  done
  printf '%s' "${acc}"
}

is_terminal() {
  case "$1" in
    success|failure|killed|error|skipped|declined|blocked) return 0 ;;
    *) return 1 ;;
  esac
}

# 2. Drain until all pipelines reach terminal state or deadline expires.
START_TS=$(date +%s)
DEADLINE=$((START_TS + DRAIN_TIMEOUT))
PIPELINES_JSON="[]"
while true; do
  PIPELINES_JSON=$(fetch_all_pipelines)
  PENDING=0
  for id in "${ALL_IDS[@]+"${ALL_IDS[@]}"}"; do
    ST=$(printf '%s' "${PIPELINES_JSON}" | jq -r --argjson n "${id}" '.[] | select(.number == $n) | .status' | head -n 1)
    if [ -z "${ST}" ] || ! is_terminal "${ST}"; then
      PENDING=$((PENDING + 1))
    fi
  done
  if [ "${PENDING}" -eq 0 ]; then
    break
  fi
  if [ "$(date +%s)" -ge "${DEADLINE}" ]; then
    break
  fi
  sleep 1
done

printf '%s\n' "${PIPELINES_JSON}" > "${TRIAL_DIR}/pipelines_final.json"

# 3. Evaluate no_orphaned_workflows.
TOTAL_COUNT="${#ALL_IDS[@]}"
TERMINAL_COUNT=0
ORPHANS=()
for id in "${ALL_IDS[@]+"${ALL_IDS[@]}"}"; do
  ST=$(printf '%s' "${PIPELINES_JSON}" | jq -r --argjson n "${id}" '.[] | select(.number == $n) | .status' | head -n 1)
  if [ -n "${ST}" ] && is_terminal "${ST}"; then
    TERMINAL_COUNT=$((TERMINAL_COUNT + 1))
  else
    ORPHANS+=("#${id}:${ST:-missing}")
  fi
done
EXTRA_ORPHANS=$(printf '%s' "${PIPELINES_JSON}" | jq -r '.[] | select(.status == "pending" or .status == "running" or .status == "created") | "#\(.number):\(.status)"')
while IFS= read -r eo; do
  if [ -n "${eo}" ]; then
    FOUND=0
    for existing in "${ORPHANS[@]+"${ORPHANS[@]}"}"; do
      if [ "${existing}" = "${eo}" ]; then FOUND=1; break; fi
    done
    if [ "${FOUND}" -eq 0 ]; then
      ORPHANS+=("${eo}")
    fi
  fi
done <<< "${EXTRA_ORPHANS}"

if [ "${TOTAL_COUNT}" -eq 0 ]; then
  emit "no_orphaned_workflows" "always" false "0 pipelines triggered"
elif [ "${#ORPHANS[@]}" -eq 0 ]; then
  emit "no_orphaned_workflows" "always" true "${TERMINAL_COUNT}/${TOTAL_COUNT} triggered pipelines reached terminal state"
else
  emit "no_orphaned_workflows" "always" false "${#ORPHANS[@]} orphaned workflows after ${DRAIN_TIMEOUT}s drain: ${ORPHANS[*]}"
fi

# 4. Evaluate no_duplicate_step_exec.
DUP_LIST=()
MARKER_UNIQUE=0
if [ -s "${MARKER_FILE}" ]; then
  MARKER_UNIQUE=$(awk -F, '{print $1}' "${MARKER_FILE}" | sort -u | wc -l | tr -d ' ')
  while IFS= read -r d; do
    if [ -n "${d}" ]; then DUP_LIST+=("${d}"); fi
  done < <(awk -F, '{c[$1]++} END {for (k in c) if (c[k] > 1) print "#" k "x" c[k]}' "${MARKER_FILE}" | sort)
fi
if [ "${#DUP_LIST[@]}" -eq 0 ]; then
  emit "no_duplicate_step_exec" "always" true "0 duplicate pipeline executions across ${MARKER_UNIQUE} unique runs in markers.log"
else
  emit "no_duplicate_step_exec" "always" false "duplicate step executions in markers.log: ${DUP_LIST[*]}"
fi

# 5. Evaluate agent_recovers_polling (2/2 post-fault canaries succeeded).
CANARY_OK=0
CANARY_BAD=()
for cid in "${CANARY_IDS[@]+"${CANARY_IDS[@]}"}"; do
  ST=$(printf '%s' "${PIPELINES_JSON}" | jq -r --argjson n "${cid}" '.[] | select(.number == $n) | .status' | head -n 1)
  RAN=0
  if [ -s "${MARKER_FILE}" ] && awk -F, -v n="${cid}" '$1 == n {found=1} END {exit !found}' "${MARKER_FILE}"; then
    RAN=1
  fi
  if [ "${ST}" = "success" ] && [ "${RAN}" -eq 1 ]; then
    CANARY_OK=$((CANARY_OK + 1))
  else
    CANARY_BAD+=("#${cid}:status=${ST:-missing},ran=${RAN}")
  fi
done
if [ "${CANARY_OK}" -eq 2 ] && [ "${CANARY_TRIGGER_ERRORS}" -eq 0 ]; then
  emit "agent_recovers_polling" "always" true "2/2 post-fault canary pipelines succeeded"
else
  emit "agent_recovers_polling" "always" false "${CANARY_OK}/2 post-fault canary pipelines succeeded (trigger_errs=${CANARY_TRIGGER_ERRORS}; ${CANARY_BAD[*]:-none})"
fi

# 6. Evaluate status_matches_execution.
MISMATCHES=()
while IFS= read -r num; do
  if [ -n "${num}" ]; then
    if [ ! -s "${MARKER_FILE}" ] || ! awk -F, -v n="${num}" '$1 == n {found=1} END {exit !found}' "${MARKER_FILE}"; then
      MISMATCHES+=("#${num}:status=success_but_no_marker")
    fi
  fi
done < <(printf '%s' "${PIPELINES_JSON}" | jq -r '.[] | select(.status == "success") | .number')
if [ -s "${MARKER_FILE}" ]; then
  while IFS= read -r num; do
    if [ -n "${num}" ]; then
      ST=$(printf '%s' "${PIPELINES_JSON}" | jq -r --argjson n "${num}" '.[] | select(.number == $n) | .status' | head -n 1)
      if [ -z "${ST}" ]; then
        MISMATCHES+=("#${num}:ran_in_marker_but_missing_on_server")
      elif ! is_terminal "${ST}"; then
        MISMATCHES+=("#${num}:ran_in_marker_but_status=${ST}")
      fi
    fi
  done < <(awk -F, '{print $1}' "${MARKER_FILE}" | sort -u)
fi
if [ "${#MISMATCHES[@]}" -eq 0 ]; then
  emit "status_matches_execution" "always" true "server terminal statuses match markers.log"
else
  emit "status_matches_execution" "always" false "status/execution mismatches: ${MISMATCHES[*]}"
fi

# 7. Evaluate fault_hit_active_workflow (sometimes).
FAULT_COUNT=0
if [ -n "${FAULT_EVENTS}" ] && [ -s "${FAULT_EVENTS}" ]; then
  FAULT_COUNT=$(jq '[.[] | select(.action != "heal_all")] | length' "${FAULT_EVENTS}" 2>/dev/null || echo 0)
fi
WORKLOAD_COUNT="${#WORKLOAD_IDS[@]}"
if [ "${FAULT_COUNT}" -gt 0 ] && [ "${MARKER_UNIQUE}" -gt 2 ] && [ "${WORKLOAD_COUNT}" -gt 0 ]; then
  emit "fault_hit_active_workflow" "sometimes" true "${FAULT_COUNT} fault event(s) fired with ${WORKLOAD_COUNT} workload pipelines and ${MARKER_UNIQUE} executed runs"
else
  emit "fault_hit_active_workflow" "sometimes" false "faults=${FAULT_COUNT} workload=${WORKLOAD_COUNT} executed=${MARKER_UNIQUE}"
fi

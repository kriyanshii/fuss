#!/usr/bin/env bash
set -euo pipefail

TARGET="$1"
VALUE="$2"
TRIAL_DIR="$3"
INFO_CODE="${FUSS_INFO_EXIT_CODE:-120}"

RUN_ID="run-${VALUE}"
ACK_FILE="${TRIAL_DIR}/acked_runs.log"

set +e
RESP=$(curl -sS --connect-timeout 1 --max-time 2 \
  -w '\n%{http_code}' \
  -X POST "http://${TARGET}/api/v1/dags/probe/enqueue" \
  -H 'Content-Type: application/json' \
  -d "{\"dagRunId\":\"${RUN_ID}\"}" 2>&1)
RC=$?
set -e

if [ "${RC}" -ne 0 ]; then
  if [ "${RC}" -eq 7 ]; then
    echo "pre_connect curl_rc=${RC}" >&2
    exit 1
  fi
  echo "ambiguous_transport curl_rc=${RC}" >&2
  exit "${INFO_CODE}"
fi

HTTP_CODE="${RESP##*$'\n'}"
BODY="${RESP%$'\n'*}"

case "${HTTP_CODE}" in
  200|201)
    if printf '%s' "${BODY}" | jq -e --arg id "${RUN_ID}" '.dagRunId == $id' >/dev/null 2>&1; then
      printf '%s\n' "${RUN_ID}" >> "${ACK_FILE}"
      exit 0
    fi
    echo "unexpected_2xx_body code=${HTTP_CODE}" >&2
    exit "${INFO_CODE}"
    ;;
  4*)
    echo "http_4xx code=${HTTP_CODE}" >&2
    exit 1
    ;;
  5*)
    echo "ambiguous_http code=${HTTP_CODE}" >&2
    exit "${INFO_CODE}"
    ;;
  *)
    echo "ambiguous_http code=${HTTP_CODE}" >&2
    exit "${INFO_CODE}"
    ;;
esac

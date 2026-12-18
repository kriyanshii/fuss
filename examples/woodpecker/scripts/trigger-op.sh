#!/usr/bin/env bash
set -euo pipefail

TARGET="$1"
VALUE="$2"
TRIAL_DIR="$3"
INFO_CODE="${FUSS_INFO_EXIT_CODE:-120}"

TOKEN_FILE="${TRIAL_DIR}/api_token"
REPO_FILE="${TRIAL_DIR}/repo_id"
TRIG_FILE="${TRIAL_DIR}/triggered.log"

if [ ! -s "${TOKEN_FILE}" ] || [ ! -s "${REPO_FILE}" ]; then
  echo "not_bootstrapped" >&2
  exit 1
fi

TOKEN=$(cat "${TOKEN_FILE}")
REPO_ID=$(cat "${REPO_FILE}")

set +e
RESP=$(curl -sS --connect-timeout 1 --max-time 3 \
  -w '\n%{http_code}' \
  -X POST "http://${TARGET}/api/repos/${REPO_ID}/pipelines" \
  -H "Authorization: Bearer ${TOKEN}" \
  -H 'Content-Type: application/json' \
  -d "{\"branch\":\"main\",\"message\":\"probe-${VALUE}\"}" 2>&1)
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
    NUM=$(printf '%s' "${BODY}" | jq -er '.number' 2>/dev/null || true)
    if [ -n "${NUM}" ]; then
      printf '%s,%s\n' "${NUM}" "$(date +%s)" >> "${TRIG_FILE}"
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

#!/usr/bin/env bash
set -euo pipefail

SERVER_ADDR="$1"
TRIAL_DIR="$2"

curl -fsS --connect-timeout 1 --max-time 2 "http://${SERVER_ADDR}/api/healthz" >/dev/null
touch "${TRIAL_DIR}/markers.log"

if [ ! -s "${TRIAL_DIR}/api_token" ] || [ ! -s "${TRIAL_DIR}/repo_id" ]; then
  COOKIES="${TRIAL_DIR}/cookies.txt"
  curl -fsSL --connect-timeout 2 --max-time 5 -c "${COOKIES}" -b "${COOKIES}" \
    "http://${SERVER_ADDR}/authorize" >/dev/null
  CSRF=$(curl -fsS --connect-timeout 2 --max-time 5 -b "${COOKIES}" \
    "http://${SERVER_ADDR}/web-config.js" \
    | sed -n 's/.*WOODPECKER_CSRF = "\([^"]*\)".*/\1/p')
  if [ -z "${CSRF}" ]; then
    echo "missing CSRF token" >&2
    exit 1
  fi
  TOKEN=$(curl -fsS --connect-timeout 2 --max-time 5 -X POST \
    -b "${COOKIES}" -H "X-CSRF-TOKEN: ${CSRF}" \
    "http://${SERVER_ADDR}/api/user/token")
  if [ -z "${TOKEN}" ]; then
    echo "empty API token" >&2
    exit 1
  fi
  curl -fsS --connect-timeout 2 --max-time 5 -X POST \
    -H "Authorization: Bearer ${TOKEN}" \
    "http://${SERVER_ADDR}/api/user/repos/refresh" >/dev/null || true
  REPO_RESP=$(curl -sS --connect-timeout 2 --max-time 5 -w '\n%{http_code}' -X POST \
    -H "Authorization: Bearer ${TOKEN}" \
    "http://${SERVER_ADDR}/api/repos?forge_remote_id=1")
  REPO_CODE="${REPO_RESP##*$'\n'}"
  REPO_BODY="${REPO_RESP%$'\n'*}"
  if [ "${REPO_CODE}" = "200" ] || [ "${REPO_CODE}" = "201" ]; then
    REPO_ID=$(printf '%s' "${REPO_BODY}" | jq -er '.id')
  elif [ "${REPO_CODE}" = "409" ]; then
    REPO_ID=$(curl -fsS --connect-timeout 2 --max-time 5 \
      -H "Authorization: Bearer ${TOKEN}" \
      "http://${SERVER_ADDR}/api/repos/lookup/probe/demo" | jq -er '.id')
  else
    echo "repo activation failed: HTTP ${REPO_CODE} ${REPO_BODY}" >&2
    exit 1
  fi
  printf '%s\n' "${REPO_ID}" > "${TRIAL_DIR}/repo_id.tmp"
  mv "${TRIAL_DIR}/repo_id.tmp" "${TRIAL_DIR}/repo_id"
  printf '%s\n' "${TOKEN}" > "${TRIAL_DIR}/api_token.tmp"
  mv "${TRIAL_DIR}/api_token.tmp" "${TRIAL_DIR}/api_token"
fi

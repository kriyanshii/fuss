#!/usr/bin/env bash
set -euo pipefail

ADDR="$1"
TRIAL_DIR="$2"

if [ ! -f "${TRIAL_DIR}/warm_bootstrapped" ]; then
  exit 1
fi
if curl -fsS --connect-timeout 2 --max-time 3 "http://${ADDR}/api/v1/health" | grep -q '"healthy"'; then
  echo READY
  exit 0
fi
exit 1

#!/usr/bin/env bash
set -euo pipefail

ADDR="$1"
if curl -fsS --connect-timeout 2 --max-time 3 "http://${ADDR}/api/v1/health" | grep -q '"healthy"'; then
  echo READY
  exit 0
fi
exit 1

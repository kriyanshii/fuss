#!/bin/sh
# Print READY when Silo /minio/health/ready returns HTTP 200.
# Optional $2 is the read-back bridge port; kill_node must wait for it
# because live S3 traffic enters through that listener.
set -eu
port=${1:?silo port}
bridge=${2:-}
code=$(curl -sS -o /dev/null -w '%{http_code}' --connect-timeout 1 --max-time 2 "http://127.0.0.1:${port}/minio/health/ready" || true)
if [ "$code" != "200" ]; then
  exit 1
fi
if [ -n "$bridge" ]; then
  bcode=$(curl -sS -o /dev/null -w '%{http_code}' --connect-timeout 1 --max-time 2 "http://127.0.0.1:${bridge}/kv/ready" || true)
  if [ "$bcode" = "000" ] || [ -z "$bcode" ]; then
    exit 1
  fi
fi
echo READY
exit 0

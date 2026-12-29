#!/bin/sh
# Print READY when Silo /minio/health/ready returns HTTP 200.
set -eu
port=${1:?client port}
code=$(curl -sS -o /dev/null -w '%{http_code}' --connect-timeout 1 --max-time 2 "http://127.0.0.1:${port}/minio/health/ready" || true)
if [ "$code" = "200" ]; then
  echo READY
  exit 0
fi
exit 1

#!/bin/sh
# Readiness probe for dolt sql-server using the pure-stdlib doltworker binary.
# Arguments: $1 client port, $2 worker binary.
set -eu

client_port=${1:?client port}
worker_bin=${2:?worker binary}

if [ ! -x "$worker_bin" ]; then
  echo "examples/dolt: build worker first: go build -o examples/dolt/bin/doltworker ./examples/dolt/worker" >&2
  exit 1
fi

exec "$worker_bin" \
  -host 127.0.0.1 \
  -port "$client_port" \
  -user root \
  -password "" \
  -database "" \
  -dial-timeout 2s \
  -ping

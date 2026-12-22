#!/bin/sh
# Readiness probe for PostgreSQL using the pure-stdlib pgworker binary.
# Arguments: $1 client port, $2 worker binary.
set -eu

client_port=${1:?client port}
worker_bin=${2:?worker binary}

if [ ! -x "$worker_bin" ]; then
  echo "examples/postgres: build worker first: go build -o examples/postgres/bin/pgworker ./examples/postgres/worker" >&2
  exit 1
fi

exec "$worker_bin" \
  -dialect postgres \
  -host 127.0.0.1 \
  -port "$client_port" \
  -user "${PGUSER:-postgres}" \
  -database "${PGDATABASE:-postgres}" \
  -dial-timeout 2s \
  -ping

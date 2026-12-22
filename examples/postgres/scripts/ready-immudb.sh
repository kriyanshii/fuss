#!/bin/sh
# Readiness probe for immudb --pgsql-server using the pure-stdlib pgworker binary.
# Arguments: $1 pgsql port (default 5432), $2 worker binary.
set -eu

pgsql_port=${1:-5432}
worker_bin=${2:?worker binary}

if [ ! -x "$worker_bin" ]; then
  echo "examples/postgres: build worker first: go build -o examples/postgres/bin/pgworker ./examples/postgres/worker" >&2
  exit 1
fi

exec "$worker_bin" \
  -dialect immudb \
  -host 127.0.0.1 \
  -port "$pgsql_port" \
  -dial-timeout 2s \
  -ping

#!/bin/sh
# Post-heal / mid-run durability verification for immudb --pgsql-server.
# Checks every acknowledged (k, v) append recorded outside data_dir is present in list_state.
# Arguments: $1 pgsql port (default 5432), $2 ack log path, $3 worker binary, [$4 extra flag].
set -eu

pgsql_port=${1:-5432}
ack_log=${2:?ack log path}
worker_bin=${3:?worker binary}
extra_flag=${4:-}

if [ ! -x "$worker_bin" ]; then
  echo "examples/postgres: build worker first: go build -o examples/postgres/bin/pgworker ./examples/postgres/worker" >&2
  exit 1
fi

if [ -n "$extra_flag" ]; then
  exec "$worker_bin" \
    -dialect immudb \
    -host 127.0.0.1 \
    -port "$pgsql_port" \
    -dial-timeout 5s \
    -verify-acks "$ack_log" \
    "$extra_flag"
fi

exec "$worker_bin" \
  -dialect immudb \
  -host 127.0.0.1 \
  -port "$pgsql_port" \
  -dial-timeout 5s \
  -verify-acks "$ack_log"

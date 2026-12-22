#!/bin/sh
# Post-heal / mid-run durability verification for dolt sql-server.
# Checks every acknowledged (k, v) append recorded outside data_dir is present in list_state.
# Arguments: $1 client port, $2 ack log path, $3 worker binary, [$4 extra flag].
set -eu

client_port=${1:?client port}
ack_log=${2:?ack log path}
worker_bin=${3:?worker binary}
extra_flag=${4:-}

if [ ! -x "$worker_bin" ]; then
  echo "examples/dolt: build worker first: go build -o examples/dolt/bin/doltworker ./examples/dolt/worker" >&2
  exit 1
fi

if [ -n "$extra_flag" ]; then
  exec "$worker_bin" \
    -host 127.0.0.1 \
    -port "$client_port" \
    -user root \
    -password "" \
    -database fuss_dolt \
    -dial-timeout 5s \
    -verify-acks "$ack_log" \
    "$extra_flag"
fi

exec "$worker_bin" \
  -host 127.0.0.1 \
  -port "$client_port" \
  -user root \
  -password "" \
  -database fuss_dolt \
  -dial-timeout 5s \
  -verify-acks "$ack_log"

#!/bin/sh
# Start immudb with --pgsql-server enabled for pipe_op + check.list_append isolation testing.
# Arguments: $1 data directory, $2 grpc port, $3 trial directory, $4 immudb binary (${binary} / -target).
set -eu

data_dir=${1:?node data directory}
grpc_port=${2:?grpc port}
trial_dir=${3:?trial directory}
passed=${4:-}

binary=${passed:-}
if [ -z "$binary" ] || [ ! -x "$binary" ]; then
  binary=${IMMUDB_BIN:-}
fi
if [ -z "$binary" ] || [ ! -x "$binary" ]; then
  binary=$(command -v immudb 2>/dev/null || true)
fi
if [ -z "$binary" ] || [ ! -x "$binary" ]; then
  echo "examples/postgres: immudb binary not found. Pass -target /path/to/immudb or set IMMUDB_BIN." >&2
  exit 1
fi

pgsql_port=${IMMUDB_PGSQL_PORT:-5432}

exec "$binary" \
  --dir "$data_dir" \
  --address 127.0.0.1 \
  --port "$grpc_port" \
  --synced=true \
  --pgsql-server=true \
  --pgsql-server-port "$pgsql_port" \
  --auth=true \
  --metrics-server=false \
  --web-server=false \
  --logdir "${trial_dir}/immulog"

#!/bin/sh
# Replace this shell with immudb so power_cut kills the server directly.
# Arguments: $1 data directory, $2 client port, $3 trial directory, $4 binary from fuss (${binary} / -target).
set -eu
data_dir=${1:?node data directory}
client_port=${2:?client port}
trial_dir=${3:?trial directory}
passed=${4:-}
binary=${passed:-}
if [ -z "$binary" ] || [ ! -x "$binary" ]; then
  binary=${IMMUDB_BIN:-}
fi
if [ -z "$binary" ] || [ ! -x "$binary" ]; then
  echo "examples/immudb: set IMMUDB_BIN to an executable immudb binary and pass -target \"\$IMMUDB_BIN\"." >&2
  echo "From a codenotary/immudb checkout at 822da953:" >&2
  echo "  CGO_ENABLED=0 GOOS=linux GOARCH=arm64 go build -o \"\$IMMUDB_BIN\" ./cmd/immudb" >&2
  exit 1
fi
echo "immudb-probe: starting $binary --dir ${data_dir} --address 127.0.0.1 --port ${client_port} --synced=true --auth=true --metrics-server=false --web-server=false --pgsql-server=false" >&2
exec "$binary" \
  --dir "$data_dir" \
  --address 127.0.0.1 \
  --port "$client_port" \
  --synced=true \
  --auth=true \
  --metrics-server=false \
  --web-server=false \
  --pgsql-server=false \
  --logdir "${trial_dir}/immulog"

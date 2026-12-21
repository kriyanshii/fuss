#!/bin/sh
# Replace this shell with versitygw so power_cut kills the server directly.
# Arguments: $1 data directory, $2 client port, $3 binary from fuss (${binary} / -target).
set -eu
data_dir=${1:?node data directory}
client_port=${2:?client port}
passed=${3:-}
binary=${passed:-}
if [ -z "$binary" ] || [ ! -x "$binary" ]; then
  binary=${VERSITYGW_BIN:-}
fi
if [ -z "$binary" ] || [ ! -x "$binary" ]; then
  echo "examples/versitygw: set VERSITYGW_BIN to an executable versitygw binary and pass -target \"\$VERSITYGW_BIN\"." >&2
  echo "From a versity/versitygw checkout at 52e7ce28:" >&2
  echo "  CGO_ENABLED=0 GOOS=linux GOARCH=arm64 go build -o \"\$VERSITYGW_BIN\" ./cmd/versitygw" >&2
  exit 1
fi
echo "versitygw-probe: starting $binary --port 127.0.0.1:${client_port} --health /health posix --fsync ${data_dir}" >&2
exec "$binary" \
  --port "127.0.0.1:${client_port}" \
  --access "${ROOT_ACCESS_KEY_ID}" \
  --secret "${ROOT_SECRET_ACCESS_KEY}" \
  --health /health \
  posix --fsync "$data_dir"

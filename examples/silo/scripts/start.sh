#!/bin/sh
# Start unmodified silo plus the unsigned read-back bridge.
# Arguments: $1 data directory, $2 silo port, $3 console port, $4 client/bridge port, $5 binary.
# Drive dirs d1-d4 live on the node data directory. HOME stays outside it.
# The bridge reverse-proxies S3 and serves GET /kv for Fuss read-back.
# The shell stays in the process group so power_cut kills silo and the bridge.
set -eu
data_dir=${1:?node data directory}
silo_port=${2:?silo port}
console_port=${3:?console port}
client_port=${4:?client port}
passed=${5:-}
binary=${passed:-}
if [ -z "$binary" ] || [ ! -x "$binary" ]; then
  binary=${SILO_BIN:-}
fi
if [ -z "$binary" ] || [ ! -x "$binary" ]; then
  echo "examples/silo: set SILO_BIN to an executable silo binary and pass -target \"\$SILO_BIN\"." >&2
  exit 1
fi
root=$(CDPATH= cd -- "$(dirname "$0")/.." && pwd)
worker="$root/bin/siloworker"
if [ ! -x "$worker" ]; then
  echo "examples/silo: missing $worker; run examples/silo/scripts/build-worker.sh" >&2
  exit 1
fi
mkdir -p "$data_dir/d1" "$data_dir/d2" "$data_dir/d3" "$data_dir/d4"
home=$(CDPATH= cd -- "$(dirname "$data_dir")" && pwd)/silo-home
mkdir -p "$home"
export HOME="$home"
export MINIO_ROOT_USER="${SILO_ACCESS_KEY:-siloadmin}"
export MINIO_ROOT_PASSWORD="${SILO_SECRET_KEY:-siloadminsecret}"
export MINIO_BROWSER=off
export SILO_ACCESS_KEY="${SILO_ACCESS_KEY:-siloadmin}"
export SILO_SECRET_KEY="${SILO_SECRET_KEY:-siloadminsecret}"
export SILO_BUCKET="${SILO_BUCKET:-fuss}"
echo "silo: starting $binary server --address 127.0.0.1:${silo_port} --console-address 127.0.0.1:${console_port} ${data_dir}/d1 ${data_dir}/d2 ${data_dir}/d3 ${data_dir}/d4" >&2
"$binary" server \
  --address "127.0.0.1:${silo_port}" \
  --console-address "127.0.0.1:${console_port}" \
  "$data_dir/d1" "$data_dir/d2" "$data_dir/d3" "$data_dir/d4" &
silo_pid=$!
"$worker" -http-read "127.0.0.1:${client_port}" -endpoint "127.0.0.1:${silo_port}" &
bridge_pid=$!
trap 'kill "$silo_pid" "$bridge_pid" 2>/dev/null || true' EXIT INT TERM
wait "$silo_pid"

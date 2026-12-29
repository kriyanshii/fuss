#!/bin/sh
# Start one unmodified RustFS node plus the unsigned read-back bridge.
# Arguments: $1 node index, $2 trial dir, $3 data dir, $4 listen port,
# $5 client/bridge port, $6 binary, $7 node count, then $7 peer addresses.
# HOME and logs stay outside the crashfs mount. The shell stays in the
# process group so power_cut kills rustfs and the bridge.
set -eu
i=${1:?node index}
dir=${2:?trial directory}
data_dir=${3:?node data directory}
port=${4:?listen port}
client_port=${5:?client port}
passed=${6:-}
binary=${passed:-}
nodes=${7:?node count}
shift 7
if [ "$#" -ne "$nodes" ]; then
  echo "examples/rustfs: expected $nodes peer addresses, got $#" >&2
  exit 1
fi
if [ -z "$binary" ] || [ ! -x "$binary" ]; then
  binary=${RUSTFS_BIN:-}
fi
if [ -z "$binary" ] || [ ! -x "$binary" ]; then
  root=$(CDPATH= cd -- "$(dirname "$0")/.." && pwd)
  binary="$root/bin/rustfs"
fi
if [ ! -x "$binary" ]; then
  echo "examples/rustfs: set RUSTFS_BIN to an executable rustfs binary and pass -target \"\$RUSTFS_BIN\"." >&2
  exit 1
fi
root=$(CDPATH= cd -- "$(dirname "$0")/.." && pwd)
worker="$root/bin/rustfsworker"
if [ ! -x "$worker" ]; then
  echo "examples/rustfs: missing $worker; run examples/rustfs/scripts/build-worker.sh" >&2
  exit 1
fi

mkdir -p "$data_dir"
home="$dir/rustfs-home-$i"
logs="$dir/rustfs-logs-$i"
mkdir -p "$home" "$logs"
export HOME="$home"

volumes=""
j=0
for addr in "$@"; do
  volumes="$volumes http://${addr}${dir}/node${j}"
  j=$((j + 1))
done
volumes=${volumes# }

export RUSTFS_ACCESS_KEY="${RUSTFS_ACCESS_KEY:?}"
export RUSTFS_SECRET_KEY="${RUSTFS_SECRET_KEY:?}"
export RUSTFS_RPC_SECRET="${RUSTFS_RPC_SECRET:?}"
export RUSTFS_VOLUMES="$volumes"
export RUSTFS_ADDRESS="127.0.0.1:${port}"
export RUSTFS_CONSOLE_ENABLE=false
export RUSTFS_DURABILITY_MODE=strict
export RUSTFS_NEW_BUCKET_DURABILITY_MODE=strict
export RUSTFS_OBS_LOG_DIRECTORY="$logs"
export RUSTFS_OBS_LOGGER_LEVEL="${RUSTFS_OBS_LOGGER_LEVEL:-info}"
if [ "$nodes" -eq 4 ]; then
  export RUSTFS_STORAGE_CLASS_STANDARD=EC:2
fi

echo "rustfs: node $i starting $binary server address=${RUSTFS_ADDRESS} volumes=${RUSTFS_VOLUMES}" >&2
"$binary" server &
rustfs_pid=$!
"$worker" -http-read "127.0.0.1:${client_port}" -endpoint "127.0.0.1:${port}" &
bridge_pid=$!
trap 'kill "$rustfs_pid" "$bridge_pid" 2>/dev/null || true' EXIT INT TERM
wait "$rustfs_pid"

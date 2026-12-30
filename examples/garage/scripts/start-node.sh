#!/bin/sh
# Start one unmodified Garage node plus the unsigned read-back bridge.
# Arguments: $1 node index, $2 trial dir, $3 crashfs mount, $4 S3 port,
# $5 RPC port, $6 admin port, $7 client/bridge port, $8 binary.
# Config, HOME, and credentials stay outside the crashfs mount.
# GARAGE_META_OUTSIDE=1 places metadata_dir on a regular per-node directory
# so SQLite mmap can succeed under crash_fs_io_mode: direct. data_dir is
# then the crashfs mount itself. Otherwise both directories live on the mount.
# The shell stays in the process group so power_cut kills garage and the bridge.
set -eu
i=${1:?node index}
dir=${2:?trial directory}
mount=${3:?crashfs mount}
s3_port=${4:?s3 port}
rpc_port=${5:?rpc port}
admin_port=${6:?admin port}
client_port=${7:?client port}
passed=${8:-}
binary=${passed:-}
if [ -z "$binary" ] || [ ! -x "$binary" ]; then
  binary=${GARAGE_BIN:-}
fi
if [ -z "$binary" ] || [ ! -x "$binary" ]; then
  root=$(CDPATH= cd -- "$(dirname "$0")/.." && pwd)
  binary="$root/bin/garage"
fi
if [ ! -x "$binary" ]; then
  echo "examples/garage: set GARAGE_BIN to an executable garage binary and pass -target \"\$GARAGE_BIN\"." >&2
  exit 1
fi
root=$(CDPATH= cd -- "$(dirname "$0")/.." && pwd)
worker="$root/bin/garageworker"
if [ ! -x "$worker" ]; then
  echo "examples/garage: missing $worker; run examples/garage/scripts/build-worker.sh" >&2
  exit 1
fi

home="$dir/garage-home-$i"
mkdir -p "$home"
export HOME="$home"

if [ "${GARAGE_META_OUTSIDE:-}" = "1" ]; then
  meta_dir="$dir/garage-meta-$i"
  data_dir="$mount"
else
  meta_dir="$mount/meta"
  data_dir="$mount/data"
fi
mkdir -p "$meta_dir" "$data_dir"

cfg="$dir/garage-$i.toml"
db_engine=${GARAGE_DB_ENGINE:-sqlite}
rpc_secret=${GARAGE_RPC_SECRET:-ffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffff}
cat > "$cfg" <<EOF
metadata_dir = "$meta_dir"
data_dir = "$data_dir"
db_engine = "$db_engine"

replication_factor = 3
consistency_mode = "consistent"
metadata_fsync = true
data_fsync = true

rpc_bind_addr = "127.0.0.1:${rpc_port}"
rpc_public_addr = "127.0.0.1:${rpc_port}"
rpc_secret = "${rpc_secret}"

[s3_api]
s3_region = "garage"
api_bind_addr = "127.0.0.1:${s3_port}"

[admin]
api_bind_addr = "127.0.0.1:${admin_port}"
EOF
chmod 600 "$cfg"

printf '%s\n' "$s3_port" > "$dir/s3-$i"
printf '%s\n' "$rpc_port" > "$dir/rpc-$i"
printf '%s\n' "$admin_port" > "$dir/admin-$i"
printf '%s\n' "$cfg" > "$dir/cfg-$i"

export GARAGE_ALLOW_WORLD_READABLE_SECRETS=true
echo "garage: node $i starting $binary server config=$cfg db_engine=$db_engine s3=127.0.0.1:${s3_port} rpc=127.0.0.1:${rpc_port} admin=127.0.0.1:${admin_port}" >&2
"$binary" -c "$cfg" server &
garage_pid=$!
"$worker" -http-read "127.0.0.1:${client_port}" -endpoint "127.0.0.1:${s3_port}" -credentials "$dir/garage-s3.env" &
bridge_pid=$!
trap 'kill "$garage_pid" "$bridge_pid" 2>/dev/null || true' EXIT INT TERM
wait "$garage_pid"

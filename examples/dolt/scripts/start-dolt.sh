#!/bin/sh
# Initialize a Dolt repo inside $data_dir (only when .dolt is absent so restarts
# after kill_node/power_cut preserve persisted state) and exec dolt sql-server.
# Arguments: $1 data directory, $2 client port, $3 trial directory, $4 dolt binary (${binary} / -target).
set -eu

data_dir=${1:?node data directory}
client_port=${2:?client port}
trial_dir=${3:?trial directory}
passed=${4:-}

dolt_bin=${passed:-}
if [ -z "$dolt_bin" ] || [ ! -x "$dolt_bin" ]; then
  dolt_bin=${DOLT_BIN:-}
fi
if [ -z "$dolt_bin" ] || [ ! -x "$dolt_bin" ]; then
  dolt_bin=$(command -v dolt 2>/dev/null || true)
fi
if [ -z "$dolt_bin" ] || [ ! -x "$dolt_bin" ]; then
  echo "examples/dolt: dolt binary not found. Pass -target /path/to/dolt or set DOLT_BIN." >&2
  exit 1
fi

export DOLT_ROOT_PATH="${trial_dir}/dolt-home"
mkdir -p "$DOLT_ROOT_PATH" "$data_dir"

cd "$data_dir"
if [ ! -d "${data_dir}/.dolt" ]; then
  "$dolt_bin" init --name fuss --email fuss@localhost \
    >"${trial_dir}/dolt-init.log" 2>&1
fi

exec "$dolt_bin" sql-server \
  --host 127.0.0.1 \
  --port "$client_port" \
  --user root \
  --password ""

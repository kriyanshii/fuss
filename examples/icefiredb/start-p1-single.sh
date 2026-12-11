#!/bin/sh
# Single-node IceFireDB. Arguments from the scenario:
#   $1 node index
#   $2 listen address (host:port)
#   $3 advertised proxy address
#   $4 crashfs data directory
#   $5 binary (falls back to FUSS_TARGET_BINARY or /usr/local/bin/IceFireDB)
# exec replaces this shell. No -j, no --nosync, no --openreads, and no
# process left behind in this process group. The data directory is not removed.
set -eu

index=${1:?}
listen=${2:?}
advertise=${3:?}
data_dir=${4:?}
binary=${5:-${FUSS_TARGET_BINARY:-/usr/local/bin/IceFireDB}}

node_id=$((index + 1))
mkdir -p "$data_dir"

port=${listen##*:}
hex=$(printf '%04X' "$port")
i=0
while [ "$i" -lt 20 ]; do
  if ! grep -h -q ":$hex " /proc/net/tcp /proc/net/tcp6 2>/dev/null; then
    break
  fi
  i=$((i + 1))
  sleep 0.05
done

exec "$binary" \
  -n "$node_id" \
  -a "$listen" \
  --advertise "$advertise" \
  -d "$data_dir" \
  --localtime

#!/bin/sh
# Start one Liftbridge node and replace this shell with the server.
# Fuss expands the arguments. exec keeps the server as the process that owns
# its route sockets (per_node_owned).
#
# The data directory is the positional ${data_dir} argument, stored in
# FUSS_DATA_DIR. kill_node and power_cut call this script again on that same
# directory. Nothing in it is deleted. --raft-bootstrap-peers is passed every
# time; Liftbridge applies it only when the metadata Raft store has no state,
# so a restart does not bootstrap a second cluster.
#
# The config file is written next to the trial directory, outside FUSS_DATA_DIR,
# so a crashfs power_cut cannot drop it. It only sets options that have no flag:
# host, telemetry.enabled, and clustering.min.insync.replicas.
set -eu
i=$1
FUSS_DATA_DIR=$2
binary=$3
cluster_port=$4
client_port=$5
advertise=$6
seed0=$7
seed1=$8
seed2=$9
trial=${10}

id="node_${i}"
secret="fuss-liftbridge-dev"

if [ -z "$FUSS_DATA_DIR" ] || [ -z "$advertise" ] || [ -z "$trial" ]; then
  echo "liftbridge: data dir, advertise address, and trial dir are required" >&2
  exit 1
fi

seeds=""
for s in "$seed0" "$seed1" "$seed2"; do
  if [ -n "$s" ]; then
    if [ -n "$seeds" ]; then
      seeds="${seeds},${s}"
    else
      seeds=$s
    fi
  fi
done
if [ -z "$seeds" ]; then
  echo "liftbridge: clustering seeds are empty" >&2
  exit 1
fi

mkdir -p "$FUSS_DATA_DIR" "$trial"
cfg="${trial}/liftbridge-node${i}.yaml"
tmp="${cfg}.tmp.$$"
cat > "$tmp" <<EOF
host: 127.0.0.1
telemetry:
  enabled: false
clustering:
  min.insync.replicas: 2
EOF
mv -f "$tmp" "$cfg"

exec "$binary" \
  --config "$cfg" \
  --id "$id" \
  --data-dir "$FUSS_DATA_DIR" \
  --port "$client_port" \
  --level warn \
  --clustering-listen "127.0.0.1:${cluster_port}" \
  --clustering-advertise "$advertise" \
  --clustering-seeds "$seeds" \
  --clustering-secret "$secret" \
  --raft-bootstrap-peers "node_0,node_1,node_2"

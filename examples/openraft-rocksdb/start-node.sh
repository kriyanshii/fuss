#!/bin/sh
# Replace this shell with raft-key-value-rocks so the server process owns its
# sockets (per_node_owned). Fuss expands the arguments.
#
# --api-addr and --raft-addr are the ports this process binds. Peer dials use
# the proxy addresses registered by ready.sh, not these bind addresses.
set -eu
i=$1
data_dir=$2
binary=$3
port_raft=$4
client_port=$5

mkdir -p "$data_dir"
exec "$binary" \
  --id "$i" \
  --api-addr "127.0.0.1:$client_port" \
  --raft-addr "127.0.0.1:$port_raft" \
  --data-dir "$data_dir"

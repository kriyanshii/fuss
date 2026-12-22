#!/bin/sh
# Launch one Dkron server for a Fuss topology trial.
# Argument order matches examples/openbao/start-node.sh: Fuss expands
# ${i} ${data_dir} ${binary} ${port_cluster} ${client_port}
# ${node_proxy_addr_i} ${client_proxy} ${client_addr_0..2}.
# Extra args ${port_cluster_0..2} derive each node's Serf gossip port.
# exec keeps dkron as the process that owns its cluster sockets
# (per_node_owned).
set -eu

i=$1
data_dir=$2
binary=$3
port_cluster=$4
client_port=$5
node_proxy=$6
client_proxy=$7
client_0=$8
client_1=$9
client_2=${10}
port_cluster_0=${11}
port_cluster_1=${12}
port_cluster_2=${13}

NODE_ID="node_${i}"
DATA_DIR="${data_dir}"
BIN="${binary}"

if [ -z "$NODE_ID" ] || [ -z "$DATA_DIR" ] || [ -z "$BIN" ]; then
  echo "dkron: NODE_ID, DATA_DIR, and binary are required" >&2
  exit 1
fi
if [ -z "$port_cluster" ] || [ -z "$client_port" ] || [ -z "$node_proxy" ]; then
  echo "dkron: cluster port, client port, and node proxy are required" >&2
  exit 1
fi

# Serf binds a separate TCP port from --rpc-port. Derive a local port from
# each Fuss-allocated cluster listen port so three agents on 127.0.0.1 never
# collide. Wrap when cluster_port+1000 exceeds 65535.
serf_port() {
  p=$1
  s=$((p + 1000))
  if [ "$s" -gt 65535 ]; then
    s=$((p - 1000))
  fi
  if [ "$s" -le 0 ]; then
    echo "dkron: could not derive serf port from cluster port $p" >&2
    exit 1
  fi
  printf '%s\n' "$s"
}

SERF_PORT=$(serf_port "$port_cluster")
SERF_0=$(serf_port "$port_cluster_0")
SERF_1=$(serf_port "$port_cluster_1")
SERF_2=$(serf_port "$port_cluster_2")

# Peers must dial this node's inbound Fuss proxy, not the local RPC listen
# port, or a later cut_link can fault Raft/gRPC. pause_node freezes the
# process itself and does not need the proxy.
proxy_port=${node_proxy##*:}
case "$proxy_port" in
  ''|*[!0-9]*)
    echo "dkron: node proxy $node_proxy has no port" >&2
    exit 1
    ;;
esac

mkdir -p "${DATA_DIR}/data"

# Dkron registers its Serf event loop after the first join, so a fully
# parallel start can miss member-join and never bootstrap. Stagger later
# nodes the same way the local leader-pause probe did.
case "$i" in
  1) sleep 3 ;;
  2) sleep 6 ;;
esac

exec "$BIN" agent \
  --server \
  --bootstrap-expect=3 \
  --node-name="${NODE_ID}" \
  --data-dir="${DATA_DIR}/data" \
  --rpc-port="${port_cluster}" \
  --advertise-rpc-port="${proxy_port}" \
  --http-addr="127.0.0.1:${client_port}" \
  --bind-addr="127.0.0.1:${SERF_PORT}" \
  --advertise-addr="127.0.0.1:${SERF_PORT}" \
  --retry-join="127.0.0.1:${SERF_0}" \
  --retry-join="127.0.0.1:${SERF_1}" \
  --retry-join="127.0.0.1:${SERF_2}" \
  --retry-interval=1s \
  --raft-multiplier=1 \
  --disable-usage-stats \
  --tag probe=1 \
  --log-level=info

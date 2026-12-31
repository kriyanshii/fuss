#!/bin/sh
# Start one etcd member and publish leader_node while this process is leader.
set -eu

if [ "${1-}" = --poll ]; then
  trial=$2 index=$3 http_port=$4 parent_pid=$5
  while kill -0 "$parent_pid" 2>/dev/null; do
    if curl -fsS --max-time 1 -X POST "http://127.0.0.1:$http_port/v3/maintenance/status" |
      python3 -c 'import json,sys
d=json.load(sys.stdin)
header=d.get("header") or {}
sys.exit(0 if str(header.get("member_id","")) == str(d.get("leader","")) and d.get("leader") else 1)'
    then
      tmp="$trial/leader_node.$$"
      printf 'node_%s\n' "$index" > "$tmp" && mv -f "$tmp" "$trial/leader_node"
    fi
    sleep 0.2
  done
  exit 0
fi

index=$1 data_dir=$2 binary=$3 peer_port=$4 client_port=$5
peer_adv=$6 client_adv=$7 cluster=$8 trial=${9-} seed=${10:-0}

if [ -n "$trial" ]; then
  /bin/sh "$0" --poll "$trial" "$index" "$client_port" "$$" </dev/null >/dev/null 2>&1 &
fi

exec "$binary" \
  --name "node_${index}" \
  --data-dir "${data_dir}/etcd" \
  --listen-client-urls "http://127.0.0.1:${client_port}" \
  --advertise-client-urls "http://${client_adv}" \
  --listen-peer-urls "http://127.0.0.1:${peer_port}" \
  --initial-advertise-peer-urls "http://${peer_adv}" \
  --initial-cluster "$cluster" \
  --initial-cluster-state new \
  --initial-cluster-token "fuss-${seed}"

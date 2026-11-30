#!/bin/sh
# Write this node's OpenBao HCL, then replace the shell with `bao server`.
# Fuss expands the arguments. exec keeps the server as the process that owns
# its cluster sockets (per_node_owned).
#
# Node 0 is the only node with an initialize stanza. Nodes 1 and 2 wait until
# node 0's /v1/sys/health returns 200 before the first exec, so they retry_join
# a node that has already initialized instead of forming their own Raft cluster
# (openbao/openbao#2274). A later restart already has a raft directory and does
# not wait.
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
mode=${11}

case "$mode" in
  forward|no-standby) ;;
  *)
    echo "openbao: mode must be forward or no-standby" >&2
    exit 1
    ;;
esac

if [ "$i" != "0" ] && [ ! -d "$data_dir/raft" ]; then
  url="http://$client_0/v1/sys/health?standbyok=true"
  tries=0
  code=000
  while [ "$tries" -lt 80 ]; do
    code=$(curl -s -o /dev/null -w '%{http_code}' --max-time 1 "$url" || true)
    if [ "$code" = "200" ]; then
      break
    fi
    tries=$((tries + 1))
    sleep 0.25
  done
  if [ "$code" != "200" ]; then
    echo "openbao: node 0 health at $url not ready (last http $code)" >&2
    exit 1
  fi
fi

mkdir -p "$data_dir"
forward_line=""
standby_line=""
if [ "$mode" = "forward" ]; then
  forward_line="  consistency_missing_header_forward = true"
fi
if [ "$mode" = "no-standby" ]; then
  standby_line="disable_standby_reads = true"
fi

joins=""
n=0
while [ "$n" -le 2 ]; do
  if [ "$n" != "$i" ]; then
    eval addr=\$client_$n
    joins="$joins
  retry_join {
    leader_api_addr = \"http://$addr\"
  }"
  fi
  n=$((n + 1))
done

init=""
if [ "$i" = "0" ]; then
  init='
initialize "bootstrap" {
  request "enable-kv" {
    operation = "update"
    path = "sys/mounts/secret"
    data = {
      type = "kv"
      options = {
        version = "2"
      }
    }
  }
  request "workload-token" {
    operation = "update"
    path = "auth/token/create"
    data = {
      id = "fuss-root-token"
      policies = ["root"]
      no_parent = true
      ttl = "768h"
      display_name = "fuss"
    }
  }
}'
fi

cat > "$data_dir/bao.hcl" <<EOF
ui = false
disable_mlock = true
log_level = "warn"
$standby_line
api_addr = "http://$client_proxy"
cluster_addr = "https://$node_proxy"

listener "tcp" {
  address = "127.0.0.1:$client_port"
  cluster_address = "127.0.0.1:$port_cluster"
  tls_disable = 1
$forward_line
}

storage "raft" {
  path = "$data_dir/raft"
  node_id = "node_$i"
$joins
}

seal "static" {
  current_key_id = "fuss-openbao-lab"
  current_key = "ZnVzcy1vcGVuYmFvLXN0YXRpYy11bnNlYWwta2V5ISE="
}
$init
EOF

exec "$binary" server -config="$data_dir/bao.hcl"

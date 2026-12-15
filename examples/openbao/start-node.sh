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
#
# OPENBAO_SEAL_KEY_FILE, when set, is a 32-byte static unseal key outside the
# node data directory (so a crashfs power_cut remount can still unseal).
# OPENBAO_RAFT_TUNED=1 tightens Raft snapshots. A 12th argument is the trial
# directory; the process then publishes leader_node while it is active.
set -eu
if [ "${1-}" = --poll ]; then
  trial=$2 index=$3 http_port=$4 parent_pid=$5
  while kill -0 "$parent_pid" 2>/dev/null; do
    if curl -sf --max-time 1 "http://127.0.0.1:$http_port/v1/sys/health" >/dev/null; then
      tmp="$trial/leader_node.$$"
      printf 'node_%s\n' "$index" > "$tmp" && mv -f "$tmp" "$trial/leader_node"
    fi
    sleep 0.2
  done
  exit 0
fi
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
trial=${12-}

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
config_path="$data_dir/bao.hcl"
seal_key_line='  current_key = "ZnVzcy1vcGVuYmFvLXN0YXRpYy11bnNlYWwta2V5ISE="'
if [ -n "${OPENBAO_SEAL_KEY_FILE:-}" ]; then
  case "$OPENBAO_SEAL_KEY_FILE" in
    "$data_dir"|"$data_dir"/*)
      echo "openbao: seal key file must be outside the node data directory" >&2
      exit 1
      ;;
  esac
  mkdir -p "$(dirname "$OPENBAO_SEAL_KEY_FILE")"
  key_bytes=0
  if [ -f "$OPENBAO_SEAL_KEY_FILE" ]; then
    key_bytes=$(wc -c < "$OPENBAO_SEAL_KEY_FILE" | tr -d '[:space:]')
  fi
  if [ "$key_bytes" -ne 32 ]; then
    tmpkey="$(dirname "$OPENBAO_SEAL_KEY_FILE")/static.key.$i.$$"
    printf '%s' 'fuss-openbao-static-unseal-key!!' > "$tmpkey"
    mv -f "$tmpkey" "$OPENBAO_SEAL_KEY_FILE"
  fi
  seal_key_line="  current_key = \"file://${OPENBAO_SEAL_KEY_FILE}\""
  config_path="$(dirname "$OPENBAO_SEAL_KEY_FILE")/bao-node${i}.hcl"
fi
raft_tune=""
if [ "${OPENBAO_RAFT_TUNED:-}" = "1" ]; then
  raft_tune='
  performance_multiplier = 1
  snapshot_threshold = 64
  snapshot_interval = "2s"
  trailing_logs = 32'
fi
forward_line=""
standby_line=""
if [ "$mode" = "forward" ]; then
  forward_line="  consistency_missing_header_forward = true"
fi
if [ "$mode" = "no-standby" ]; then
  standby_line="disable_standby_reads = true"
fi
if [ "${OPENBAO_ENABLE_STANDBY_READS:-0}" = "1" ]; then
  standby_line="disable_standby_reads = false"
  forward_line=""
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

cat > "$config_path" <<EOF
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
$raft_tune
$joins
}

seal "static" {
  current_key_id = "fuss-openbao-lab"
$seal_key_line
}
$init
EOF

if [ -n "$trial" ]; then
  /bin/sh "$0" --poll "$trial" "$i" "$client_port" "$$" </dev/null >/dev/null 2>&1 &
fi
exec "$binary" server -config="$config_path"

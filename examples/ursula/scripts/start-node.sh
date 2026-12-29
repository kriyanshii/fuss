#!/bin/sh
# Write this node's TOML outside the WAL directory, start the HTTP
# read-back bridge, then replace the shell with ursula. Stdout and stderr
# stay attached so Fuss records them in node_*.log.
#
# Cluster plane listens on ${port} (peer-proxy upstream). Client plane
# listens on ${port_http}. The bridge listens on ${client_port} and is
# what client_via_proxy fronts. Peer url values are the inbound proxies.
#
# raft.wal.fsync comes from --fsync <never|always> after the peer
# addresses, or from URSULA_WAL_FSYNC, or defaults to never.
set -eu
i=$1
trial_dir=$2
data_dir=$3
binary=$4
port_cluster=$5
port_http=$6
port_admin=$7
client_port=$8
shift 8
proxy0=$1
proxy1=$2
proxy2=$3
client0=$4
client1=$5
client2=$6
shift 6

fsync=${URSULA_WAL_FSYNC:-never}
if [ "${1:-}" = "--fsync" ]; then
  if [ $# -lt 2 ]; then
    echo "examples/ursula: --fsync requires never or always" >&2
    exit 1
  fi
  fsync=$2
  shift 2
fi
if [ $# -ne 0 ]; then
  echo "examples/ursula: unexpected start-node argument: $1" >&2
  exit 1
fi
case "$fsync" in
  never|always) ;;
  *)
    echo "examples/ursula: raft.wal.fsync must be never or always, got: $fsync" >&2
    exit 1
    ;;
esac

mkdir -p "$data_dir"
printf '%s\n' "$port_http" > "$trial_dir/http_$i"

worker_bin=${URSULA_WORKER:-examples/ursula/bin/ursulaworker}
if [ ! -x "$worker_bin" ]; then
  echo "examples/ursula: build worker first: go build -o examples/ursula/bin/ursulaworker ./examples/ursula/cmd/ursulaworker" >&2
  exit 1
fi

node_id=$((i + 1))
cfg="$trial_dir/ursula-node${i}.toml"
cat > "$cfg" <<EOF
[server]
listen = "127.0.0.1:${port_http}"
cluster_listen = "127.0.0.1:${port_cluster}"
admin_listen = "127.0.0.1:${port_admin}"
cluster_id = "fuss-ursula"

[runtime]
core_count = 1

[raft]
node_id = ${node_id}
group_count = 16

[raft.wal]
path = "${data_dir}"
fsync = "${fsync}"

[storage.cold]
backend = "none"

[[raft.peers]]
node_id = 1
url = "http://${proxy0}"
client_url = "http://${client0}"

[[raft.peers]]
node_id = 2
url = "http://${proxy1}"
client_url = "http://${client1}"

[[raft.peers]]
node_id = 3
url = "http://${proxy2}"
client_url = "http://${client2}"
EOF

"$worker_bin" -http-bridge "127.0.0.1:${client_port}" -ursula "127.0.0.1:${port_http}" >/dev/null 2>"$trial_dir/http-bridge-${i}.log" &

exec "$binary" server --config "$cfg" --node-id "$node_id"

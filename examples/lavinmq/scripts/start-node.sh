#!/bin/sh
# Write this node's lavinmq.ini, start lavinmq, and bootstrap or join only while
# cluster_status still reports role pending. LavinMQ writes .raft_state on first
# start before bootstrap, so that file cannot decide membership. Restarts after
# kill_node or power_cut rejoin from disk.
# Control sockets stay in /tmp under the macOS 104-byte AF_UNIX limit.
#
# Arguments:
#   $1 node index
#   $2 data_dir
#   $3 lavinmq binary
#   $4 clustering bind port
#   $5 mgmt port
#   $6 metrics port
#   $7 AMQP client port
#   $8 this node's inbound peer proxy
#   $9 this node's client proxy
#   $10-$12 peer proxy addrs
#   $13 trial directory
#   $14 node 0 inbound peer proxy (join target)
set -eu

i=$1
data_dir=$2
binary=$3
port_cluster=$4
port_mgmt=$5
port_metrics=$6
client_port=$7
advertise=$8
client_advertise=$9
shift 9
p0=$1
p1=$2
p2=$3
trial_dir=$4
join_target=$5

: "${client_advertise}"
: "${p0}"
: "${p1}"
: "${p2}"

if [ ! -x "$binary" ]; then
  echo "examples/lavinmq: lavinmq binary not found: $binary" >&2
  exit 1
fi

ctl=""
bindir=$(dirname "$binary")
if [ -x "$bindir/lavinmqctl" ]; then
  ctl="$bindir/lavinmqctl"
elif command -v lavinmqctl >/dev/null 2>&1; then
  ctl=$(command -v lavinmqctl)
else
  echo "examples/lavinmq: lavinmqctl not found next to $binary or on PATH" >&2
  exit 1
fi

mkdir -p "$data_dir"
printf '%s\n' "$client_port" > "$trial_dir/amqp_$i"
printf '%s\n' "$port_mgmt" > "$trial_dir/mgmt_$i"
printf '%s\n' "$port_metrics" > "$trial_dir/metrics_$i"

hash=$(printf '%s' "$trial_dir" | cksum | awk '{printf "%08x", $1}')
sock="/tmp/lmq-${hash}-n${i}.sock"
rm -f "$sock"

proxy_port=${advertise##*:}
ini="$trial_dir/lavinmq-${i}.ini"
cat > "$ini" <<EOF
[main]
data_dir = ${data_dir}
sync = true
control_unix_path = ${sock}
metrics_http_bind = 127.0.0.1
metrics_http_port = ${port_metrics}

[amqp]
bind = 127.0.0.1
port = ${client_port}

[mqtt]
bind = 127.0.0.1
port = -1
tls_port = -1

[mgmt]
bind = 127.0.0.1
port = ${port_mgmt}

[clustering]
enabled = true
backend = builtin
password = fuss-cluster-secret
bind = 127.0.0.1
port = ${port_cluster}
advertised_uri = tcp://127.0.0.1:${proxy_port}?amqp=${client_port}&http=${port_mgmt}
EOF

"$binary" -c "$ini" &
pid=$!

cleanup() {
  if kill -0 "$pid" 2>/dev/null; then
    kill "$pid" 2>/dev/null || true
    wait "$pid" 2>/dev/null || true
  fi
  rm -f "$sock"
}
trap cleanup EXIT INT TERM

n=0
while [ ! -S "$sock" ]; do
  n=$((n + 1))
  if [ "$n" -gt 100 ]; then
    echo "examples/lavinmq: control socket $sock did not appear" >&2
    exit 1
  fi
  if ! kill -0 "$pid" 2>/dev/null; then
    echo "examples/lavinmq: lavinmq exited before the control socket appeared" >&2
    exit 1
  fi
  sleep 0.1
done

status=$("$ctl" --control-unix-path "$sock" --timeout=10 --format=json cluster_status)
case "$status" in
  *'"role":"pending"'*)
    if [ "$i" = "0" ]; then
      "$ctl" --control-unix-path "$sock" --timeout=15 bootstrap_cluster
    else
      joined=0
      n=0
      while [ "$n" -lt 40 ]; do
        if "$ctl" --control-unix-path "$sock" --timeout=15 join_cluster "$join_target"; then
          joined=1
          break
        fi
        n=$((n + 1))
        sleep 0.5
      done
      if [ "$joined" -ne 1 ]; then
        echo "examples/lavinmq: join_cluster $join_target failed" >&2
        exit 1
      fi
    fi
    ;;
esac

status=$("$ctl" --control-unix-path "$sock" --timeout=10 --format=json cluster_status)
case "$status" in
  *'"role":"follower"'*)
    ;;
  *'"leader":true'*)
    n=0
    until curl -sf -u guest:guest "http://127.0.0.1:${port_mgmt}/api/vhosts/%2F" >/dev/null; do
      n=$((n + 1))
      if [ "$n" -gt 50 ]; then
        echo "examples/lavinmq: vhost / did not become ready" >&2
        exit 1
      fi
      sleep 0.1
    done
    "$ctl" --control-unix-path "$sock" --timeout=10 add_user fuss fuss-pass || true
    "$ctl" --control-unix-path "$sock" --timeout=10 set_permissions fuss ".*" ".*" ".*"
    ;;
esac

wait "$pid"

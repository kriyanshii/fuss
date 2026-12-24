#!/bin/sh
# Write this node's nats.conf, start the HTTP read-back bridge, then replace
# the shell with nats-server. Fuss expands the arguments. The server process
# must be the one Fuss started, so peer sockets have a topology owner.
# The HTTP bridge stays in the same process group for kill_node / pause_node.
#
# cluster.listen is the proxy upstream. cluster.advertise is this node's
# inbound peer proxy, so other servers dial through Fuss.
# client_port is the HTTP bridge. NATS clients use ${port_nats}.
set -eu
i=$1
data_dir=$2
binary=$3
port_cluster=$4
port_monitor=$5
port_nats=$6
client_port=$7
advertise=$8
client_advertise=$9
shift 9
p0=$1
p1=$2
p2=$3

mkdir -p "$data_dir"
trial_dir=$(dirname "$data_dir")
printf '%s\n' "$port_monitor" > "$trial_dir/monitor_$i"
printf '%s\n' "$port_nats" > "$trial_dir/nats_$i"

worker_bin=${NATS_WORKER:-examples/nats/bin/natsworker}
if [ ! -x "$worker_bin" ]; then
  echo "examples/nats: build worker first: go build -o examples/nats/bin/natsworker ./examples/nats/worker" >&2
  exit 1
fi

routes=""
for p in "$p0" "$p1" "$p2"; do
  if [ -n "$p" ]; then
    routes="${routes}    nats://${p}
"
  fi
done

cat > "$data_dir/nats.conf" <<EOF
server_name: node${i}
listen: 127.0.0.1:${port_nats}
client_advertise: "127.0.0.1:${port_nats}"
http: "127.0.0.1:${port_monitor}"
jetstream {
  store_dir: "${data_dir}/jetstream"
}
cluster {
  name: "fuss-nats"
  listen: "127.0.0.1:${port_cluster}"
  advertise: "${advertise}"
  routes: [
${routes}  ]
}
EOF

# Fuss pipe_kv read-back is HTTP after workers stop. Bridge GET /kv/<key>
# to this node's NATS port. client_advertise above stays the NATS listen
# address; ${client_advertise} is unused for the bridge.
: "${client_advertise}"
"$worker_bin" -http-bridge "127.0.0.1:${client_port}" -endpoints "127.0.0.1:${port_nats}" -bucket fuss_kv -read-mode leader >/dev/null 2>"$data_dir/http-bridge.log" &

exec "$binary" -c "$data_dir/nats.conf"

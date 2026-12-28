#!/bin/sh
# Write this node's config outside $data_dir, start the HTTP read-back
# bridge on ${client_port}, then replace the shell with Bootstrap.
# Raft replication listens on ${port} (peer-proxy upstream). KvClient
# listens on ${port_service}. servers.properties lists inbound peer proxies.
set -eu
i=$1
trial_dir=$2
data_dir=$3
port_replicate=$4
port_service=$5
client_port=$6
proxy0=$7
proxy1=$8
proxy2=$9
shift 9
service0=$1
service1=$2
service2=$3

root=$(CDPATH= cd -- "$(dirname "$0")/.." && pwd)
JAVA=$(/bin/sh "$root/scripts/java-home.sh")
lib="$root/bin/lib"
if [ ! -f "$lib/dongting-dist-0.8-SNAPSHOT.jar" ]; then
  echo "examples/dongting: missing dist jars under $lib" >&2
  exit 1
fi

mkdir -p "$data_dir"
printf '%s\n' "$port_service" > "$trial_dir/service_$i"
printf '%s\n' "1,127.0.0.1:${service0};2,127.0.0.1:${service1};3,127.0.0.1:${service2}" > "$trial_dir/dongting_servers"

node_id=$((i + 1))
cfg="$trial_dir/dongting-node${i}.config.properties"
servers="$trial_dir/dongting-node${i}.servers.properties"
logs="$trial_dir/logs_$i"
mkdir -p "$logs"

cat > "$cfg" <<EOF
nodeId = ${node_id}
replicatePort = ${port_replicate}
servicePort = ${port_service}
electTimeout = 1500
heartbeatInterval = 700
dataDir = ${data_dir}
syncForce = true
EOF

cat > "$servers" <<EOF
servers = 1,${proxy0};2,${proxy1};3,${proxy2}
group.1.nodeIdOfMembers = 1,2,3
group.1.nodeIdOfObservers =
EOF

/bin/sh "$root/scripts/worker.sh" -http-bridge "127.0.0.1:${client_port}" -endpoints-dir "$trial_dir" \
  >/dev/null 2>"$trial_dir/http-bridge-${i}.log" &

exec "$JAVA" -Xms256m -Xmx256m \
  -DLOG_DIR="$logs" \
  --module-path "$lib" \
  --add-modules ALL-MODULE-PATH \
  --add-exports java.base/jdk.internal.misc=dongting.client \
  -m dongting.dist/com.github.dtprj.dongting.dist.Bootstrap \
  -c "$cfg" \
  -s "$servers"

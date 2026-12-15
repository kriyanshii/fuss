#!/bin/sh
# Write this trial's cluster config, start one coordinator on node 0, then
# replace the shell with `oxia server`. The data server process must be the
# one Fuss started, so its peer sockets have a topology owner (per_node_owned).
#
# The coordinator is not a topology node. Node 0 starts it in the background
# and holds a fifo write end across exec. When that process exits, the reader
# sees EOF and kills the coordinator. A later start of node 0 kills any pid
# still recorded and starts a coordinator against the same metadata directory.
set -eu
log_level=${OXIA_LOG_LEVEL:-warn}
i=$1
trial_dir=$2
data_dir=$3
binary=$4
port_internal=$5
client_port=$6
proxy0=$7
proxy1=$8
proxy2=$9
client0=${10}
client1=${11}
client2=${12}

mkdir -p "$data_dir"

if [ "$i" = "0" ]; then
  coord="$trial_dir/coordinator"
  mkdir -p "$coord"
  if [ -f "$coord/coordinator.pid" ]; then
    old=$(cat "$coord/coordinator.pid" 2>/dev/null || true)
    if [ -n "${old:-}" ]; then
      kill "$old" 2>/dev/null || true
    fi
  fi

  cat > "$coord/cluster.yaml" <<EOF
namespaces:
  - name: default
    initialShardCount: 1
    replicationFactor: 3
servers:
  - name: node0
    public: ${client0}
    internal: ${proxy0}
  - name: node1
    public: ${client1}
    internal: ${proxy1}
  - name: node2
    public: ${client2}
    internal: ${proxy2}
EOF

  cat > "$coord/coordinator.yaml" <<EOF
server:
  public:
    bindAddress: "127.0.0.1:0"
  internal:
    bindAddress: "127.0.0.1:0"
metadata:
  providerName: file
  file:
    dir: ${coord}
    configName: cluster.yaml
observability:
  metric:
    enabled: false
  log:
    level: ${log_level}
EOF

  "$binary" --log-level "$log_level" coordinator --sconfig "$coord/coordinator.yaml" >>"$coord/coordinator.log" 2>&1 &
  coord_pid=$!
  echo "$coord_pid" > "$coord/coordinator.pid"

  if [ -n "${OXIA_LEADER_FILE:-}" ]; then
    "$(dirname "$0")/resolve-leader.sh" --poll "$coord" "$OXIA_LEADER_FILE" "$$" </dev/null >/dev/null 2>&1 &
  fi

  life="$coord/life.fifo"
  rm -f "$life"
  mkfifo "$life"
  (
    cat "$life" >/dev/null || true
    kill "$coord_pid" 2>/dev/null || true
  ) &
  # Keep the write end in this process, which exec below turns into the server.
  exec 3>"$life"
fi

exec "$binary" --log-level "$log_level" server \
  --public-addr "127.0.0.1:${client_port}" \
  --internal-addr "127.0.0.1:${port_internal}" \
  --metrics-addr "127.0.0.1:0" \
  --data-dir "$data_dir/db" \
  --wal-dir "$data_dir/wal" \
  --db-cache-size-mb 16

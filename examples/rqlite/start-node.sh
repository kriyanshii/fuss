#!/bin/sh
set -eu

if [ "${1-}" = --poll ]; then
  trial=$2 index=$3 http_port=$4 parent_pid=$5
  while kill -0 "$parent_pid" 2>/dev/null; do
    if curl -fsS --max-time 1 "http://127.0.0.1:$http_port/status" |
      python3 -c 'import json,sys; sys.exit(json.load(sys.stdin)["store"]["raft"]["state"] != "Leader")'
    then
      tmp="$trial/leader_node.$$"
      printf 'node_%s\n' "$index" > "$tmp" && mv -f "$tmp" "$trial/leader_node"
    fi
    sleep 0.2
  done
  exit 0
fi

index=$1 data_dir=$2 binary=$3 raft_port=$4 http_port=$5
raft_adv=$6 http_adv=$7 join_addrs=$8 trial=${9-}
set -- -node-id "node_$index" -http-addr "127.0.0.1:$http_port" \
  -http-adv-addr "$http_adv" -raft-addr "127.0.0.1:$raft_port" \
  -raft-adv-addr "$raft_adv" -bootstrap-expect 3 -join "$join_addrs"

# Only the snapshot scenarios pass a ninth argument. The older partition
# scenario uses the server's original snapshot thresholds.
if [ -n "$trial" ]; then
  set -- "$@" -raft-log-level INFO -raft-snap "${RQLITE_RAFT_SNAP:-15}" -raft-snap-int "${RQLITE_RAFT_SNAP_INT:-1s}"
  if [ -n "${RQLITE_RAFT_SNAP_WAL_SIZE:-}" ]; then
    set -- "$@" -raft-snap-wal-size "$RQLITE_RAFT_SNAP_WAL_SIZE"
  fi
  /bin/sh "$0" --poll "$trial" "$index" "$http_port" "$$" </dev/null >/dev/null 2>&1 &
fi
exec "$binary" "$@" "$data_dir"

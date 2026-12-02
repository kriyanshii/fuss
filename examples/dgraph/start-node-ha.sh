#!/bin/sh
set -eu

i=$1
trial_dir=$2
data_dir=$3
binary=$4
raft_port=$5
client_port=$6
advertised=$7

offset=$((raft_port - 7080))
if [ "$client_port" -ne "$((8080 + offset))" ]; then
  echo "Dgraph's Raft and HTTP ports must share the same offset" >&2
  exit 1
fi

zero_rpc=$((5080 + offset))
zero_http=$((6080 + offset))
zero_dir="$trial_dir/zero-$i"
mkdir -p "$zero_dir"

# As in start-node.sh, Alpha owns the FIFO writer across exec. Each node has
# its own supervisor and lock, so EOF affects only its paired Zero.
life=$(mktemp -d "$trial_dir/zero-life-$i.XXXXXX")
mkfifo "$life/alpha"
exec 3<>"$life/alpha"
(
  exec 4<"$life/alpha" 3>&-
  rm "$life/alpha"
  rmdir "$life"

  running="$trial_dir/zero-$i-running"
  attempts=0
  until mkdir "$running" 2>/dev/null; do
    attempts=$((attempts + 1))
    if [ ! -d "$trial_dir" ] || [ "$attempts" -ge 50 ]; then
      echo "Dgraph Zero supervisor could not acquire $running" >&2
      exit 1
    fi
    sleep 0.1
  done
  trap 'rmdir "$running" 2>/dev/null || true' 0

  attempts=0
  while nc -z -w 1 127.0.0.1 "$zero_rpc" || nc -z -w 1 127.0.0.1 "$zero_http"; do
    attempts=$((attempts + 1))
    if [ "$attempts" -ge 30 ]; then
      echo "Dgraph Zero ports $zero_rpc and $zero_http must be free" >&2
      exit 1
    fi
    sleep 0.1
  done

  set -- zero --replicas=3 "--my=127.0.0.1:$zero_rpc" "--raft=idx=$((i + 1))" \
    "--port_offset=$offset" --bindall=false --telemetry=reports=false
  if [ "$i" -ne 0 ]; then
    set -- "$@" --peer=127.0.0.1:5080
  fi
  cd "$zero_dir"
  "$binary" "$@" 4<&- &
  zero_pid=$!

  cat <&4 >/dev/null || true
  kill -TERM "$zero_pid" 2>/dev/null || true
  attempts=0
  while kill -0 "$zero_pid" 2>/dev/null; do
    attempts=$((attempts + 1))
    if [ "$attempts" -ge 20 ]; then
      kill -KILL "$zero_pid" 2>/dev/null || true
      break
    fi
    sleep 0.1
  done
  wait "$zero_pid" 2>/dev/null || true
) &

# Keep the Alpha PID visible to the owner-aware peer proxies.
cd "$data_dir"
exec "$binary" alpha --zero=127.0.0.1:5080,127.0.0.1:5081,127.0.0.1:5082 \
  --my="$advertised" --port_offset="$offset" --bindall=false --telemetry=reports=false

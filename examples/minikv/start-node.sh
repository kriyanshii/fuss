#!/bin/sh
set -eu

index=$1
trial_dir=$2
data_dir=$3
coordinator=$4
raft_port=$5
client_port=$6
peers=$7
volume_http=$8
volume_grpc=$9
shift 9
coordinators="http://$1,http://$2,http://$3"
volume="$(dirname "$coordinator")/minikv-volume"
[ -x "$volume" ] || { echo "minikv-volume must be beside $coordinator" >&2; exit 1; }

# The coordinator keeps the FIFO writer across exec. Its paired volume
# stops on EOF, and the lock keeps an old and a new volume from overlapping.
life=$(mktemp -d "$trial_dir/volume-life-$index.XXXXXX")
mkfifo "$life/coordinator"
exec 3<>"$life/coordinator"
(
  exec 4<"$life/coordinator" 3>&-
  rm "$life/coordinator"
  rmdir "$life"

  running="$trial_dir/volume-$index-running"
  attempts=0
  until mkdir "$running" 2>/dev/null; do
    attempts=$((attempts + 1))
    if [ ! -d "$trial_dir" ] || [ "$attempts" -ge 50 ]; then
      echo "Minikv volume supervisor could not acquire $running" >&2
      exit 1
    fi
    sleep 0.1
  done
  trap 'rmdir "$running" 2>/dev/null || true' 0

  "$volume" serve --id "vol-$index" --bind "127.0.0.1:$volume_http" \
    --grpc "127.0.0.1:$volume_grpc" --data "$data_dir/volume/data" \
    --wal "$data_dir/volume/wal" --coordinators "$coordinators" \
    --heartbeat-ms 200 4<&- &
  volume_pid=$!
  cat <&4 >/dev/null || true
  kill -TERM "$volume_pid" 2>/dev/null || true
  wait "$volume_pid" 2>/dev/null || true
) &

cd "$trial_dir"
exec "$coordinator" serve --id "coord-$index" --bind "127.0.0.1:$client_port" \
  --grpc "127.0.0.1:$raft_port" --db "$data_dir/coordinator" \
  --peers "$peers" --replicas 3

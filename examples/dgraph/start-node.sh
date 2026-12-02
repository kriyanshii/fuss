#!/bin/sh
set -eu

i=$1
trial_dir=$2
data_dir=$3
binary=$4
raft_port=$5
client_port=$6
shift 6

offset=$((raft_port - 7080))
if [ "$client_port" -ne "$((8080 + offset))" ]; then
  echo "Dgraph's Raft and HTTP ports must share the same offset" >&2
  exit 1
fi

if [ "$i" = 0 ]; then
  advertised=$1
  zero_dir="$trial_dir/zero"
  mkdir -p "$zero_dir"

  # Take both ends before forking, so even an early Alpha exit closes the
  # writer without leaving a supervisor blocked opening the FIFO.
  life=$(mktemp -d "$trial_dir/zero-life.XXXXXX")
  mkfifo "$life/alpha"
  exec 3<>"$life/alpha"
  (
    exec 4<"$life/alpha" 3>&-
    rm "$life/alpha"
    rmdir "$life"

    # A replacement Alpha can start while the old Zero is still closing its WAL.
    running="$trial_dir/zero-running"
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

    # A previous trial can still be releasing the fixed Zero listeners.
    attempts=0
    while nc -z -w 1 127.0.0.1 5080 || nc -z -w 1 127.0.0.1 6080; do
      attempts=$((attempts + 1))
      if [ "$attempts" -ge 30 ]; then
        echo "Dgraph Zero ports 5080 and 6080 must be free" >&2
        exit 1
      fi
      sleep 0.1
    done

    cd "$zero_dir"
    "$binary" zero --replicas=3 --my=127.0.0.1:5080 --port_offset=0 \
      --bindall=false --telemetry=reports=false 4<&- &
    zero_pid=$!

    # Alpha owns the writer across exec. EOF also arrives after SIGKILL.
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
elif [ "$i" = 1 ]; then
  advertised=$2
else
  advertised=$3
fi

# Replace this process so Fuss can attribute peer sockets to the Alpha PID.
cd "$data_dir"
exec "$binary" alpha --zero=127.0.0.1:5080 --my="$advertised" \
  --port_offset="$offset" --bindall=false --telemetry=reports=false

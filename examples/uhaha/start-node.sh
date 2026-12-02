#!/bin/sh
set -eu

index=$1
trial_dir=$2
data_dir=$3
binary=$4
port=$5
advertise=$6
bootstrap=$7

set -- -a "127.0.0.1:$port" --advertise "$advertise" -n "$((index + 1))" -d "$data_dir" \
  --localtime --noopenreads

if [ "$index" -gt 0 ] && [ ! -f "$trial_dir/uhaha-ready-$index" ]; then
  # A fresh join exits if the bootstrap server cannot accept it. Serialize
  # joins behind the previous node's readiness. Restarts use persisted Raft.
  prior="$trial_dir/uhaha-ready-$((index - 1))"
  until [ -f "$prior" ]; do
    sleep 0.1
  done
  set -- "$@" -j "$bootstrap"
fi

exec "$binary" "$@"

#!/bin/sh
set -eu

index=$1
trial_dir=$2
data_dir=$3
binary=$4
raft_port=$5
redis_port=$6
bootstrap=$7

set -- --node-id "$((index + 1))" --log-path "$data_dir" \
  --address "127.0.0.1:$raft_port" --advertise-host 127.0.0.1 \
  --redis-bind-address 127.0.0.1 --redis-port "$redis_port"

if [ "$index" = 0 ] && [ ! -f "$trial_dir/cache-cat-ready-0" ]; then
  set -- "$@" --single true
else
  set -- "$@" --single false
  if [ ! -f "$trial_dir/cache-cat-ready-$index" ]; then
    # Give each fresh follower a chance to join before starting the next.
    prior="$trial_dir/cache-cat-ready-$((index - 1))"
    until [ -f "$prior" ]; do
      sleep 0.1
    done
    set -- "$@" --join "127.0.0.1:$bootstrap"
  fi
fi

exec "$binary" "$@"

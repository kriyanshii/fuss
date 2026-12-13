#!/bin/sh
# All writes go through the rqlite API. Only initial readiness primes snapshots.
set -eu
index=$1 target=127.0.0.1:$2 trial=${3-}
dir=$(CDPATH= cd -- "$(dirname "$0")" && pwd)
curl -fsS --max-time 2 "http://$target/readyz" >/dev/null
if [ "$index" = 0 ]; then
  if [ -z "$trial" ]; then
    python3 "$dir/kv_op.py" init "$target"
  elif [ ! -f "$trial/snapshot-ready" ]; then
    python3 "$dir/kv_op.py" init "$target"
    while ! curl -fsS --max-time 2 "http://$target/debug/vars" |
      python3 -c 'import json,sys; sys.exit(json.load(sys.stdin)["store"]["num_snapshots_incremental"] < 1)'
    do
      python3 "$dir/kv_op.py" prime "$target"
      sleep 0.05
    done
    touch "$trial/snapshot-ready"
  fi
fi
printf 'READY\n'

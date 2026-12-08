#!/bin/sh
# Fuss retries this until it prints READY or the ready timeout expires.
# /readyz is the local listen port. Node 0 creates kv once that returns 200.
set -e
i=$1
http_port=$2
dir=$(CDPATH= cd -- "$(dirname "$0")" && pwd)

curl -sf "http://127.0.0.1:${http_port}/readyz" >/dev/null
if [ "$i" = "0" ]; then
  python3 "$dir/kv_op.py" init "127.0.0.1:${http_port}"
fi
printf 'READY\n'

#!/bin/sh
# Ready when this node answers the stdlib worker ping.
# Node 0 creates the R=3 KV stream. Other nodes wait until STREAM.INFO sees it.
# Arguments: $1 node index, $2 nats client port, $3 monitor port, $4 worker binary, [$5 bucket]
set -eu
i=$1
nats_port=$2
port_monitor=$3
worker_bin=$4
bucket=${5:-fuss_kv}

if [ ! -x "$worker_bin" ]; then
  echo "examples/nats: build worker first: go build -o examples/nats/bin/natsworker ./examples/nats/worker" >&2
  exit 1
fi

curl -sf "http://127.0.0.1:${port_monitor}/jsz" >/dev/null
"$worker_bin" -endpoints "127.0.0.1:${nats_port}" -bucket "$bucket" -dial-timeout 2s -ping >/dev/null
if [ "$i" = "0" ]; then
  "$worker_bin" -endpoints "127.0.0.1:${nats_port}" -bucket "$bucket" -dial-timeout 5s -ensure-bucket >/dev/null
else
  "$worker_bin" -endpoints "127.0.0.1:${nats_port}" -bucket "$bucket" -dial-timeout 2s -wait-bucket >/dev/null
fi
printf 'READY\n'

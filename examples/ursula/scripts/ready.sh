#!/bin/sh
# Ready when this node's Ursula process answers /__ursula/ready and the
# HTTP bridge is listening. Node 0 creates the fusskv bucket.
# Arguments: $1 node index, $2 ursula http port, $3 client/bridge port, $4 worker binary
set -eu
i=$1
http_port=$2
client_port=$3
worker_bin=$4

if [ ! -x "$worker_bin" ]; then
  echo "examples/ursula: build worker first: go build -o examples/ursula/bin/ursulaworker ./examples/ursula/cmd/ursulaworker" >&2
  exit 1
fi

"$worker_bin" -ping "127.0.0.1:${http_port}" >/dev/null
curl -sf "http://127.0.0.1:${client_port}/__ursula/ready" >/dev/null
if [ "$i" = "0" ]; then
  curl -sf -X PUT "http://127.0.0.1:${http_port}/${bucket:-fusskv}" >/dev/null
fi
printf 'READY\n'

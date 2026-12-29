#!/bin/sh
# Ready when metrics answer, the AMQP worker can declare the durable queue,
# and node 0 has created that queue. Other nodes wait until declare succeeds.
# Arguments: $1 node index, $2 AMQP port, $3 metrics port, $4 worker binary
set -eu
i=$1
amqp_port=$2
metrics_port=$3
worker_bin=$4

if [ ! -x "$worker_bin" ]; then
  echo "examples/lavinmq: build worker first: go build -o examples/lavinmq/bin/lavinmqworker ./examples/lavinmq/cmd/lavinmqworker" >&2
  exit 1
fi

curl -sf "http://127.0.0.1:${metrics_port}/metrics" >/dev/null
if [ "$i" = "0" ]; then
  "$worker_bin" -endpoints "127.0.0.1:${amqp_port}" -dial-timeout 2s -ensure-queue >/dev/null
else
  "$worker_bin" -endpoints "127.0.0.1:${amqp_port}" -dial-timeout 2s -wait-queue >/dev/null
fi
printf 'READY\n'

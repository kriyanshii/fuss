#!/bin/sh
# Cluster-wide JetStream KV convergence probe.
# Reads Raft leaders from the three monitor ports and every acknowledged key
# from all three NATS client endpoints. Exits non-zero on an empty ack log,
# disagreeing leaders, lagging replicas, a missing key, or a payload mismatch.
# nats-server 2.12.1 followers omit meta_cluster.replicas; the worker still
# requires meta_cluster.leader and cluster_size on every monitor.
#
# Convergence (Fuss expands ${dir}):
#   $1 ack log path
#   $2 trial directory containing nats_0..2 and monitor_0..2
#      or comma-separated NATS client endpoints
#   $3 trial directory or comma-separated monitor addresses
set -eu

for arg in "$@"; do
  case "$arg" in
    *'${'*)
      echo "examples/nats: unexpanded placeholder in argument: $arg" >&2
      exit 1
      ;;
  esac
done

ack_log=${1:?ack log path}
endpoints=${2:?client endpoints or trial directory}
monitors=${3:?monitor addresses or trial directory}
bucket=${4:-fuss_kv}

if [ -d "$endpoints" ]; then
  n0=$(cat "$endpoints/nats_0")
  n1=$(cat "$endpoints/nats_1")
  n2=$(cat "$endpoints/nats_2")
  endpoints="127.0.0.1:${n0},127.0.0.1:${n1},127.0.0.1:${n2}"
fi

if [ -d "$monitors" ]; then
  m0=$(cat "$monitors/monitor_0")
  m1=$(cat "$monitors/monitor_1")
  m2=$(cat "$monitors/monitor_2")
  monitors="127.0.0.1:${m0},127.0.0.1:${m1},127.0.0.1:${m2}"
fi

worker_bin=${NATS_WORKER:-examples/nats/bin/natsworker}
if [ ! -x "$worker_bin" ]; then
  echo "examples/nats: build worker first: go build -o examples/nats/bin/natsworker ./examples/nats/worker" >&2
  exit 1
fi

exec "$worker_bin" \
  -verify-convergence \
  -ack-log "$ack_log" \
  -endpoints "$endpoints" \
  -monitors "$monitors" \
  -bucket "$bucket" \
  -read-mode leader

#!/bin/sh
# Post-heal / mid-run durability verification for dolt sql-server.
# Checks every acknowledged (k, v) append recorded outside data_dir is present in list_state.
#
# Convergence / manual:
#   $1 client port, $2 ack log path, $3 worker binary, [$4 extra flag]
# Mid-run run_command (Fuss does not expand ${dir} or ${client_port} in run_command argv):
#   $1 worker binary, [$2 extra flag]
#   client port comes from FUSS_TARGET_CLIENT_ADDR
#   ack log path is "$(dirname "$FUSS_TARGET_DATA_DIR")/acked_appends.txt"
set -eu

for arg in "$@"; do
  case "$arg" in
    *'${'*)
      echo "examples/dolt: unexpanded placeholder in argument: $arg" >&2
      exit 1
      ;;
  esac
done

client_port=""
ack_log=""
worker_bin=""
extra_flag=""

if [ $# -ge 1 ] && [ -x "$1" ]; then
  worker_bin=$1
  extra_flag=${2:-}
elif [ $# -ge 3 ]; then
  client_port=$1
  ack_log=$2
  worker_bin=$3
  extra_flag=${4:-}
else
  echo "examples/dolt: usage: verify-dolt-acks.sh [<client-port> <ack-log>] <doltworker> [-allow-empty-acks]" >&2
  exit 1
fi

if [ -z "$client_port" ]; then
  if [ -z "${FUSS_TARGET_CLIENT_ADDR:-}" ]; then
    echo "examples/dolt: FUSS_TARGET_CLIENT_ADDR is required when the client port is omitted" >&2
    exit 1
  fi
  client_port=${FUSS_TARGET_CLIENT_ADDR##*:}
fi

if [ -z "$ack_log" ]; then
  if [ -z "${FUSS_TARGET_DATA_DIR:-}" ]; then
    echo "examples/dolt: FUSS_TARGET_DATA_DIR is required when the ack log path is omitted" >&2
    exit 1
  fi
  ack_log="$(dirname "$FUSS_TARGET_DATA_DIR")/acked_appends.txt"
fi

if [ ! -x "$worker_bin" ]; then
  echo "examples/dolt: build worker first: go build -o examples/dolt/bin/doltworker ./examples/dolt/worker" >&2
  exit 1
fi

if [ -n "$extra_flag" ]; then
  exec "$worker_bin" \
    -host 127.0.0.1 \
    -port "$client_port" \
    -user root \
    -password "" \
    -database fuss_dolt \
    -dial-timeout 5s \
    -verify-acks "$ack_log" \
    "$extra_flag"
fi

exec "$worker_bin" \
  -host 127.0.0.1 \
  -port "$client_port" \
  -user root \
  -password "" \
  -database fuss_dolt \
  -dial-timeout 5s \
  -verify-acks "$ack_log"

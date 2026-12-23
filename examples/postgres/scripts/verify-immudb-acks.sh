#!/bin/sh
# Post-heal / mid-run durability verification for immudb --pgsql-server.
# Checks every acknowledged (k, v) append recorded outside data_dir is present in list_state.
#
# Convergence / manual:
#   $1 pgsql port (default 5432), $2 ack log path, $3 worker binary, [$4 extra flag]
# Mid-run run_command (Fuss does not expand ${dir} in run_command argv):
#   $1 pgsql port, $2 worker binary, [$3 extra flag]
#   ack log path is "$(dirname "$FUSS_TARGET_DATA_DIR")/acked_appends.txt"
set -eu

for arg in "$@"; do
  case "$arg" in
    *'${'*)
      echo "examples/postgres: unexpanded placeholder in argument: $arg" >&2
      exit 1
      ;;
  esac
done

pgsql_port=${1:-5432}
shift || true

ack_log=""
worker_bin=""
extra_flag=""

if [ $# -ge 1 ] && [ -x "$1" ]; then
  worker_bin=$1
  extra_flag=${2:-}
elif [ $# -ge 2 ]; then
  ack_log=$1
  worker_bin=$2
  extra_flag=${3:-}
else
  echo "examples/postgres: usage: verify-immudb-acks.sh <pgsql-port> [<ack-log>] <pgworker> [-allow-empty-acks]" >&2
  exit 1
fi

if [ -z "$ack_log" ]; then
  if [ -z "${FUSS_TARGET_DATA_DIR:-}" ]; then
    echo "examples/postgres: FUSS_TARGET_DATA_DIR is required when the ack log path is omitted" >&2
    exit 1
  fi
  ack_log="$(dirname "$FUSS_TARGET_DATA_DIR")/acked_appends.txt"
fi

if [ ! -x "$worker_bin" ]; then
  echo "examples/postgres: build worker first: go build -o examples/postgres/bin/pgworker ./examples/postgres/worker" >&2
  exit 1
fi

if [ -n "$extra_flag" ]; then
  exec "$worker_bin" \
    -dialect immudb \
    -host 127.0.0.1 \
    -port "$pgsql_port" \
    -dial-timeout 5s \
    -verify-acks "$ack_log" \
    "$extra_flag"
fi

exec "$worker_bin" \
  -dialect immudb \
  -host 127.0.0.1 \
  -port "$pgsql_port" \
  -dial-timeout 5s \
  -verify-acks "$ack_log"

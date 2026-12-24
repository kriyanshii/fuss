#!/bin/sh
# Cluster-wide 3-filer convergence probe.
# Reads every acknowledged key from all three filer HTTP endpoints and exits
# non-zero on an empty ack log, a missing key, or a payload mismatch.
#
# Convergence (Fuss expands ${dir}):
#   $1 ack log path
# Mid-run run_command (Fuss does not expand ${dir} in run_command argv):
#   no args; ack log is "$(dirname "$FUSS_TARGET_DATA_DIR")/acked_kv.txt"
# Filer addresses come from FUSS_ALL_CLIENT_ADDRS (direct bind addresses).
set -eu

for arg in "$@"; do
  case "$arg" in
    *'${'*)
      echo "examples/seaweedfs: unexpanded placeholder in argument: $arg" >&2
      exit 1
      ;;
  esac
done

allow_empty=0
if [ "${1:-}" = "-allow-empty-acks" ]; then
  allow_empty=1
  shift
fi

ack_log=${1:-}
if [ -z "$ack_log" ]; then
  if [ -z "${FUSS_TARGET_DATA_DIR:-}" ]; then
    echo "examples/seaweedfs: ack log path or FUSS_TARGET_DATA_DIR is required" >&2
    exit 1
  fi
  ack_log="$(dirname "$FUSS_TARGET_DATA_DIR")/acked_kv.txt"
fi

filers=${2:-${FUSS_ALL_CLIENT_ADDRS:-}}
if [ -z "$filers" ]; then
  echo "examples/seaweedfs: filer addresses or FUSS_ALL_CLIENT_ADDRS is required" >&2
  exit 1
fi

SCRIPT_DIR="$(cd "$(dirname "$0")" && pwd)"
worker_bin=${SEAWEEDFS_WORKER:-"$SCRIPT_DIR/../bin/seaweedworker"}
if [ ! -x "$worker_bin" ]; then
  echo "examples/seaweedfs: build worker first: go build -o examples/seaweedfs/bin/seaweedworker ./examples/seaweedfs/worker" >&2
  exit 1
fi

if [ "$allow_empty" = "1" ]; then
  exec "$worker_bin" -verify-convergence -ack-log "$ack_log" -filers "$filers" -allow-empty-acks
fi
exec "$worker_bin" -verify-convergence -ack-log "$ack_log" -filers "$filers"

#!/bin/sh
# Check GET and LIST for every StatusOK write in FUSS_HISTORY_PATH.
#   $1 trial directory
#   $2 Silo HTTP address
set -eu

for arg in "$@"; do
  case "$arg" in
    *'${'*)
      echo "examples/silo: unexpanded placeholder in argument: $arg" >&2
      exit 1
      ;;
  esac
done

trial_dir=${1:?trial directory}
endpoint=${2:?silo endpoint}
case "$endpoint" in
  *:*) ;;
  *) endpoint="127.0.0.1:${endpoint}" ;;
esac

hist=${FUSS_HISTORY_PATH:-}
if [ -z "$hist" ]; then
  echo "examples/silo: FUSS_HISTORY_PATH is empty" >> "$trial_dir/verify-errors.log"
  echo "examples/silo: FUSS_HISTORY_PATH is empty" >&2
  exit 1
fi

root=$(CDPATH= cd -- "$(dirname "$0")/.." && pwd)
worker="$root/bin/siloworker"
if [ ! -x "$worker" ]; then
  echo "examples/silo: missing $worker; run examples/silo/scripts/build-worker.sh" >> "$trial_dir/verify-errors.log"
  echo "examples/silo: missing $worker; run examples/silo/scripts/build-worker.sh" >&2
  exit 1
fi

if ! "$worker" \
  -verify-convergence \
  -endpoint "$endpoint" \
  -history "$hist" \
  -trial-dir "$trial_dir"; then
  exit 1
fi

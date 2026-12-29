#!/bin/sh
# Per-node convergence probe. Fuss runs this once per node and compares
# stdout. Reads StatusOK writes from FUSS_HISTORY_PATH and checks exact
# membership on this node's local service port.
#
#   $1 trial directory
#   $2 node index
set -eu

for arg in "$@"; do
  case "$arg" in
    *'${'*)
      echo "examples/dongting: unexpanded placeholder in argument: $arg" >&2
      exit 1
      ;;
  esac
done

trial_dir=${1:?trial directory}
i=${2:?node index}
hist=${FUSS_HISTORY_PATH:-}
if [ -z "$hist" ]; then
  echo "examples/dongting: FUSS_HISTORY_PATH is empty" >> "$trial_dir/verify-errors.log"
  echo "examples/dongting: FUSS_HISTORY_PATH is empty" >&2
  exit 1
fi

service_port=$(cat "$trial_dir/service_$i")
root=$(CDPATH= cd -- "$(dirname "$0")/.." && pwd)
if ! /bin/sh "$root/scripts/worker.sh" \
  -verify-convergence \
  -node-url "127.0.0.1:${service_port}" \
  -history "$hist" \
  -trial-dir "$trial_dir"; then
  exit 1
fi

#!/bin/sh
# Per-node convergence probe. Fuss runs this once per node and compares
# stdout. The probe reads StatusOK writes from FUSS_HISTORY_PATH and
# checks exact membership on this node's local Ursula HTTP port.
#
#   $1 trial directory
#   $2 node index
set -eu

for arg in "$@"; do
  case "$arg" in
    *'${'*)
      echo "examples/ursula: unexpanded placeholder in argument: $arg" >&2
      exit 1
      ;;
  esac
done

trial_dir=${1:?trial directory}
i=${2:?node index}
hist=${FUSS_HISTORY_PATH:-}
if [ -z "$hist" ]; then
  echo "examples/ursula: FUSS_HISTORY_PATH is empty" >> "$trial_dir/verify-errors.log"
  echo "examples/ursula: FUSS_HISTORY_PATH is empty" >&2
  exit 1
fi

http_port=$(cat "$trial_dir/http_$i")
worker_bin=${URSULA_WORKER:-examples/ursula/bin/ursulaworker}
if [ ! -x "$worker_bin" ]; then
  echo "examples/ursula: build worker first: go build -o examples/ursula/bin/ursulaworker ./examples/ursula/cmd/ursulaworker" >&2
  exit 1
fi

if ! "$worker_bin" \
  -verify-convergence \
  -node-url "127.0.0.1:${http_port}" \
  -history "$hist" \
  -trial-dir "$trial_dir"; then
  exit 1
fi

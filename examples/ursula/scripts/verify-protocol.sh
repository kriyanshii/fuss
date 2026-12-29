#!/bin/sh
# Suite 3 protocol oracle. Prints JSONL always-invariants for Fuss.
#   $1 trial directory (optional; default FUSS_TRIAL_DIR)
set -eu

for arg in "$@"; do
  case "$arg" in
    *'${'*)
      echo "examples/ursula: unexpanded placeholder in argument: $arg" >&2
      exit 1
      ;;
  esac
done

trial_dir=${1:-${FUSS_TRIAL_DIR:-}}
if [ -z "$trial_dir" ]; then
  echo "examples/ursula: trial directory is empty" >&2
  exit 1
fi

worker_bin=${URSULA_WORKER:-examples/ursula/bin/ursulaworker}
if [ ! -x "$worker_bin" ]; then
  echo "examples/ursula: build worker first: go build -o examples/ursula/bin/ursulaworker ./examples/ursula/cmd/ursulaworker" >&2
  exit 1
fi

exec "$worker_bin" -verify-protocol -trial-dir "$trial_dir"

#!/bin/sh
# Per-node Suite 3 convergence probe. Dumps protocol streams from this
# node's local Ursula HTTP port and prints a SHA-256 digest.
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

http_port=$(cat "$trial_dir/http_$i")
worker_bin=${URSULA_WORKER:-examples/ursula/bin/ursulaworker}
if [ ! -x "$worker_bin" ]; then
  echo "examples/ursula: build worker first: go build -o examples/ursula/bin/ursulaworker ./examples/ursula/cmd/ursulaworker" >&2
  exit 1
fi

if ! "$worker_bin" \
  -verify-protocol-convergence \
  -node-url "127.0.0.1:${http_port}" \
  -trial-dir "$trial_dir"; then
  exit 1
fi

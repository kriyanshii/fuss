#!/bin/sh
# Post-heal confirmed-publish probe.
# Reads StatusOK put/cas writes from FUSS_HISTORY_PATH, scans the durable
# queue without consuming it, and requires a fresh confirmed publish.
# Resolves lavinmqworker relative to this script, like examples/seaweedfs.
# Fuss runs this probe once per node, so lavinmqworker takes an exclusive
# flock on $trial_dir/.verify.lock to serialize scans.
# Fuss discards convergence stderr, so failures are also appended to
# $trial_dir/verify-errors.log.
set -eu

for arg in "$@"; do
  case "$arg" in
    *'${'*)
      echo "examples/lavinmq: unexpanded placeholder in argument: $arg" >&2
      exit 1
      ;;
  esac
done

SCRIPT_DIR="$(cd "$(dirname "$0")" && pwd)"
worker_bin=${LAVINMQ_WORKER:-"$SCRIPT_DIR/../bin/lavinmqworker"}

endpoints_dir=${1:-}
if [ -z "$endpoints_dir" ]; then
  echo "examples/lavinmq: trial directory is required" >&2
  exit 1
fi

fail() {
  reason=$1
  ts=$(date -u +"%Y-%m-%dT%H:%M:%SZ")
  printf '%s %s\n' "$ts" "$reason" >> "$endpoints_dir/verify-errors.log"
  echo "$reason" >&2
  exit 1
}

if [ ! -x "$worker_bin" ]; then
  fail "examples/lavinmq: build worker first: go build -o examples/lavinmq/bin/lavinmqworker ./examples/lavinmq/cmd/lavinmqworker"
fi

if [ -z "${FUSS_HISTORY_PATH:-}" ]; then
  fail "examples/lavinmq: FUSS_HISTORY_PATH is required"
fi

allow=""
if [ "${2:-}" = "-allow-empty-acks" ]; then
  allow="-allow-empty-acks"
fi

errfile="$endpoints_dir/verify-stderr.$$"
if ! "$worker_bin" \
  -verify-convergence \
  -endpoints-dir "$endpoints_dir" \
  -lock-file "$endpoints_dir/.verify.lock" \
  $allow 2>"$errfile"; then
  reason=$(cat "$errfile" 2>/dev/null || true)
  rm -f "$errfile"
  if [ -z "$reason" ]; then
    reason="examples/lavinmq: verify-convergence failed with empty stderr"
  fi
  fail "$reason"
fi
rm -f "$errfile"

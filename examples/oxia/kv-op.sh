#!/bin/sh
# One Oxia client operation for exec_op.
# Exit 0 and print the raw value on a successful get.
# Exit 0 with empty stdout when the key is absent (Porcupine absent read).
# A connection, timeout, or leader-unavailable error on put sleeps until Fuss
# cancels the command, which applyExecOp records as info. The same errors on
# get exit 1, which applyExecOp records as fail. Any other non-zero exit is fail.
set -u
op=$1
target=$2
key=${3-}
value=${4-}
script_dir=$(CDPATH= cd -- "$(dirname "$0")" && pwd)
oxia_bin=${OXIA_BIN:-$script_dir/oxia}

out=$(mktemp)
err=$(mktemp)
trap 'rm -f "$out" "$err"' EXIT

transport_err() {
  grep -E -i -q 'context deadline exceeded|context canceled|deadline exceeded|connection refused|connection reset|broken pipe|i/o timeout|timeout|no route to host|unavailable|node is not leader|not initialized|failed to retrieve the initial list of shard assignments|server preface|resource unavailable|transport is closing' "$1"
}

hold_for_info() {
  cat "$err" >&2
  # Short sleeps so a killed shell does not leave one long sleep behind.
  # Fuss cancels this command at workload.timeout and records info.
  i=0
  while [ "$i" -lt 150 ]; do
    i=$((i + 1))
    sleep 0.2
  done
  exit 1
}

client() {
  "$oxia_bin" --log-level error client --request-timeout 1500ms -a "$target" "$@"
}

if [ "$op" = "ready" ]; then
  if ! client put fuss-ready READY >"$out" 2>"$err"; then
    cat "$err" >&2
    exit 1
  fi
  if ! client get fuss-ready >"$out" 2>"$err"; then
    cat "$err" >&2
    exit 1
  fi
  if [ "$(cat "$out")" != "READY" ]; then
    echo "oxia ready: get returned [$(cat "$out")]" >&2
    exit 1
  fi
  printf 'READY\n'
  exit 0
fi

if [ "$op" = "put" ]; then
  if client put "$key" "$value" >"$out" 2>"$err"; then
    exit 0
  fi
  if transport_err "$err"; then
    hold_for_info
  fi
  cat "$err" >&2
  exit 1
fi

if [ "$op" != "get" ]; then
  echo "oxia: unknown op $op" >&2
  exit 1
fi

if client get "$key" >"$out" 2>"$err"; then
  cat "$out"
  exit 0
fi
if grep -F -q 'key not found' "$err"; then
  exit 0
fi
if transport_err "$err"; then
  cat "$err" >&2
  exit 1
fi
cat "$err" >&2
exit 1

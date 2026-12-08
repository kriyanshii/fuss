#!/bin/sh
# One rqlite KV operation for exec_op.
# Put exits 0 only for HTTP 200 with no error key. Any other put outcome
# sleeps until Fuss cancels the command, which applyExecOp records as info:
# a dropped response may still have committed.
# Get exits 0 and prints the value. An HTTP 200 with no error and no row
# prints nothing (absent). Any get error exits 1 with an empty stdout so
# Porcupine does not see a successful empty read.
op=$1
target=$2
key=$3
value=$4
dir=$(CDPATH= cd -- "$(dirname "$0")" && pwd)

out=$(mktemp)
trap 'rm -f "$out"' EXIT

python3 "$dir/kv_op.py" "$op" "$target" "$key" "$value" >"$out"
rc=$?
if [ "$rc" -eq 0 ]; then
  cat "$out"
  exit 0
fi
if [ "$op" = "put" ]; then
  i=0
  while [ "$i" -lt 150 ]; do
    i=$((i + 1))
    sleep 0.2
  done
fi
exit 1

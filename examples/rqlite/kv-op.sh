#!/bin/sh
set -eu
# The legacy four-argument GET includes an unused value. Its published
# interface used strong reads. New exec_op scenarios pass both value and old.
if [ "$1" = get ] && [ "$#" = 4 ]; then
  export RQLITE_READ_LEVEL="${RQLITE_READ_LEVEL:-strong}"
fi
exec python3 "$(dirname "$0")/kv_op.py" "$@"

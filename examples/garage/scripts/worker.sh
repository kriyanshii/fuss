#!/bin/sh
# Launch the pipe_kv worker. Extra args are passed through.
set -eu
root=$(CDPATH= cd -- "$(dirname "$0")/.." && pwd)
worker="$root/bin/garageworker"
if [ ! -x "$worker" ]; then
  echo "examples/garage: missing $worker; run examples/garage/scripts/build-worker.sh" >&2
  exit 1
fi
exec "$worker" "$@"

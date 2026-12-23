#!/bin/sh
# Readiness probe for dolt sql-server using the pure-stdlib doltworker binary.
# Arguments: $1 client port, $2 worker binary, [$3 data directory].
# When FUSS_BOOTSTRAP_SYNC=1, the first successful ready creates fuss_dolt and
# list_state and recursively fsyncs $3 so initial directory entries are durable
# before faults. A marker in the trial directory (parent of $3) keeps later
# restarts from re-running that bootstrap sync.
set -eu

client_port=${1:?client port}
worker_bin=${2:?worker binary}
data_dir=${3:-}

if [ ! -x "$worker_bin" ]; then
  echo "examples/dolt: build worker first: go build -o examples/dolt/bin/doltworker ./examples/dolt/worker" >&2
  exit 1
fi

"$worker_bin" \
  -host 127.0.0.1 \
  -port "$client_port" \
  -user root \
  -password "" \
  -database "" \
  -dial-timeout 2s \
  -ping

if [ "${FUSS_BOOTSTRAP_SYNC:-}" = "1" ]; then
  if [ -z "$data_dir" ]; then
    echo "examples/dolt: FUSS_BOOTSTRAP_SYNC=1 requires the data directory argument" >&2
    exit 1
  fi
  trial_dir=$(dirname "$data_dir")
  marker="${trial_dir}/.fuss-bootstrap-sync-done"
  if [ ! -f "$marker" ]; then
    "$worker_bin" \
      -host 127.0.0.1 \
      -port "$client_port" \
      -user root \
      -password "" \
      -database fuss_dolt \
      -dial-timeout 5s \
      -init-schema
    "$worker_bin" -sync-tree "$data_dir"
    touch "$marker"
  fi
fi

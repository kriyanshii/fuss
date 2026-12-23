#!/bin/sh
# Readiness probe for immudb --pgsql-server using the pure-stdlib pgworker binary.
# Arguments: $1 pgsql port (default 5432), $2 worker binary, [$3 data directory].
# When FUSS_BOOTSTRAP_SYNC=1, the first successful ready creates list_state and
# recursively fsyncs $3 so initial directory entries are durable before faults.
# A marker in the trial directory (parent of $3) keeps later restarts from
# re-running that bootstrap sync.
set -eu

pgsql_port=${1:-5432}
worker_bin=${2:?worker binary}
data_dir=${3:-}

if [ ! -x "$worker_bin" ]; then
  echo "examples/postgres: build worker first: go build -o examples/postgres/bin/pgworker ./examples/postgres/worker" >&2
  exit 1
fi

"$worker_bin" \
  -dialect immudb \
  -host 127.0.0.1 \
  -port "$pgsql_port" \
  -dial-timeout 2s \
  -ping

if [ "${FUSS_BOOTSTRAP_SYNC:-}" = "1" ]; then
  if [ -z "$data_dir" ]; then
    echo "examples/postgres: FUSS_BOOTSTRAP_SYNC=1 requires the data directory argument" >&2
    exit 1
  fi
  trial_dir=$(dirname "$data_dir")
  marker="${trial_dir}/.fuss-bootstrap-sync-done"
  if [ ! -f "$marker" ]; then
    "$worker_bin" \
      -dialect immudb \
      -host 127.0.0.1 \
      -port "$pgsql_port" \
      -dial-timeout 5s \
      -init-schema
    "$worker_bin" -sync-tree "$data_dir"
    touch "$marker"
  fi
fi

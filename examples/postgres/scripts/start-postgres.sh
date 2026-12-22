#!/bin/sh
# Initialize a fresh PostgreSQL cluster inside $data_dir and exec postgres on 127.0.0.1:$client_port.
# Arguments: $1 data directory, $2 client port, $3 trial directory, $4 postgres binary (${binary} / -target).
set -eu

data_dir=${1:?node data directory}
client_port=${2:?client port}
trial_dir=${3:?trial directory}
passed=${4:-}

pg_bin=${passed:-}
if [ -z "$pg_bin" ] || [ ! -x "$pg_bin" ]; then
  pg_bin=${POSTGRES_BIN:-}
fi
if [ -z "$pg_bin" ] || [ ! -x "$pg_bin" ]; then
  pg_bin=$(command -v postgres 2>/dev/null || true)
fi
if [ -z "$pg_bin" ] || [ ! -x "$pg_bin" ]; then
  echo "examples/postgres: postgres binary not found. Pass -target /path/to/postgres or set POSTGRES_BIN." >&2
  exit 1
fi

pg_dir=$(dirname "$pg_bin")
initdb_bin="${pg_dir}/initdb"
if [ ! -x "$initdb_bin" ]; then
  initdb_bin=$(command -v initdb 2>/dev/null || true)
fi
if [ -z "$initdb_bin" ] || [ ! -x "$initdb_bin" ]; then
  echo "examples/postgres: initdb binary not found beside $pg_bin or on PATH." >&2
  exit 1
fi

if [ ! -f "${data_dir}/PG_VERSION" ]; then
  auth_mode=${POSTGRES_AUTH:-trust}
  if [ "$auth_mode" = "trust" ]; then
    "$initdb_bin" -D "$data_dir" -U postgres --auth=trust --encoding=UTF8 --no-locale \
      >"${trial_dir}/initdb.log" 2>&1
  else
    pwfile="${trial_dir}/.pgpass_init"
    printf '%s\n' "${PGPASSWORD:-postgres}" >"$pwfile"
    chmod 600 "$pwfile"
    "$initdb_bin" -D "$data_dir" -U postgres --auth="$auth_mode" --pwfile="$pwfile" --encoding=UTF8 --no-locale \
      >"${trial_dir}/initdb.log" 2>&1
    rm -f "$pwfile"
  fi
fi

exec "$pg_bin" \
  -D "$data_dir" \
  -h 127.0.0.1 \
  -p "$client_port" \
  -c listen_addresses=127.0.0.1 \
  -c unix_socket_directories= \
  -c max_connections=64

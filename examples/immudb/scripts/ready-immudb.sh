#!/bin/sh
# Readiness probe for immudb crashfs probes. Verifies gRPC Health returns OK and,
# on initial startup only, opens defaultdb and fsyncs the initial bootstrap tree
# (immudb.identifier, systemdb, defaultdb, <data_dir>) before warmup begins.
set -eu
client_port=${1:?client port}
data_dir=${2:?node data directory}
trial_dir=${3:?trial directory}
immuop_bin=${4:?immuop binary}

body=$("$immuop_bin" health "127.0.0.1:${client_port}")

marker="${trial_dir}/bootstrap.synced"
if [ ! -f "$marker" ]; then
  "$immuop_bin" init-bootstrap "127.0.0.1:${client_port}" "$data_dir"
  touch "$marker"
fi

printf '%s\n' "$body"

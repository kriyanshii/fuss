#!/bin/sh
# Readiness probe for Probe B (positive control). Verifies /health returns OK and,
# on initial startup only, creates preexisting-bucket via S3 CreateBucket and fsyncs
# both <data_dir>/preexisting-bucket and <data_dir> before warmup begins.
set -eu
client_port=${1:?client port}
data_dir=${2:?node data directory}
trial_dir=${3:?trial directory}
s3op_bin=${4:?s3op binary}

body=$(curl -fsS --connect-timeout 1 --max-time 2 "http://127.0.0.1:${client_port}/health")

marker="${trial_dir}/preexisting.initialized"
if [ ! -f "$marker" ]; then
  "$s3op_bin" init-preexisting \
    "http://127.0.0.1:${client_port}" \
    "$data_dir" \
    "${ROOT_ACCESS_KEY_ID}" \
    "${ROOT_SECRET_ACCESS_KEY}"
  touch "$marker"
fi

printf '%s\n' "$body"

#!/bin/sh
# Connect the 3-node Garage cluster, assign layout, create bucket test and
# an S3 key, wait for admin GET /health to return 200, then fsync each
# node's metadata_dir and data_dir so crashfs treats bootstrap writes as
# durable.
# Arguments: $1 trial dir, $2 garage binary.
set -eu
dir=${1:?trial directory}
binary=${2:?garage binary}
creds="$dir/garage-s3.env"
lock="$dir/garage-bootstrap.lock"
donef="$dir/garage-bootstrap.done"

if [ -f "$donef" ]; then
  exit 0
fi

# One bootstrap at a time. Other ready probes wait for the done marker.
if ! mkdir "$lock" 2>/dev/null; then
  n=0
  while [ "$n" -lt 180 ]; do
    if [ -f "$donef" ]; then
      exit 0
    fi
    n=$((n + 1))
    sleep 1
  done
  echo "examples/garage: bootstrap lock held too long" >&2
  exit 1
fi
trap 'rmdir "$lock" 2>/dev/null || true' EXIT

if [ -f "$donef" ]; then
  exit 0
fi

wait_cli() {
  cfg=$1
  n=0
  while [ "$n" -lt 90 ]; do
    if "$binary" -c "$cfg" node id >/dev/null 2>&1; then
      return 0
    fi
    n=$((n + 1))
    sleep 1
  done
  echo "examples/garage: garage CLI not ready for $cfg" >&2
  return 1
}

retry() {
  n=0
  max=$1
  shift
  while [ "$n" -lt "$max" ]; do
    if "$@"; then
      return 0
    fi
    n=$((n + 1))
    sleep 1
  done
  return 1
}

i=0
while [ "$i" -lt 3 ]; do
  cfg=$(cat "$dir/cfg-$i")
  wait_cli "$cfg"
  i=$((i + 1))
done

cfg0=$(cat "$dir/cfg-0")
cfg1=$(cat "$dir/cfg-1")
cfg2=$(cat "$dir/cfg-2")
id0=$("$binary" -c "$cfg0" node id -q)
id1=$("$binary" -c "$cfg1" node id -q)
id2=$("$binary" -c "$cfg2" node id -q)

# node id -q prints <id>@<addr>. Connect every node so layout apply
# does not race ahead of cluster membership.
retry 30 "$binary" -c "$cfg1" node connect "$id0"
retry 30 "$binary" -c "$cfg2" node connect "$id0"
retry 30 "$binary" -c "$cfg0" node connect "$id1"
retry 30 "$binary" -c "$cfg0" node connect "$id2"
retry 30 "$binary" -c "$cfg1" node connect "$id2"

node_only() {
  printf '%s\n' "$1" | cut -d@ -f1
}

# Distinct zones z0, z1, z2 with 1G capacity. Assign is idempotent enough
# to retry if a previous ready probe already staged roles.
retry 30 "$binary" -c "$cfg0" layout assign -z z0 -c 1G "$(node_only "$id0")"
retry 30 "$binary" -c "$cfg0" layout assign -z z1 -c 1G "$(node_only "$id1")"
retry 30 "$binary" -c "$cfg0" layout assign -z z2 -c 1G "$(node_only "$id2")"

if ! "$binary" -c "$cfg0" layout show 2>/dev/null | grep -q 'Current cluster layout version: 1'; then
  retry 30 "$binary" -c "$cfg0" layout apply --version 1
fi

if ! "$binary" -c "$cfg0" bucket info test >/dev/null 2>&1; then
  retry 60 "$binary" -c "$cfg0" bucket create test
fi

if [ ! -f "$creds" ]; then
  n=0
  key_out=""
  while [ "$n" -lt 30 ]; do
    if key_out=$("$binary" -c "$cfg0" key create fuss-garage-key 2>/dev/null); then
      break
    fi
    n=$((n + 1))
    sleep 1
  done
  access=$(printf '%s\n' "$key_out" | awk '/Key ID:/ { print $3 }')
  secret=$(printf '%s\n' "$key_out" | awk '/Secret key:/ { print $3 }')
  if [ -z "$access" ] || [ -z "$secret" ]; then
    echo "examples/garage: failed to parse key create output:" >&2
    printf '%s\n' "$key_out" >&2
    exit 1
  fi
  umask 077
  cat > "$creds" <<EOF
GARAGE_ACCESS_KEY=$access
GARAGE_SECRET_KEY=$secret
EOF
fi

access=$(awk -F= '/^GARAGE_ACCESS_KEY=/ { print $2 }' "$creds")
retry 30 "$binary" -c "$cfg0" bucket allow --read --write test --key "$access"

# crashfs treats a write as durable only after FUSE fsync of the file and
# fsyncdir of its parent. Garage v2.6.0 writes node_key, cluster_layout,
# data_layout, and data/garage-marker without those calls, so bootstrap
# fsyncs each metadata_dir and data_dir before ready returns. python3 is
# used because POSIX sh has no fsync builtin.
fsync_tree() {
  root=$1
  python3 - "$root" <<'PY'
import os, sys
root = sys.argv[1]
files = []
dirs = []
for dirpath, dirnames, filenames in os.walk(root):
    dirs.append(dirpath)
    for name in filenames:
        path = os.path.join(dirpath, name)
        if os.path.isfile(path) and not os.path.islink(path):
            files.append(path)
for path in files:
    fd = os.open(path, os.O_RDONLY)
    try:
        os.fsync(fd)
    finally:
        os.close(fd)
for path in reversed(dirs):
    fd = os.open(path, os.O_RDONLY)
    try:
        os.fsync(fd)
    finally:
        os.close(fd)
parent = os.path.dirname(root.rstrip("/"))
if parent:
    fd = os.open(parent, os.O_RDONLY)
    try:
        os.fsync(fd)
    finally:
        os.close(fd)
PY
}

admin0=$(cat "$dir/admin-0")
n=0
while [ "$n" -lt 90 ]; do
  code=$(curl -sS -o /dev/null -w '%{http_code}' --connect-timeout 1 --max-time 2 "http://127.0.0.1:${admin0}/health" || true)
  if [ "$code" = "200" ]; then
    i=0
    while [ "$i" -lt 3 ]; do
      cfg=$(cat "$dir/cfg-$i")
      meta=$(awk -F' = ' '/^metadata_dir[[:space:]]*=/ { gsub(/"/, "", $2); print $2; exit }' "$cfg")
      data=$(awk -F' = ' '/^data_dir[[:space:]]*=/ { gsub(/"/, "", $2); print $2; exit }' "$cfg")
      if [ -z "$meta" ] || [ ! -d "$meta" ]; then
        echo "examples/garage: missing metadata_dir for node $i" >&2
        exit 1
      fi
      if [ -z "$data" ] || [ ! -d "$data" ]; then
        echo "examples/garage: missing data_dir for node $i" >&2
        exit 1
      fi
      if ! fsync_tree "$meta"; then
        echo "examples/garage: bootstrap fsync failed for $meta" >&2
        exit 1
      fi
      if ! fsync_tree "$data"; then
        echo "examples/garage: bootstrap fsync failed for $data" >&2
        exit 1
      fi
      i=$((i + 1))
    done
    : > "$donef"
    exit 0
  fi
  n=$((n + 1))
  sleep 1
done
echo "examples/garage: admin /health did not return 200" >&2
exit 1

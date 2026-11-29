#!/bin/sh
# Exit 0 only when this node sees a master leader and all three volume servers.
# Node 0 also runs the only filer, so its probe checks filer /healthz.
# Fuss retries the command until the ready timeout.
set -e
i=$1
dir=$2
port_master=$3
client_port=$4

status=$(curl -sf "http://127.0.0.1:${port_master}/cluster/status") || exit 1
printf '%s\n' "$status" | grep -q '"Leader"' || exit 1
if [ "$i" = "0" ]; then
  curl -sf "http://127.0.0.1:${client_port}/healthz" >/dev/null || exit 1
fi

vols=$(curl -sf "http://127.0.0.1:${port_master}/vol/status") || exit 1
k=0
while [ "$k" -lt 3 ]; do
  vp=$(cat "$dir/volume_$k")
  printf '%s\n' "$vols" | grep -q ":${vp}" || exit 1
  k=$((k + 1))
done
printf 'READY\n'

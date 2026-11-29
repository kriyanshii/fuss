#!/bin/sh
# Publish this node's master and volume ports, then replace the shell with weed.
# Fuss expands the arguments before this script runs. A node's template only
# sees its own ports, so the other masters' HTTP and gRPC ports come from files.
# The tenth argument is read after shift: POSIX sh does not expand $10.
set -e
i=$1
dir=$2
data_dir=$3
binary=$4
port_master=$5
port_master_grpc=$6
port_volume=$7
port_volume_grpc=$8
port_filer_grpc=$9
shift 9
client_port=$1

printf '%s %s\n' "$port_master" "$port_master_grpc" > "$dir/master_$i"
printf '%s\n' "$port_volume" > "$dir/volume_$i"
k=0
while [ "$k" -lt 3 ]; do
  tries=0
  while [ ! -s "$dir/master_$k" ] || [ ! -s "$dir/volume_$k" ]; do
    tries=$((tries + 1))
    if [ "$tries" -gt 100 ]; then
      echo "seaweedfs: port file $k missing" >&2
      exit 1
    fi
    sleep 0.05
  done
  k=$((k + 1))
done

peers=""
k=0
while [ "$k" -lt 3 ]; do
  set -- $(cat "$dir/master_$k")
  if [ -n "$peers" ]; then
    peers="$peers,"
  fi
  peers="${peers}127.0.0.1:$1.$2"
  k=$((k + 1))
done

mkdir -p "$data_dir/volume" "$data_dir/master"
# One filer. Its metadata is a local leveldb2 under this node's master dir.
# The other two processes are master and volume only, so a kill of them does
# not restart a second metadata store that the scored filer would subscribe to.
filer=false
if [ "$i" = "0" ]; then
  filer=true
fi
exec "$binary" server \
  -ip=127.0.0.1 \
  -ip.bind=127.0.0.1 \
  -dir="$data_dir/volume" \
  -master=true \
  -master.port="$port_master" \
  -master.port.grpc="$port_master_grpc" \
  -master.peers="$peers" \
  -master.dir="$data_dir/master" \
  -master.defaultReplication=001 \
  -master.telemetry=false \
  -volume=true \
  -volume.port="$port_volume" \
  -volume.port.grpc="$port_volume_grpc" \
  -filer="$filer" \
  -filer.port="$client_port" \
  -filer.port.grpc="$port_filer_grpc" \
  -filer.localSocket="$data_dir/filer.sock"

#!/bin/sh
set -eu

binary=$1
trial=$2
node=$3
data=$4
peer_port=$5
client_port=$6
client_proxy=$7
election_port=$8
health_port=$9
shift 9

case "$node" in
    0) advertise_peer=$1 ;;
    1) advertise_peer=$2 ;;
    2) advertise_peer=$3 ;;
    *) exit 2 ;;
esac

certs=${FUSS_NETSY_CERTS:?set FUSS_NETSY_CERTS to the absolute dev certificate directory}
command -v etcdctl >/dev/null
command -v curl >/dev/null
command -v jq >/dev/null
export AWS_ENDPOINT_URL=${FUSS_NETSY_S3_ENDPOINT:-http://127.0.0.1:4566}
case "$AWS_ENDPOINT_URL" in
    http://127.0.0.1:*) ;;
    *) echo "expected a dedicated loopback S3 endpoint" >&2; exit 2 ;;
esac
unset AWS_ENDPOINT_URL_S3 AWS_SESSION_TOKEN
export AWS_S3_USE_PATH_STYLE=true AWS_ACCESS_KEY_ID=test AWS_SECRET_ACCESS_KEY=test AWS_REGION=us-east-1

export NETSY_NODE_ID=dev-node-$((node + 1))
export NETSY_DATA_DIR="$data"
export NETSY_BIND_CLIENT="127.0.0.1:$client_port" NETSY_ADVERTISE_CLIENT="$client_proxy"
export NETSY_BIND_PEER="127.0.0.1:$peer_port" NETSY_ADVERTISE_PEER="$advertise_peer"
export NETSY_BIND_ELECTION="127.0.0.1:$election_port" NETSY_ADVERTISE_ELECTION="127.0.0.1:$election_port"
export NETSY_BIND_HEALTH="127.0.0.1:$health_port"
export NETSY_TLS_CA_CERT="$certs/ca.crt"
export NETSY_TLS_SERVER_CERT="$certs/$NETSY_NODE_ID/server.crt"
export NETSY_TLS_SERVER_KEY="$certs/$NETSY_NODE_ID/server.key"
export NETSY_TLS_CLIENT_CERT="$certs/$NETSY_NODE_ID/peer.crt"
export NETSY_TLS_CLIENT_KEY="$certs/$NETSY_NODE_ID/peer.key"

# The trial name is unique even when seed numbers repeat.
prefix=$(basename "$trial")
export NETSY_CONFIG="$trial/netsy-$node.json"
cat > "$NETSY_CONFIG" <<CONFIG
{
  "cluster_id": "dev-cluster",
  "storage": {
    "provider": "s3",
    "bucket_name": "netsy-dev",
    "key_prefix": "$prefix",
    "class": "STANDARD",
    "encryption": "provider-managed"
  },
  "heartbeat_interval": "1s",
  "elector": {
    "degradation_count": 2,
    "deregistration_timeout": "3m",
    "primary_prior_timeout": "5s"
  },
  "replication": {
    "quorum": -1,
    "degradation_count": 2,
    "chunk_buffer": {"threshold_size_mb": 4, "threshold_age": "1m"}
  },
  "compaction_interval": "5m"
}
CONFIG

printf '%s\n' "$health_port" > "$trial/health-port-$node"
# On first boot, wait for the previous node to complete registration.
# Restarts must also work when that node is down.
started="$trial/started-$node"
if [ "$node" -ne 0 ] && [ ! -f "$started" ]; then
    previous="$trial/health-port-$((node - 1))"
    attempt=0
    until [ -s "$previous" ] &&
        previous_port=$(cat "$previous") &&
        curl -fsS --max-time 1 "http://127.0.0.1:$previous_port/health" >/dev/null 2>&1
    do
        attempt=$((attempt + 1))
        if [ "$attempt" -ge 50 ]; then
            echo "Netsy predecessor did not become healthy on first boot" >&2
            exit 1
        fi
        sleep 1
    done
fi
touch "$started"
exec "$binary"

#!/bin/sh
# Ready when this node accepts a metadata RPC and is in the fuss-ready ISR.
# Fuss sets FUSS_NODE_ID (node_0, node_1, node_2) on the ready probe when
# all_nodes_ready is enabled. The scenario env sets FUSS_CLIENT_ADDR to
# 127.0.0.1:${client_port}, the address this process binds.
set -eu
if [ -z "${FUSS_NODE_ID:-}" ] || [ -z "${FUSS_CLIENT_ADDR:-}" ]; then
  echo "liftbridge ready: FUSS_NODE_ID and FUSS_CLIENT_ADDR are required" >&2
  exit 1
fi
exec "${LIFTCLI:-/tmp/liftcli}" ready

#!/bin/sh
# Replace this shell with rqlited so the Raft sockets belong to the server.
# -raft-addr is the process listen port. Peers dial -raft-adv-addr, the
# inbound proxy, so isolate_node cuts Raft and leaves client HTTP up.
# -http-adv-addr is the client proxy; a follower 301 names that address.
# -join is every node's Raft proxy address, including this node's.
# v10.8.1 counts a bootstrap only after each voter has been notified,
# and the notifying set has to include this node. A node with no -join
# bootstraps itself as a one-node cluster and ignores -bootstrap-expect.
# An http:// join address is rejected.
# ${data_dir} is the store directory. The Raft store is bbolt and needs
# MAP_SHARED mmap, which crashfs rejects, so this script is not paired
# with topology.crash_fs.
set -e
i=$1
data_dir=$2
binary=$3
raft_port=$4
http_port=$5
raft_adv=$6
http_adv=$7
join_addrs=$8

mkdir -p "$data_dir"
exec "$binary" \
  -node-id "node_${i}" \
  -http-addr "127.0.0.1:${http_port}" \
  -http-adv-addr "$http_adv" \
  -raft-addr "127.0.0.1:${raft_port}" \
  -raft-adv-addr "$raft_adv" \
  -bootstrap-expect 3 \
  -join "$join_addrs" \
  "$data_dir"

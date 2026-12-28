#!/bin/sh
# Ready when this node's service port answers a linearizable get.
# Arguments: $1 node index, $2 trial directory
set -eu
i=$1
trial_dir=$2
root=$(CDPATH= cd -- "$(dirname "$0")/.." && pwd)
/bin/sh "$root/scripts/worker.sh" -ping-cluster -endpoints-dir "$trial_dir" >/dev/null
printf 'READY\n'

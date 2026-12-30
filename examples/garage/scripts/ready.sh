#!/bin/sh
# Print READY when this node's admin GET /health returns 200.
# Node 0 bootstraps the cluster once all three CLIs answer.
# Arguments: $1 node index, $2 trial dir, $3 admin port, $4 garage binary.
set -eu
i=${1:?node index}
dir=${2:?trial directory}
admin_port=${3:?admin port}
binary=${4:?garage binary}

if [ "$i" = "0" ]; then
  /bin/sh "$(dirname "$0")/bootstrap.sh" "$dir" "$binary"
fi

code=$(curl -sS -o /dev/null -w '%{http_code}' --connect-timeout 1 --max-time 2 "http://127.0.0.1:${admin_port}/health" || true)
if [ "$code" = "200" ]; then
  echo READY
  exit 0
fi
exit 1

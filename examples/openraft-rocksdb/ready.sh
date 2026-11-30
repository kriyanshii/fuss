#!/bin/sh
# Bootstrap a 3-node cluster once, then only check /readiness on later calls.
# Node 0 is the only node that calls /init, /add-learner, and
# /change-membership. A fuss-bootstrapped file stops a restart from sending
# /init again.
set -eu
i=$1
data_dir=$2
client_port=$3
client_0=$4
client_1=$5
client_2=$6
raft_0=$7
raft_1=$8
raft_2=$9
api_0=${10}
api_1=${11}
api_2=${12}

base="http://127.0.0.1:$client_port"
mark="$data_dir/fuss-bootstrapped"

wait_up() {
  url=$1
  tries=0
  while [ "$tries" -lt 120 ]; do
    if curl -sf --max-time 1 "$url" >/dev/null; then
      return 0
    fi
    tries=$((tries + 1))
    sleep 0.25
  done
  echo "openraft: $url did not answer" >&2
  return 1
}

sees_leader() {
  body=$1
  if [ -z "$body" ]; then
    return 1
  fi
  if printf '%s' "$body" | grep -q '"leader":null'; then
    return 1
  fi
  printf '%s' "$body" | grep -q '"is_leader":'
}

post() {
  path=$1
  json=$2
  body=$(curl -sf --max-time 5 -X POST "$base$path" \
    -H 'Content-Type: application/json' \
    -d "$json") || {
    echo "openraft: POST $path failed" >&2
    return 1
  }
  if printf '%s' "$body" | grep -q '"Err"'; then
    echo "openraft: POST $path returned $body" >&2
    return 1
  fi
  printf '%s\n' "$body"
}

wait_up "$base/readiness"

if [ -f "$mark" ] || [ "$i" != "0" ]; then
  tries=0
  while [ "$tries" -lt 120 ]; do
    body=$(curl -sf --max-time 1 "$base/readiness" || true)
    if sees_leader "$body"; then
      printf '%s\nREADY\n' "$body"
      exit 0
    fi
    tries=$((tries + 1))
    sleep 0.25
  done
  echo "openraft: node $i did not see a leader" >&2
  exit 1
fi

wait_up "http://$client_1/readiness"
wait_up "http://$client_2/readiness"

post /init "[[${i},{\"raft_addr\":\"$raft_0\",\"data\":\"$api_0\"}]]" >/dev/null
post /add-learner "{\"node_id\":1,\"api_addr\":\"$api_1\",\"raft_addr\":\"$raft_1\"}" >/dev/null
post /add-learner "{\"node_id\":2,\"api_addr\":\"$api_2\",\"raft_addr\":\"$raft_2\"}" >/dev/null
post /change-membership '[0,1,2]' >/dev/null

tries=0
while [ "$tries" -lt 120 ]; do
  body=$(curl -sf --max-time 1 "$base/readiness" || true)
  if sees_leader "$body"; then
    touch "$mark"
    printf '%s\nREADY\n' "$body"
    exit 0
  fi
  tries=$((tries + 1))
  sleep 0.25
done
echo "openraft: node 0 did not become leader after membership change" >&2
exit 1

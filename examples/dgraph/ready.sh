#!/bin/sh
set -eu

i=$1
schema_ready="$2/schema-ready"
alpha="http://$3"
shift 3

if [ "$i" = 0 ] && [ ! -f "$schema_ready" ]; then
  # Check the registered Raft addresses so readiness also verifies proxy wiring.
  curl --noproxy '*' -fsS --max-time 2 http://127.0.0.1:6080/state |
    jq -e --arg a "$1" --arg b "$2" --arg c "$3" '
      .groups["1"].members | to_entries | map(.value) |
      (map(.addr) | sort) == ([$a, $b, $c] | sort) and any(.leader == true)
    ' >/dev/null
  curl --noproxy '*' -fsS --max-time 2 --data-binary 'k: string @index(exact) @upsert .
v: string .' "$alpha/alter" |
    jq -e '.data.code == "Success"' >/dev/null
  touch "$schema_ready"
fi

[ -f "$schema_ready" ]
curl --noproxy '*' -fsS --max-time 2 -H 'Content-Type: application/dql' \
  --data-binary '{ q(func: eq(k, "fuss-ready")) { v } }' "$alpha/query" |
  jq -e '.data.q | type == "array"' >/dev/null
echo READY

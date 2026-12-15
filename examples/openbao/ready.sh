#!/bin/sh
# Ready when this node's health body is initialized and Raft lists all three
# nodes as voters. Followers forward the configuration read to the active node.
port=$1
index=$2
health=$(curl -sf --connect-timeout 2 --max-time 5 "http://127.0.0.1:${port}/v1/sys/health?standbyok=true") || exit 1
printf '%s\n' "$health"
cfg=$(curl -sf --connect-timeout 2 --max-time 5 -H "X-Vault-Token: fuss-root-token" "http://127.0.0.1:${port}/v1/sys/storage/raft/configuration") || exit 1
printf '%s' "$cfg" | python3 -c '
import json, sys
me = sys.argv[1]
doc = json.load(sys.stdin)
servers = doc.get("data", {}).get("config", {}).get("servers") or []
voters = [s for s in servers if s.get("voter") is True]
ok = len(voters) >= 3 and any(s.get("node_id") == me and s.get("voter") is True for s in servers)
raise SystemExit(0 if ok else 1)
' "node_${index}"

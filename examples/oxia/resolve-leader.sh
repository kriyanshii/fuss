#!/usr/bin/env bash
# Resolve the current Oxia shard leader to a zero-based node index (0..N-1).
#
# Usage:
#   resolve-leader.sh <coord_dir|status_file|http_url> [node_file] [namespace] [shard]
#   resolve-leader.sh --poll <coord_dir|status_file|http_url> <node_file> <parent_pid> [namespace] [shard]
#
# Reads Oxia's coordinator cluster-status.json (which Oxia writes as YAML or JSON)
# or fetches status from an HTTP endpoint (with bounded curl timeouts).
# In one-shot mode, writes only the integer node index (0, 1, or 2) to node_file
# (or prints it to stdout if node_file is omitted) and exits non-zero if no
# leader is elected or reachable.
# In --poll mode, refreshes node_file atomically while parent_pid is alive.
set -euo pipefail

resolve_once() {
  local source=$1
  local namespace=${2:-default}
  local shard=${3:-0}
  local payload=""
  local cluster_yaml=""

  case "$source" in
    http://*|https://*)
      if ! payload="$(curl -sf --connect-timeout 2 --max-time 5 "$source")"; then
        echo "oxia resolve-leader: failed to fetch status from $source" >&2
        return 1
      fi
      ;;
    *)
      local status_file="$source"
      if [[ -d "$source" ]]; then
        status_file="${source}/cluster-status.json"
        if [[ -f "${source}/cluster.yaml" ]]; then
          cluster_yaml="${source}/cluster.yaml"
        fi
      else
        local sibling_yaml
        sibling_yaml="$(dirname "$source")/cluster.yaml"
        if [[ -f "$sibling_yaml" ]]; then
          cluster_yaml="$sibling_yaml"
        fi
      fi
      if [[ ! -f "$status_file" ]]; then
        echo "oxia resolve-leader: status file not found: $status_file" >&2
        return 1
      fi
      payload="$(cat "$status_file")"
      ;;
  esac

  if [[ -z "$payload" ]]; then
    echo "oxia resolve-leader: empty status payload from $source" >&2
    return 1
  fi

  printf '%s' "$payload" | python3 -c '
import json
import re
import sys

ns = sys.argv[1]
want_shard = sys.argv[2]
cluster_yaml = sys.argv[3]
raw_text = sys.stdin.read()

def parse_leader_from_doc(doc):
    namespaces = doc.get("namespaces") or {}
    if not isinstance(namespaces, dict):
        return None, f"namespace {ns!r} not present in cluster status"
    ns_doc = namespaces.get(ns)
    if not isinstance(ns_doc, dict):
        return None, f"namespace {ns!r} not present in cluster status"
    shards = ns_doc.get("shards") or {}
    if not isinstance(shards, dict) or not shards:
        return None, f"no shards present in namespace {ns!r}"
    shard_doc = shards.get(str(want_shard))
    if shard_doc is None and str(want_shard).isdigit():
        shard_doc = shards.get(int(want_shard))
    if not isinstance(shard_doc, dict):
        for key in sorted(shards.keys(), key=lambda k: (0, int(k)) if str(k).isdigit() else (1, str(k))):
            if isinstance(shards[key], dict):
                shard_doc = shards[key]
                break
    if not isinstance(shard_doc, dict):
        return None, f"shard {want_shard!r} not found in namespace {ns!r}"
    leader = shard_doc.get("leader")
    if not isinstance(leader, dict):
        return None, f"no leader elected for {ns}/{want_shard}"
    return leader, ""

def parse_leader_from_yaml_lines(text):
    # Minimal indentation-based parser for Oxia cluster-status.json (YAML)
    # when PyYAML is not installed.
    stack = []  # list of (indent, key)
    leader = {}
    in_leader = False
    leader_indent = None
    in_want_ns = False
    in_want_shard = False
    first_shard = None
    for raw in text.splitlines():
        if not raw.strip() or raw.lstrip().startswith("#"):
            continue
        indent = len(raw) - len(raw.lstrip(" "))
        stripped = raw.strip()
        if in_leader and indent <= leader_indent:
            in_leader = False
            if leader:
                break
        if in_leader:
            if ":" in stripped and not stripped.startswith("- "):
                k, v = stripped.split(":", 1)
                leader[k.strip()] = v.strip().strip("\"").strip("\x27")
            continue
        if stripped.startswith("- "):
            continue
        if ":" not in stripped:
            continue
        key, val = stripped.split(":", 1)
        key = key.strip().strip("\"").strip("\x27")
        val = val.strip()
        while stack and stack[-1][0] >= indent:
            stack.pop()
        stack.append((indent, key))
        path = [k for _, k in stack]
        if len(path) >= 2 and path[0] == "namespaces":
            in_want_ns = (path[1] == ns)
            if in_want_ns and len(path) >= 4 and path[2] == "shards":
                cur_shard = path[3]
                if first_shard is None:
                    first_shard = cur_shard
                in_want_shard = (cur_shard == str(want_shard) or (str(want_shard) == "0" and cur_shard == first_shard))
                if in_want_shard and len(path) == 5 and path[4] == "leader" and val == "":
                    in_leader = True
                    leader_indent = indent
                    leader = {}
    if leader:
        return leader, ""
    return None, f"no leader elected for {ns}/{want_shard}"

leader = None
err = ""
stripped_payload = raw_text.lstrip()
if stripped_payload.startswith("{"):
    try:
        doc = json.loads(raw_text)
        leader, err = parse_leader_from_doc(doc)
    except Exception as exc:
        err = f"invalid status JSON: {exc}"
else:
    parsed = None
    try:
        import yaml  # type: ignore
        parsed = yaml.safe_load(raw_text)
    except Exception:
        parsed = None
    if isinstance(parsed, dict):
        leader, err = parse_leader_from_doc(parsed)
    else:
        leader, err = parse_leader_from_yaml_lines(raw_text)

if not isinstance(leader, dict):
    sys.stderr.write(f"oxia resolve-leader: {err}\n")
    raise SystemExit(1)

# Parse optional cluster.yaml servers list to map public/internal/name -> index.
servers = []
if cluster_yaml:
    try:
        with open(cluster_yaml, "r", encoding="utf-8") as fh:
            in_servers = False
            cur = None
            for raw in fh:
                line = raw.rstrip("\r\n")
                stripped = line.strip()
                if not stripped or stripped.startswith("#"):
                    continue
                if not line.startswith(" ") and not line.startswith("\t"):
                    in_servers = stripped == "servers:"
                    cur = None
                    continue
                if not in_servers:
                    continue
                if stripped.startswith("- "):
                    cur = {}
                    servers.append(cur)
                    stripped = stripped[2:].strip()
                if cur is not None and ":" in stripped:
                    k, v = stripped.split(":", 1)
                    cur[k.strip()] = v.strip().strip("\"").strip("\x27")
    except OSError:
        servers = []

leader_name = str(leader.get("name") or "").strip()
leader_pub = str(leader.get("public") or "").strip()
leader_int = str(leader.get("internal") or "").strip()

idx = None
for i, srv in enumerate(servers):
    if leader_name and srv.get("name") == leader_name:
        idx = i
        break
    if leader_int and srv.get("internal") == leader_int:
        idx = i
        break
    if leader_pub and srv.get("public") == leader_pub:
        idx = i
        break

if idx is None and leader_name:
    m = re.fullmatch(r"(?:node[_-]?)?(\d+)", leader_name)
    if m:
        idx = int(m.group(1))

if idx is None or idx < 0:
    sys.stderr.write(f"oxia resolve-leader: could not map leader {leader!r} to node index\n")
    raise SystemExit(1)
if servers and idx >= len(servers):
    sys.stderr.write(f"oxia resolve-leader: leader index {idx} outside 0..{len(servers)-1}\n")
    raise SystemExit(1)

sys.stdout.write(f"{idx}\n")
' "$namespace" "$shard" "$cluster_yaml"
}

write_atomic() {
  local target=$1
  local value=$2
  local dir
  dir="$(dirname "$target")"
  mkdir -p "$dir"
  local tmp="${target}.tmp.$$"
  printf '%s\n' "$value" > "$tmp"
  mv -f "$tmp" "$target"
}

if [[ "${1:-}" == "--poll" ]]; then
  if [[ $# -lt 4 ]]; then
    echo "usage: $0 --poll <source> <node_file> <parent_pid> [namespace] [shard]" >&2
    exit 2
  fi
  source=$2
  node_file=$3
  parent_pid=$4
  namespace=${5:-default}
  shard=${6:-0}
  while kill -0 "$parent_pid" 2>/dev/null; do
    if idx="$(resolve_once "$source" "$namespace" "$shard" 2>/dev/null)"; then
      write_atomic "$node_file" "$idx" || true
    fi
    sleep 0.2
  done
  exit 0
fi

if [[ $# -lt 1 ]]; then
  echo "usage: $0 <coord_dir|status_file|http_url> [node_file] [namespace] [shard]" >&2
  exit 2
fi

source=$1
node_file=${2:-}
namespace=${3:-default}
shard=${4:-0}

idx="$(resolve_once "$source" "$namespace" "$shard")"
if [[ -n "$node_file" ]]; then
  write_atomic "$node_file" "$idx"
else
  printf '%s\n' "$idx"
fi

#!/usr/bin/env bash
# Generate a fresh single-node Raft snapshot ("Cluster A") for
# openbao-snapshot-restore-rejoin.yaml using the same static unseal key and
# bootstrap root token (fuss-root-token) as examples/openbao/start-node.sh.
# Run within 24 hours of the fuss sweep so Cluster A and Cluster B share the
# same TLS keyring rotation window.
set -euo pipefail

SNAP_PATH="${1:-/tmp/openbao-foreign-cluster.snap}"
SNAP_TOKEN_PATH="${SNAP_PATH}.token"
SCRIPT_DIR="$(cd "$(dirname "$0")" && pwd)"

if [[ -n "${BAO_BIN:-}" ]]; then
  BAO="$BAO_BIN"
elif [[ -x "${SCRIPT_DIR}/bao" ]]; then
  BAO="${SCRIPT_DIR}/bao"
else
  BAO="$(command -v bao)"
fi

if [[ -z "$BAO" || ! -x "$BAO" ]]; then
  echo "make-foreign-snapshot: bao binary not found (set BAO_BIN or place examples/openbao/bao)" >&2
  exit 1
fi

TMP_DIR="$(mktemp -d "${TMPDIR:-/tmp}/openbao-foreign-snap.XXXXXX")"
BAO_PID=""
cleanup() {
  if [[ -n "$BAO_PID" ]] && kill -0 "$BAO_PID" 2>/dev/null; then
    kill "$BAO_PID" 2>/dev/null || true
    wait "$BAO_PID" 2>/dev/null || true
  fi
  rm -rf "$TMP_DIR"
}
trap cleanup EXIT INT TERM

read -r API_PORT CLUSTER_PORT <<EOF
$(python3 -c '
import socket
socks = []
ports = []
for _ in range(2):
    s = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    s.bind(("127.0.0.1", 0))
    ports.append(s.getsockname()[1])
    socks.append(s)
for s in socks:
    s.close()
print(ports[0], ports[1])
')
EOF

mkdir -p "${TMP_DIR}/raft"
cat > "${TMP_DIR}/bao.hcl" <<EOF
ui = false
disable_mlock = true
log_level = "warn"
api_addr = "http://127.0.0.1:${API_PORT}"
cluster_addr = "https://127.0.0.1:${CLUSTER_PORT}"

listener "tcp" {
  address = "127.0.0.1:${API_PORT}"
  cluster_address = "127.0.0.1:${CLUSTER_PORT}"
  tls_disable = 1
}

storage "raft" {
  path = "${TMP_DIR}/raft"
  node_id = "foreign_node_0"
}

seal "static" {
  current_key_id = "fuss-openbao-lab"
  current_key = "ZnVzcy1vcGVuYmFvLXN0YXRpYy11bnNlYWwta2V5ISE="
}

initialize "bootstrap" {
  request "enable-kv" {
    operation = "update"
    path = "sys/mounts/secret"
    data = {
      type = "kv"
      options = {
        version = "2"
      }
    }
  }
  request "workload-token" {
    operation = "update"
    path = "auth/token/create"
    data = {
      id = "fuss-root-token"
      policies = ["root"]
      no_parent = true
      ttl = "768h"
      display_name = "fuss"
    }
  }
}
EOF

"$BAO" server -config="${TMP_DIR}/bao.hcl" >"${TMP_DIR}/bao.log" 2>&1 &
BAO_PID=$!

API_ADDR="http://127.0.0.1:${API_PORT}"
READY=0
for _ in $(seq 1 80); do
  if ! kill -0 "$BAO_PID" 2>/dev/null; then
    echo "make-foreign-snapshot: throwaway bao exited early:" >&2
    cat "${TMP_DIR}/bao.log" >&2
    exit 1
  fi
  CODE="$(curl -s -o /dev/null -w '%{http_code}' --max-time 1 "${API_ADDR}/v1/sys/health" || true)"
  if [[ "$CODE" == "200" ]]; then
    READY=1
    break
  fi
  sleep 0.25
done

if [[ "$READY" != "1" ]]; then
  echo "make-foreign-snapshot: throwaway bao did not become ready:" >&2
  cat "${TMP_DIR}/bao.log" >&2
  exit 1
fi

curl -sf --max-time 5 \
  -H "X-Vault-Token: fuss-root-token" \
  -H "Content-Type: application/json" \
  -d '{"data":{"v":"foreign-cluster-seed"}}' \
  "${API_ADDR}/v1/secret/data/foreign-origin" >/dev/null

mkdir -p "$(dirname "$SNAP_PATH")"
TMP_SNAP="${SNAP_PATH}.tmp.$$"
BAO_ADDR="$API_ADDR" BAO_TOKEN="fuss-root-token" \
  "$BAO" operator raft snapshot save "$TMP_SNAP"
mv -f "$TMP_SNAP" "$SNAP_PATH"
printf 'fuss-root-token\n' > "${SNAP_TOKEN_PATH}.tmp.$$"
mv -f "${SNAP_TOKEN_PATH}.tmp.$$" "$SNAP_TOKEN_PATH"

echo "saved foreign snapshot: $SNAP_PATH (token: $SNAP_TOKEN_PATH)"

#!/bin/sh
# One exec_op against t4's etcd v3 JSON gateway.
# Range leaves serializable unset, so the read is linearizable.
# Reads always exit 1 on failure or timeout. Mutating writes exit 1 on definite
# pre-connect / pre-commit rejections and exit ${FUSS_INFO_EXIT_CODE:-120} with
# a short diagnostic tag on stderr when the outcome is indeterminate.
set -eu
target=$1
op=$2
key=$3
value=${4-}
old=${5-}
INFO_EXIT=${FUSS_INFO_EXIT_CODE:-120}

case "$op" in
    get) url="http://${target}/v3/kv/range" ;;
    put) url="http://${target}/v3/kv/put" ;;
    cas) url="http://${target}/v3/kv/txn" ;;
    *) exit 2 ;;
esac
req=$(mktemp)
resp=$(mktemp)
cleanup() { rm -f "$req" "$resp"; }
trap cleanup EXIT
OP=$op KEY=$key VALUE=$value OLD=$old python3 - "$req" <<'PY'
import base64, json, os, sys
op = os.environ["OP"]
key = base64.b64encode(os.environ["KEY"].encode()).decode()
value = base64.b64encode(os.environ["VALUE"].encode()).decode()
old = base64.b64encode(os.environ["OLD"].encode()).decode()
if op == "put":
    body = {"key": key, "value": value}
elif op == "get":
    body = {"key": key, "serializable": False}
elif op == "cas":
    body = {
        "compare": [{
            "key": key,
            "result": "EQUAL",
            "target": "VALUE",
            "value": old,
        }],
        "success": [{"request_put": {"key": key, "value": value}}],
    }
else:
    sys.exit(2)
with open(sys.argv[1], "w", encoding="utf-8") as f:
    json.dump(body, f)
PY
set +e
code=$(curl -sS --max-time 2 -o "$resp" -w '%{http_code}' \
    -H 'Content-Type: application/json' --data-binary @"$req" "$url" 2>/dev/null)
curl_status=$?
set -e
if [ "$curl_status" -ne 0 ]; then
    if [ "$op" = get ] || [ "$curl_status" -eq 7 ]; then
        exit 1
    fi
    printf 'ambiguous_transport curl_rc=%s\n' "$curl_status" >&2
    exit "$INFO_EXIT"
fi
OP=$op INFO_EXIT=$INFO_EXIT python3 - "$resp" "$code" <<'PY'
import base64, json, os, sys

op = os.environ["OP"]
info_exit = int(os.environ.get("INFO_EXIT") or "120")
code_raw = sys.argv[2]

AMBIGUOUS_PHRASES = (
    "leadership lost",
    "apply timeout",
    "timeout",
    "raft is already shut down",
    "server closed the connection",
    "deadline exceeded",
    "connection reset",
    "broken pipe",
    "eof",
)
PRECOMMIT_REJECT_PHRASES = (
    "notleader",
    "not leader",
    "no leader",
    "moved",
    "readonly",
    "read-only",
    "syntax error",
    "constraint",
)

def is_ambiguous(msg):
    low = msg.lower()
    return any(p in low for p in AMBIGUOUS_PHRASES)

def is_precommit_reject(msg):
    low = msg.lower()
    return (not is_ambiguous(low)) and any(p in low for p in PRECOMMIT_REJECT_PHRASES)

def info_out(tag):
    if op == "get":
        sys.exit(1)
    sys.stderr.write(tag + "\n")
    sys.exit(info_exit)

with open(sys.argv[1], "rb") as f:
    raw = f.read()

try:
    status_code = int(code_raw)
except ValueError:
    info_out(f"ambiguous_http status={code_raw}")

try:
    doc = json.loads(raw) if raw else {}
except json.JSONDecodeError:
    doc = None

err_text = ""
if isinstance(doc, dict):
    for field in ("error", "message"):
        v = doc.get(field)
        if isinstance(v, str) and v:
            err_text = v
            break
if not err_text and raw:
    err_text = raw.decode("utf-8", errors="replace").strip()

if status_code != 200:
    if op == "get":
        sys.exit(1)
    if 400 <= status_code < 500:
        sys.exit(1)
    if status_code == 503 and is_precommit_reject(err_text):
        sys.exit(1)
    info_out(f"ambiguous_http status={status_code}")

if not isinstance(doc, dict):
    info_out("ambiguous_response invalid_json")

if "error" in doc or ("code" in doc and "header" not in doc):
    if op == "get":
        sys.exit(1)
    if is_precommit_reject(err_text):
        sys.exit(1)
    tag = "unknown"
    low = err_text.lower()
    if "leadership lost" in low:
        tag = "leadership_lost"
    elif "timeout" in low or "deadline" in low:
        tag = "timeout"
    elif "raft is already shut down" in low:
        tag = "raft_shutdown"
    elif "server closed the connection" in low:
        tag = "server_closed_conn"
    info_out(f"ambiguous_raft_err {tag}")

if op == "get":
    kvs = doc.get("kvs") or []
    if not kvs:
        sys.exit(0)
    val = kvs[0].get("value") or ""
    try:
        sys.stdout.buffer.write(base64.b64decode(val))
    except Exception:
        sys.exit(1)
    sys.exit(0)

if op == "put":
    if isinstance(doc.get("header"), dict):
        sys.exit(0)
    info_out("ambiguous_response missing_header")

if op == "cas":
    if doc.get("succeeded") is True:
        sys.exit(0)
    if doc.get("succeeded") is False:
        sys.exit(1)
    info_out("ambiguous_response missing_succeeded")

sys.exit(2)
PY

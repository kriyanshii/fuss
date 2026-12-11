#!/bin/sh
# One exec_op against t4's etcd v3 JSON gateway.
# Range leaves serializable unset, so the read is linearizable.
# A put or cas that does not return a definite result stays up until fuss
# records info. A definite compare failure exits non-zero.
set -eu
target=$1
op=$2
key=$3
value=${4-}
old=${5-}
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
    -H 'Content-Type: application/json' --data-binary @"$req" "$url")
curl_status=$?
set -e
if [ "$curl_status" -ne 0 ]; then
    if [ "$op" = get ]; then
        exit 1
    fi
    cleanup
    trap - EXIT
    exec sleep 30
fi
set +e
OP=$op python3 - "$resp" "$code" <<'PY'
import base64, json, os, sys
op = os.environ["OP"]
code = sys.argv[2]
with open(sys.argv[1], "rb") as f:
    raw = f.read()
try:
    doc = json.loads(raw) if raw else {}
except json.JSONDecodeError:
    doc = None
if not isinstance(doc, dict) or code != "200" or "error" in doc or "code" in doc and "header" not in doc:
    sys.exit(1 if op == "get" else 75)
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
    sys.exit(0 if isinstance(doc.get("header"), dict) else 75)
if op == "cas":
    if doc.get("succeeded") is True:
        sys.exit(0)
    if doc.get("succeeded") is False:
        sys.exit(1)
    sys.exit(75)
sys.exit(2)
PY
py=$?
set -e
if [ "$py" -eq 75 ] && [ "$op" != get ]; then
    cleanup
    trap - EXIT
    exec sleep 30
fi
exit "$py"

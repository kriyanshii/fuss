"""One exec_op request against etcd's JSON gateway.

Reads exit 1 on any failure or timeout. Mutating writes exit 1 on definite
pre-commit rejections and stay alive until Fuss records info when the
outcome is indeterminate.
"""
import base64
import json
import os
import subprocess
import sys


AMBIGUOUS_PHRASES = (
    "timeout",
    "deadline exceeded",
    "connection reset",
    "broken pipe",
    "eof",
    "leader changed",
    "raft proposal dropped",
    "etcdserver: request timed out",
    "unavailable",
)

PRECOMMIT_REJECT_PHRASES = (
    "not leader",
    "no leader",
    "etcdserver: no leader",
)


def info_exit_code():
    raw = os.environ.get("FUSS_INFO_EXIT_CODE", "").strip()
    try:
        code = int(raw) if raw else 120
        return code if 1 <= code <= 255 else 120
    except ValueError:
        return 120


def is_ambiguous(msg):
    low = msg.lower()
    return any(p in low for p in AMBIGUOUS_PHRASES)


def is_precommit_reject(msg):
    low = msg.lower()
    return (not is_ambiguous(low)) and any(p in low for p in PRECOMMIT_REJECT_PHRASES)


def uncertain(op, tag):
    if op in ("put", "cas"):
        sys.stderr.write(tag + "\n")
        return info_exit_code()
    return 1


def b64(text):
    return base64.b64encode(text.encode()).decode()


def gateway(target, path, payload):
    return subprocess.run(
        [
            "curl", "-q", "-sS", "--max-time", "2", "--location", "--max-redirs", "5",
            "--post301", "--post302", "--post303", "-w", "\\n%{http_code} %{num_redirects}",
            "-H", "Content-Type: application/json", "--data-binary", "@-",
            "http://" + target + path,
        ],
        input=json.dumps(payload).encode(),
        stdout=subprocess.PIPE,
        stderr=subprocess.DEVNULL,
    )


def parse_response(response, op):
    body, _, trailer = response.stdout.rpartition(b"\n")
    code_bytes, _, redirects = trailer.partition(b" ")
    if response.returncode != 0:
        if op == "get" or (response.returncode == 7 and redirects == b"0"):
            return None, 1
        return None, uncertain(op, f"ambiguous_transport curl_rc={response.returncode}")
    try:
        status_code = int(code_bytes)
    except ValueError:
        return None, uncertain(op, f"ambiguous_http status={code_bytes.decode('utf-8', errors='replace')}")
    if status_code != 200:
        if op == "get":
            return None, 1
        body_text = body.decode("utf-8", errors="replace").strip()
        if 400 <= status_code < 500 or is_precommit_reject(body_text):
            return None, 1
        return None, uncertain(op, f"ambiguous_http status={status_code}")
    try:
        doc = json.loads(body)
        if not isinstance(doc, dict):
            return None, uncertain(op, "ambiguous_response non_dict_body")
        if doc.get("error") or doc.get("message"):
            msg = str(doc.get("error") or doc.get("message"))
            if op == "get":
                return None, 1
            if is_precommit_reject(msg):
                return None, 1
            return None, uncertain(op, "ambiguous_etcd_err")
        return doc, 0
    except (TypeError, ValueError):
        return None, uncertain(op, "ambiguous_response malformed_json")


def main(op, target, key="", value="", old=""):
    if op == "put":
        doc, code = parse_response(gateway(target, "/v3/kv/put", {"key": b64(key), "value": b64(value)}), op)
        return code
    if op == "cas":
        payload = {
            "compare": [{
                "key": b64(key),
                "target": "VALUE",
                "result": "EQUAL",
                "value": b64(old),
            }],
            "success": [{"request_put": {"key": b64(key), "value": b64(value)}}],
        }
        if old == "":
            payload["compare"] = [{
                "key": b64(key),
                "target": "CREATE",
                "result": "EQUAL",
                "create_revision": "0",
            }]
        doc, code = parse_response(gateway(target, "/v3/kv/txn", payload), op)
        if code != 0:
            return code
        if not doc.get("succeeded"):
            return 1
        return 0
    if op == "get":
        # Linearizable range: omit serializable.
        doc, code = parse_response(gateway(target, "/v3/kv/range", {"key": b64(key)}), op)
        if code != 0:
            return code
        kvs = doc.get("kvs") or []
        if kvs == []:
            return 0
        if not (isinstance(kvs, list) and len(kvs) == 1 and isinstance(kvs[0], dict)):
            return 1
        raw = kvs[0].get("value")
        if not isinstance(raw, str):
            return 1
        sys.stdout.write(base64.b64decode(raw).decode())
        return 0
    return 2


if __name__ == "__main__":
    sys.exit(main(*sys.argv[1:]))

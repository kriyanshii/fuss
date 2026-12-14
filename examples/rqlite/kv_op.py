"""One exec_op request against rqlite.

Reads exit 1 on any failure or timeout. Mutating writes (put/cas) exit 1 on
definite pre-connect or pre-commit rejections and exit FUSS_INFO_EXIT_CODE
(default 120) with a short diagnostic tag on stderr when the outcome is
indeterminate.
"""
import json
import os
import subprocess
import sys
from urllib.parse import urlencode


AMBIGUOUS_PHRASES = (
    "leadership lost",
    "apply timeout",
    "forward timeout",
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
    "leader not found",
    "failed to reach leader",
    "cannot determine leader",
    "not ready",
    "stale read",
    "moved",
    "readonly",
    "read-only",
    "syntax error",
    "no such table",
    "no such column",
    "constraint failed",
    "unique constraint",
    "not null constraint",
    "check constraint",
    "foreign key constraint",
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


def raft_err_tag(msg):
    low = msg.lower()
    if "leadership lost" in low:
        return "leadership_lost"
    if "apply timeout" in low:
        return "apply_timeout"
    if "forward timeout" in low:
        return "forward_timeout"
    if "timeout" in low or "deadline" in low:
        return "timeout"
    if "raft is already shut down" in low:
        return "raft_shutdown"
    if "server closed the connection" in low:
        return "server_closed_conn"
    return "server_error"


def extract_error_text(doc, result):
    parts = []
    for obj in (doc, result):
        if not isinstance(obj, dict):
            continue
        if "error" in obj and obj["error"]:
            parts.append(str(obj["error"]))
        if "error_v2" in obj and obj["error_v2"]:
            v2 = obj["error_v2"]
            if isinstance(v2, dict) and v2.get("message"):
                parts.append(str(v2["message"]))
            else:
                parts.append(str(v2))
    return "; ".join(parts)


def uncertain(op, tag):
    if op in ("put", "cas"):
        sys.stderr.write(tag + "\n")
        return info_exit_code()
    return 1


def main(op, target, key="", value="", old=""):
    endpoint = "/db/execute"
    if op == "init":
        stmt = ["CREATE TABLE IF NOT EXISTS kv(k TEXT PRIMARY KEY, v TEXT NOT NULL)"]
    elif op == "prime":
        stmt = ["INSERT INTO kv VALUES(?,1) ON CONFLICT(k) DO UPDATE SET v=v+1", "__snapshot_setup__"]
    elif op == "put":
        stmt = ["INSERT INTO kv(k,v) VALUES(?,?) ON CONFLICT(k) DO UPDATE SET v=excluded.v", key, value]
    elif op == "cas":
        stmt = (["UPDATE kv SET v=? WHERE k=? AND v=?", value, key, old] if old
                else ["INSERT OR IGNORE INTO kv(k,v) VALUES(?,?)", key, value])
    elif op == "get":
        level = os.environ.get("RQLITE_READ_LEVEL") or "linearizable"
        endpoint = "/db/query?" + urlencode({"level": level})
        stmt = ["SELECT v FROM kv WHERE k = ?", key]
    else:
        return 2

    # Keep the body on redirects. Only a first-hop connect failure proves
    # that the write never reached any server.
    response = subprocess.run(
        ["curl", "-q", "-sS", "--max-time", "2", "--location", "--max-redirs", "5",
         "--post301", "--post302", "--post303", "-w", "\\n%{http_code} %{num_redirects}",
         "-H", "Content-Type: application/json", "--data-binary", "@-",
         "http://" + target + endpoint],
        input=json.dumps([stmt]).encode(), stdout=subprocess.PIPE, stderr=subprocess.DEVNULL,
    )
    body, _, trailer = response.stdout.rpartition(b"\n")
    code_bytes, _, redirects = trailer.partition(b" ")
    if response.returncode != 0:
        if op == "get" or (response.returncode == 7 and redirects == b"0"):
            return 1
        return uncertain(op, f"ambiguous_transport curl_rc={response.returncode}")

    try:
        status_code = int(code_bytes)
    except ValueError:
        return uncertain(op, f"ambiguous_http status={code_bytes.decode('utf-8', errors='replace')}")

    if status_code != 200:
        if op == "get":
            return 1
        if 400 <= status_code < 500:
            return 1
        body_text = body.decode("utf-8", errors="replace").strip()
        if status_code == 503 and is_precommit_reject(body_text):
            return 1
        return uncertain(op, f"ambiguous_http status={status_code}")

    try:
        doc = json.loads(body)
        if not isinstance(doc, dict):
            return uncertain(op, "ambiguous_response non_dict_body")
        if any(field in doc for field in ("error", "error_v2")):
            if op == "get":
                return 1
            msg = extract_error_text(doc, None)
            if is_precommit_reject(msg):
                return 1
            return uncertain(op, f"ambiguous_raft_err {raft_err_tag(msg)}")
        result, = doc["results"]
        if not isinstance(result, dict):
            return uncertain(op, "ambiguous_response non_dict_result")
        if any(field in result for field in ("error", "error_v2")):
            if op == "get":
                return 1
            msg = extract_error_text(doc, result)
            if is_precommit_reject(msg):
                return 1
            return uncertain(op, f"ambiguous_raft_err {raft_err_tag(msg)}")
        if op == "get":
            rows = result.get("values", [])
            if rows == []:
                return 0
            if not (isinstance(rows, list) and len(rows) == 1 and
                    isinstance(rows[0], list) and len(rows[0]) == 1):
                return 1
            cell = rows[0][0]
            if not isinstance(cell, str) or not cell:
                return 1
            sys.stdout.write(cell)
        elif op != "init":
            # rqlite's encoding.Result omits rows_affected when it is zero.
            count = result.get("rows_affected", 0)
            if type(count) is not int or count != 1:
                if op == "cas" and type(count) is int and count == 0:
                    return 1
                return uncertain(op, "ambiguous_response unexpected_rows_affected")
    except (AttributeError, KeyError, TypeError, ValueError):
        return uncertain(op, "ambiguous_response malformed_json")
    return 0


if __name__ == "__main__":
    sys.exit(main(*sys.argv[1:]))

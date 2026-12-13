"""One exec_op request. Keep ambiguous writes alive until Fuss cancels them."""
import json
import os
import subprocess
import sys
from urllib.parse import urlencode


def uncertain(op):
    if op in ("put", "cas"):
        os.execlp("sleep", "sleep", "3600")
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
        input=json.dumps([stmt]).encode(), stdout=subprocess.PIPE,
    )
    body, _, trailer = response.stdout.rpartition(b"\n")
    code, _, redirects = trailer.partition(b" ")
    if response.returncode == 7 and redirects == b"0":
        return 1
    if response.returncode or code != b"200":
        return uncertain(op)
    try:
        doc = json.loads(body)
        result, = doc["results"]
        if not isinstance(result, dict) or any(
            field in obj for obj in (doc, result) for field in ("error", "error_v2")
        ):
            return uncertain(op)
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
                return uncertain(op)
    except (AttributeError, KeyError, TypeError, ValueError):
        return uncertain(op)
    return 0


if __name__ == "__main__":
    sys.exit(main(*sys.argv[1:]))

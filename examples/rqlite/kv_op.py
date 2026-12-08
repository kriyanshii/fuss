"""POST one rqlite execute or strong query. Exit 0 on success.

A get of a missing key prints nothing. Any refusal prints nothing and
exits 1. Redirects keep the POST body (curl -L would turn a 301 into a GET).
"""

import json
import sys
import urllib.error
import urllib.request


class KeepPost(urllib.request.HTTPRedirectHandler):
    max_redirections = 5

    def redirect_request(self, req, fp, code, msg, headers, newurl):
        if code not in (301, 302, 307, 308):
            raise urllib.error.HTTPError(req.full_url, code, msg, headers, fp)
        return urllib.request.Request(
            newurl,
            data=req.data,
            headers={"Content-Type": "application/json"},
            method="POST",
        )


def refused(doc):
    if not isinstance(doc, dict):
        return True
    if doc.get("error"):
        return True
    results = doc.get("results")
    if not isinstance(results, list) or not results or not isinstance(results[0], dict):
        return True
    return bool(results[0].get("error"))


def main():
    op = sys.argv[1]
    target = sys.argv[2]
    timeout = 2
    if op == "put":
        key, value = sys.argv[3], sys.argv[4]
        url = f"http://{target}/db/execute"
        payload = [["INSERT OR REPLACE INTO kv (k, v) VALUES (?, ?)", key, value]]
    elif op == "get":
        key = sys.argv[3]
        url = f"http://{target}/db/query?level=strong"
        payload = [["SELECT v FROM kv WHERE k = ?", key]]
    elif op == "init":
        timeout = 5
        url = f"http://{target}/db/execute"
        payload = ["CREATE TABLE IF NOT EXISTS kv (k TEXT PRIMARY KEY, v TEXT)"]
    else:
        return 1
    body = json.dumps(payload).encode()
    opener = urllib.request.build_opener(KeepPost)
    req = urllib.request.Request(
        url, data=body, headers={"Content-Type": "application/json"}, method="POST"
    )
    try:
        resp = opener.open(req, timeout=timeout)
        raw = resp.read()
        status = resp.status
    except urllib.error.HTTPError as exc:
        raw = exc.read()
        status = exc.code
    except (urllib.error.URLError, TimeoutError, OSError):
        return 1
    if status != 200:
        return 1
    try:
        doc = json.loads(raw)
    except json.JSONDecodeError:
        return 1
    if refused(doc):
        return 1
    if op == "get":
        values = doc["results"][0].get("values")
        if not values:
            return 0
        cell = values[0][0]
        if not isinstance(cell, str):
            return 1
        sys.stdout.write(cell)
    return 0


if __name__ == "__main__":
    sys.exit(main())

"""One exec_op request against OpenBao KV v2.

Reads exit 1 on any failure or timeout. A missing key is HTTP 404 and exits 0
with empty stdout. Mutating writes (put/cas/delete) exit 1 on definite
pre-connect or pre-commit rejections and exit FUSS_INFO_EXIT_CODE (default
120) with a short diagnostic tag on stderr when the outcome is indeterminate.
"""
import json
import os
import re
import subprocess
import sys
from urllib.parse import quote


AMBIGUOUS_PHRASES = (
    "leadership lost",
    "error performing token check",
    "raft is already shut down",
    "deadline exceeded",
    "timeout",
    "forwarding",
    "connection reset",
    "econnreset",
    "broken pipe",
    "epipe",
    "unexpected eof",
    "eof",
)

PRECOMMIT_REJECT_PHRASES = (
    "not initialized",
    "standby",
    "no active node",
    "active node not found",
    "not leader",
    "cluster not ready",
    "permission denied",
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


def is_sealed(msg):
    low = msg.lower()
    compact = re.sub(r"\s+", "", low)
    if "vault is sealed" in low or "openbao is sealed" in low or "is sealed" in low:
        return True
    if '"sealed":false' in compact or "sealed=false" in compact:
        return False
    return re.search(r"(?<![a-z])sealed(?![a-z])", low) is not None


def is_precommit_reject(msg):
    low = msg.lower()
    if is_ambiguous(low):
        return False
    if is_sealed(low):
        return True
    return any(p in low for p in PRECOMMIT_REJECT_PHRASES)


def raft_err_tag(msg):
    low = msg.lower()
    if "leadership lost" in low:
        return "leadership_lost"
    if "error performing token check" in low:
        return "token_check"
    if "raft is already shut down" in low:
        return "raft_shutdown"
    if "deadline exceeded" in low:
        return "deadline_exceeded"
    if "timeout" in low:
        return "timeout"
    if "forwarding" in low:
        return "forwarding"
    if "connection reset" in low or "econnreset" in low:
        return "connection_reset"
    if "broken pipe" in low or "epipe" in low:
        return "broken_pipe"
    if "unexpected eof" in low:
        return "unexpected_eof"
    if "eof" in low:
        return "eof"
    return "server_error"


def uncertain(op, tag):
    if op in ("put", "cas", "delete"):
        sys.stderr.write(tag + "\n")
        return info_exit_code()
    return 1


def error_text(doc):
    if not isinstance(doc, dict):
        return ""
    parts = []
    errs = doc.get("errors")
    if isinstance(errs, list):
        parts.extend(str(e) for e in errs if e)
    elif isinstance(errs, str) and errs:
        parts.append(errs)
    for key in ("error", "message"):
        val = doc.get(key)
        if isinstance(val, str) and val:
            parts.append(val)
    return " ".join(parts)


def http_call(method, target, path, body=None):
    cmd = [
        "curl", "-q", "-sS", "--max-time", "2",
        "--location", "--max-redirs", "5",
        "-w", "\n%{http_code} %{num_redirects}",
        "-H", "X-Vault-Token: fuss-root-token",
        "-X", method,
    ]
    if body is not None:
        cmd.extend([
            "--post301", "--post302", "--post303",
            "-H", "Content-Type: application/json",
            "--data-binary", "@-",
        ])
    cmd.append("http://" + target + path)
    response = subprocess.run(
        cmd,
        input=None if body is None else body.encode(),
        stdout=subprocess.PIPE,
        stderr=subprocess.DEVNULL,
    )
    raw, _, trailer = response.stdout.rpartition(b"\n")
    code_bytes, _, redirects = trailer.partition(b" ")
    text = raw.decode("utf-8", errors="replace")
    doc = None
    if text.strip():
        try:
            doc = json.loads(text)
        except json.JSONDecodeError:
            doc = None
    try:
        nredir = int(redirects)
    except ValueError:
        nredir = 0
    return response.returncode, code_bytes, nredir, text, doc


def classify_write(status, doc, raw):
    text = error_text(doc)
    if not text and status >= 400:
        text = raw.strip()
    if 400 <= status < 500:
        return 1
    if is_ambiguous(text):
        return uncertain("put", "ambiguous_raft_err " + raft_err_tag(text))
    if status in (500, 503) and is_precommit_reject(text):
        return 1
    if status in (500, 502, 503, 504) or status >= 500:
        return uncertain("put", "ambiguous_http status=%d" % status)
    if 200 <= status < 300:
        if text:
            if is_precommit_reject(text):
                return 1
            return uncertain("put", "ambiguous_raft_err " + raft_err_tag(text))
        return 0
    return uncertain("put", "ambiguous_http status=%d" % status)


def read_value(doc):
    data = doc.get("data") if isinstance(doc, dict) else None
    if not isinstance(data, dict):
        return None
    inner = data.get("data")
    if not isinstance(inner, dict) or "v" not in inner:
        return None
    val = inner.get("v")
    if val is None:
        return ""
    if not isinstance(val, str):
        return None
    return val


def read_version(doc):
    data = doc.get("data") if isinstance(doc, dict) else None
    if not isinstance(data, dict):
        return None
    meta = data.get("metadata")
    if isinstance(meta, dict) and "version" in meta:
        try:
            return int(meta["version"])
        except (TypeError, ValueError):
            return None
    return None


def secret_path(key):
    return "/v1/secret/data/" + quote(key, safe="")


def transport_result(op, rc, redirects):
    if op == "get" or (rc == 7 and redirects == 0):
        return 1
    return uncertain(op, "ambiguous_transport curl_rc=%d" % rc)


def do_get(target, key):
    rc, code_bytes, redirects, raw, doc = http_call("GET", target, secret_path(key))
    if rc != 0:
        return transport_result("get", rc, redirects)
    try:
        status = int(code_bytes)
    except ValueError:
        return 1
    if status == 404:
        return 0
    if status != 200:
        return 1
    if error_text(doc):
        return 1
    val = read_value(doc)
    if val is None:
        return 1
    sys.stdout.write(val)
    return 0


def do_put(target, key, value):
    body = json.dumps({"data": {"v": value}})
    return finish_write("put", *http_call("POST", target, secret_path(key), body))


def do_delete(target, key):
    return finish_write("delete", *http_call("DELETE", target, secret_path(key)))


def finish_write(op, rc, code_bytes, redirects, raw, doc):
    if rc != 0:
        return transport_result(op, rc, redirects)
    try:
        status = int(code_bytes)
    except ValueError:
        return uncertain(op, "ambiguous_http status=%s" % code_bytes.decode("utf-8", errors="replace"))
    code = classify_write(status, doc, raw)
    if code == info_exit_code() and op != "put":
        # classify_write tags writes as put; keep the same tag for cas/delete.
        return code
    return code


def do_cas(target, key, value, old):
    rc, code_bytes, redirects, raw, doc = http_call("GET", target, secret_path(key))
    if rc != 0:
        # The conditional write was not submitted.
        return 1
    try:
        status = int(code_bytes)
    except ValueError:
        return 1
    if status == 404:
        if old != "":
            return 1
        version = 0
    elif status == 200 and not error_text(doc):
        current = read_value(doc)
        version = read_version(doc)
        if current is None or version is None or current != old:
            return 1
    else:
        return 1
    body = json.dumps({"options": {"cas": version}, "data": {"v": value}})
    return finish_write("cas", *http_call("POST", target, secret_path(key), body))


def main(op, target, key="", value="", old=""):
    if op == "get":
        return do_get(target, key)
    if op == "put":
        return do_put(target, key, value)
    if op == "cas":
        return do_cas(target, key, value, old)
    if op == "delete":
        return do_delete(target, key)
    return 2


if __name__ == "__main__":
    sys.exit(main(*sys.argv[1:]))

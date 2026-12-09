#!/usr/bin/env python3
"""Assert one planted fuss failure and the triage.json saved with it.

Usage: assert_planted_bundle.py <json-log> <verdict> <count> <bundle-dir> [power_cut]

power_cut also requires nemesis_events.json to record a power_cut whose
dropped_files or dropped_dir_ops is greater than zero.

A topology failure must copy each node_<id>.log and list those files in
triage.json log_tails, sorted by node id. A silent node has an empty lines
list; the tail entry and the file still have to be there.
"""

import json
import os
import re
import sys
from urllib.parse import urlparse

_NODE_LOG = re.compile(r"^node_([1-9][0-9]*|0)\.log$")


def main():
    if len(sys.argv) not in (5, 6):
        print(
            "usage: assert_planted_bundle.py <json> <verdict> <count> <bundle-dir> [power_cut]",
            file=sys.stderr,
        )
        return 2
    path, expected, count_s, bundle = sys.argv[1:5]
    want_cut = False
    if len(sys.argv) == 6:
        if sys.argv[5] != "power_cut":
            print("unknown option %r (expected 'power_cut')" % (sys.argv[5],), file=sys.stderr)
            return 2
        want_cut = True
    try:
        count = int(count_s)
    except ValueError:
        print("invalid count %r" % (count_s,), file=sys.stderr)
        return 2
    if count <= 0:
        print("count %d must be > 0" % count, file=sys.stderr)
        return 2
    trials = []
    with open(path) as f:
        for raw in f:
            line = raw.strip()
            if not line:
                continue
            rec = json.loads(line)
            if rec.get("type") == "trial":
                trials.append(rec)
    if len(trials) != count:
        print("trials %d want %d" % (len(trials), count), file=sys.stderr)
        return 1
    for i, trial in enumerate(trials):
        if trial.get("verdict") != expected:
            print("trial %d verdict %r want %r" % (i, trial.get("verdict"), expected), file=sys.stderr)
            return 1
    triage_path = os.path.join(bundle, "triage.json")
    with open(triage_path) as f:
        triage = json.load(f)
    if triage.get("format") != 1:
        print("triage format %r" % triage.get("format"), file=sys.stderr)
        return 1
    if triage.get("verdict") != expected:
        print("triage verdict %r want %r" % (triage.get("verdict"), expected), file=sys.stderr)
        return 1
    if not triage.get("replay_command"):
        print("triage replay_command is empty", file=sys.stderr)
        return 1
    failed_checks = triage.get("failed_checks")
    if not isinstance(failed_checks, list) or len(failed_checks) == 0:
        print("triage failed_checks is empty", file=sys.stderr)
        return 1
    if want_cut and not power_cut_dropped(os.path.join(bundle, "nemesis_events.json")):
        print("power_cut did not drop unsynced state", file=sys.stderr)
        return 1
    triage_seed = triage.get("seed")
    matched_trial = None
    for trial in trials:
        if trial.get("seed") == triage_seed:
            matched_trial = trial
            break
    if matched_trial is None:
        matched_trial = trials[0]
    topo = (matched_trial.get("evidence") or {}).get("topology")
    if not isinstance(topo, list) or len(topo) == 0:
        print("trial evidence.topology missing or empty", file=sys.stderr)
        return 1
    if not node_log_tails(bundle, triage, len(topo)):
        return 1
    with open(os.path.join(bundle, "bundle.json")) as f:
        bundle_doc = json.load(f)
    if expected != "PASS" and not assert_cold_triage_joins(bundle_doc, triage, bundle_dir=bundle):
        return 1
    print("planted verdict %s; triage.json present" % expected)
    return 0


def node_log_tails(bundle, triage, expected_nodes):
    """One log_tails entry per copied node_<id>.log, sorted by id."""
    tails = triage.get("log_tails")
    if not isinstance(tails, list) or len(tails) == 0:
        print("log_tails is empty", file=sys.stderr)
        return False
    sources = []
    for i, tail in enumerate(tails):
        if not isinstance(tail, dict):
            print("log_tails[%d] is not an object" % i, file=sys.stderr)
            return False
        source = tail.get("source")
        if not isinstance(source, str) or _NODE_LOG.match(source) is None:
            print("log_tails[%d] source %r" % (i, source), file=sys.stderr)
            return False
        if not isinstance(tail.get("lines"), list):
            print("log_tails[%d] lines missing" % i, file=sys.stderr)
            return False
        if not os.path.isfile(os.path.join(bundle, source)):
            print("bundle missing %s" % source, file=sys.stderr)
            return False
        sources.append(source)
    if len(sources) != expected_nodes:
        print("log_tails count %d want %d" % (len(sources), expected_nodes), file=sys.stderr)
        return False
    ids = [int(_NODE_LOG.match(s).group(1)) for s in sources]
    if ids != sorted(ids) or len(ids) != len(set(ids)):
        print("log_tails not sorted by node id: %s" % ", ".join(sources), file=sys.stderr)
        return False
    on_disk = []
    for name in os.listdir(bundle):
        if _NODE_LOG.match(name):
            on_disk.append(name)
    on_disk.sort(key=lambda name: int(_NODE_LOG.match(name).group(1)))
    if sources != on_disk:
        print("log_tails %s want %s" % (", ".join(sources), ", ".join(on_disk)), file=sys.stderr)
        return False
    return True


def assert_cold_triage_joins(
    bundle,
    triage,
    require_proxy_addrs=None,
    require_resolved_ops=None,
    bundle_dir=None,
):
    """Join op_excerpt node_id to evidence.topology and log_tails.

    log_tails identities are the LogTail field "node". A single-node target
    must normalize to that node's client_proxy_addr or client_addr. An empty
    or comma-separated target must not carry a node_id.

    client_proxy_addr is required when scenario.yaml sets client_via_proxy.
    resolved_ops must be greater than 0 when that scenario defines a workload,
    or when op_excerpt is already non-empty. A command-check scenario such as
    repkv-stale has neither, so an empty excerpt and omitted proxy addresses pass.
    Explicit require_proxy_addrs and require_resolved_ops override the file.
    """
    client_via_proxy, has_workload = _scenario_proxy_and_workload(bundle_dir)
    if require_proxy_addrs is None:
        require_proxy_addrs = client_via_proxy
    topo = (bundle.get("evidence") or {}).get("topology")
    if not isinstance(topo, list) or len(topo) == 0:
        print("bundle evidence.topology missing or empty", file=sys.stderr)
        return False
    by_id = {}
    for i, node in enumerate(topo):
        if not isinstance(node, dict):
            print("topology[%d] is not an object" % i, file=sys.stderr)
            return False
        nid = node.get("id")
        if not isinstance(nid, str) or nid == "":
            print("topology[%d] id missing" % i, file=sys.stderr)
            return False
        if nid in by_id:
            print("topology id %s is not unique" % nid, file=sys.stderr)
            return False
        by_id[nid] = node
        if require_proxy_addrs and not _listen(node.get("client_proxy_addr")):
            print("topology %s missing client_proxy_addr" % nid, file=sys.stderr)
            return False
    log_ids = set()
    for entry in triage.get("log_tails") or []:
        if isinstance(entry, dict):
            node = entry.get("node")
            if isinstance(node, str) and node != "":
                log_ids.add(node)
    if log_ids != set(by_id):
        print("log_tails nodes %s want %s" % (sorted(log_ids), sorted(by_id)), file=sys.stderr)
        return False
    excerpt = triage.get("op_excerpt")
    if not isinstance(excerpt, list):
        print("op_excerpt is not a list", file=sys.stderr)
        return False
    resolved = 0
    for i, entry in enumerate(excerpt):
        if not isinstance(entry, dict):
            print("op_excerpt[%d] is not an object" % i, file=sys.stderr)
            return False
        target = entry.get("target") if isinstance(entry.get("target"), str) else ""
        node_id = entry.get("node_id") if isinstance(entry.get("node_id"), str) else ""
        if target.strip() == "" or "," in target:
            if node_id != "":
                print("op_excerpt[%d] guessed node_id %r for %r" % (i, node_id, target), file=sys.stderr)
                return False
            continue
        node = by_id.get(node_id)
        if node_id == "" or node is None or node_id not in log_ids:
            print(
                "op_excerpt[%d] target %r node_id %r does not join topology and log_tails"
                % (i, target, entry.get("node_id")),
                file=sys.stderr,
            )
            return False
        norm = _canonical_endpoint(target)
        owned = set()
        for key in ("client_proxy_addr", "client_addr"):
            canon = _canonical_endpoint(node.get(key))
            if canon:
                owned.add(canon)
        if norm is None or norm not in owned:
            print(
                "op_excerpt[%d] target %r node_id %s does not match client_proxy_addr or client_addr"
                % (i, target, node_id),
                file=sys.stderr,
            )
            return False
        resolved += 1
    need_resolved = has_workload or len(excerpt) > 0
    if require_resolved_ops is not None:
        need_resolved = require_resolved_ops
    if need_resolved and resolved < 1:
        print("op_excerpt resolved no single-node target", file=sys.stderr)
        return False
    print("cold triage joins resolved_ops=%d" % resolved)
    return True


def _scenario_proxy_and_workload(bundle_dir):
    """Read client_via_proxy and a top-level workload key from scenario.yaml."""
    if not bundle_dir:
        return False, False
    path = os.path.join(bundle_dir, "scenario.yaml")
    try:
        with open(path) as f:
            text = f.read()
    except OSError:
        return False, False
    client_via_proxy = False
    has_workload = False
    for line in text.splitlines():
        if line.lstrip().startswith("#"):
            continue
        stripped = line.strip()
        match = re.match(r"client_via_proxy:\s*(\w+)", stripped)
        if match and match.group(1) in ("true", "yes"):
            client_via_proxy = True
        if re.match(r"workload\s*:", line):
            has_workload = True
    return client_via_proxy, has_workload


def _canonical_endpoint(value):
    """Match engine.canonicalEndpoint: trim, URL host, lowercase, localhost.

    Like Go's url.URL.Host, userinfo (user:pass@) is stripped from the
    authority so http://user:pass@127.0.0.1:54407/ and IPv6 forms join.
    """
    if not isinstance(value, str):
        return None
    raw = value.strip()
    if raw == "" or "," in raw:
        return None
    hostport = raw
    if "://" in raw:
        parsed = urlparse(raw)
        if parsed.netloc == "":
            return None
        # urlparse.netloc keeps userinfo; Go's u.Host does not.
        hostport = parsed.netloc
        if "@" in hostport:
            hostport = hostport.rsplit("@", 1)[-1]
    host, port = _split_host_port(hostport)
    if host is None:
        return None
    host = host.lower()
    if host == "localhost":
        host = "127.0.0.1"
    if ":" in host:
        return "[%s]:%s" % (host, port)
    return "%s:%s" % (host, port)


def _split_host_port(hostport):
    if hostport.startswith("["):
        end = hostport.find("]")
        if end < 0 or end + 1 >= len(hostport) or hostport[end + 1] != ":":
            return None, None
        host = hostport[1:end]
        port = hostport[end + 2 :]
        if host == "" or port == "":
            return None, None
        return host, port
    if hostport.count(":") != 1:
        return None, None
    host, port = hostport.split(":", 1)
    if host == "" or port == "":
        return None, None
    return host, port


def _listen(value):
    return isinstance(value, str) and value != ""


def power_cut_dropped(path):
    with open(path) as f:
        events = json.load(f)
    for ev in events:
        if ev.get("action") != "power_cut":
            continue
        targets = ev.get("targets")
        if not isinstance(targets, list) or len(targets) == 0:
            continue
        details = ev.get("details") or ""
        if not isinstance(details, str):
            continue
        before_err = details.split("error=", 1)[0]
        if (
            detail_count(before_err, "dropped_files") > 0
            or detail_count(before_err, "dropped_dir_ops") > 0
            or detail_count(before_err, "torn_files") > 0
        ):
            return True
    return False


def detail_count(details, key):
    prefix = key + "="
    for field in details.split():
        if field.startswith(prefix):
            try:
                val = int(field[len(prefix):])
                return val if val >= 0 else 0
            except ValueError:
                return 0
    return 0


if __name__ == "__main__":
    sys.exit(main())

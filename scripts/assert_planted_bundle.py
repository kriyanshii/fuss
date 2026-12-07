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

#!/usr/bin/env python3
"""Assert one planted fuss failure and the triage.json saved with it.

Usage: assert_planted_bundle.py <json-log> <verdict> <count> <bundle-dir> [power_cut]

power_cut also requires nemesis_events.json to record a power_cut whose
dropped_files or dropped_dir_ops is greater than zero.
"""

import json
import os
import sys


def main():
    if len(sys.argv) not in (5, 6):
        print(
            "usage: assert_planted_bundle.py <json> <verdict> <count> <bundle-dir> [power_cut]",
            file=sys.stderr,
        )
        return 2
    path, expected, count_s, bundle = sys.argv[1:5]
    want_cut = len(sys.argv) == 6 and sys.argv[5] == "power_cut"
    count = int(count_s)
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
    if want_cut and not power_cut_dropped(os.path.join(bundle, "nemesis_events.json")):
        print("power_cut did not drop unsynced state", file=sys.stderr)
        return 1
    print("planted verdict %s; triage.json present" % expected)
    return 0


def power_cut_dropped(path):
    with open(path) as f:
        events = json.load(f)
    for ev in events:
        if ev.get("action") != "power_cut":
            continue
        details = ev.get("details") or ""
        if detail_count(details, "dropped_files") > 0 or detail_count(details, "dropped_dir_ops") > 0:
            return True
    return False


def detail_count(details, key):
    prefix = key + "="
    for field in details.split():
        if field.startswith(prefix):
            try:
                return int(field[len(prefix):])
            except ValueError:
                return 0
    return 0


if __name__ == "__main__":
    sys.exit(main())

#!/bin/sh
# Post-heal probe for dkron-leader-pause.yaml.
# Prints the elected leader so the three nodes must agree.
# A live 1.5s forbid-slow run still has finished_at unset, so only
# executions that started more than 10s ago and still have an empty
# finished_at count as dropped ExecutionDone. Also fails when the job
# never recorded an execution.
set -eu

addr=${1-}
if [ -z "$addr" ]; then
  echo "convergence: missing addr" >&2
  exit 1
fi

leader_json=$(curl -sf --connect-timeout 2 --max-time 3 "http://${addr}/v1/leader")
exec_json=$(curl -sf --connect-timeout 2 --max-time 3 "http://${addr}/v1/jobs/forbid-slow/executions")

LEADER_JSON="$leader_json" EXEC_JSON="$exec_json" python3 -c '
import datetime, json, os, sys

member = json.loads(os.environ["LEADER_JSON"])
leader = (member or {}).get("Name") or ""
if not leader:
    sys.exit("empty leader")

execs = json.loads(os.environ["EXEC_JSON"]) or []
if not execs:
    sys.exit("no forbid-slow executions")

def unfinished(value):
    if value is None:
        return True
    text = str(value).strip()
    return text == "" or text.startswith("0001-01-01")

def parse_started(value):
    text = str(value or "").strip()
    if not text:
        return None
    if text.endswith("Z"):
        text = text[:-1] + "+00:00"
    try:
        return datetime.datetime.fromisoformat(text)
    except ValueError:
        return None

now = datetime.datetime.now(datetime.timezone.utc)
stale = []
for execution in execs:
    if not unfinished(execution.get("finished_at")):
        continue
    started = parse_started(execution.get("started_at"))
    if started is None:
        stale.append(execution.get("id") or "?")
        continue
    if started.tzinfo is None:
        started = started.replace(tzinfo=datetime.timezone.utc)
    age = (now - started).total_seconds()
    if age > 10:
        stale.append(execution.get("id") or "?")

if stale:
    sys.exit("unfinished executions: %s" % ",".join(stale))

print("leader=%s" % leader)
print("executions=%d stale_unfinished=0" % len(execs))
'

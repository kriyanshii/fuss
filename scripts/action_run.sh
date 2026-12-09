#!/usr/bin/env bash
# Runner for action.yml. Local tests invoke this script with a fake fuss binary.
set -euo pipefail

: "${FUSS_CONFIG:?FUSS_CONFIG is required}"
: "${FUSS_SEED:?FUSS_SEED is required}"
: "${FUSS_N:?FUSS_N is required}"
: "${EXPECTED_VERDICT:?EXPECTED_VERDICT is required}"

fuss_bin="${FUSS_BIN:-}"
if [ -z "$fuss_bin" ]; then
  fuss_bin="${RUNNER_TEMP:?RUNNER_TEMP is required when FUSS_BIN is unset}/fuss"
fi

# Downstream workflow steps see this. Skip when the variable is unset so a
# local shell can run the script without GitHub's environment.
if [ -n "${GITHUB_PATH:-}" ]; then
  case "$fuss_bin" in
    */*)
      fuss_dir="$(CDPATH= cd -- "$(dirname "$fuss_bin")" && pwd)"
      ;;
    *)
      resolved="$(command -v "$fuss_bin" || true)"
      if [ -z "$resolved" ]; then
        echo "fuss binary not found: $fuss_bin" >&2
        exit 2
      fi
      fuss_dir="$(CDPATH= cd -- "$(dirname "$resolved")" && pwd)"
      ;;
  esac
  printf '%s\n' "$fuss_dir" >> "$GITHUB_PATH"
fi

json_out="${FUSS_JSON_OUT:-}"
if [ -z "$json_out" ]; then
  json_out="${RUNNER_TEMP:-/tmp}/fuss.json"
fi

args=(-target-config "$FUSS_CONFIG" -seed="$FUSS_SEED" -n="$FUSS_N" -json)
if [ -n "${FUSS_TARGET:-}" ]; then
  args+=(-target "$FUSS_TARGET")
fi
bundle_dir="${FUSS_SAVE_FAILED_BUNDLE:-}"
if [ -n "$bundle_dir" ]; then
  mkdir -p "$bundle_dir"
  args+=(-save-failed-bundle "$bundle_dir")
fi

if [ -n "${GITHUB_OUTPUT:-}" ]; then
  printf 'bundle-dir=%s\n' "$bundle_dir" >> "$GITHUB_OUTPUT"
fi

set +e
"$fuss_bin" "${args[@]}" > "$json_out"
fuss_rc=$?
set -e

if [ -n "${GITHUB_OUTPUT:-}" ]; then
  printf 'fuss-rc=%s\n' "$fuss_rc" >> "$GITHUB_OUTPUT"
fi

export FUSS_RC="$fuss_rc"
export FUSS_JSON="$json_out"

set +e
python3 << 'PY'
import json
import os
import sys

def emit(reason):
    print(reason, file=sys.stderr)
    path = os.environ.get("GITHUB_OUTPUT") or ""
    if path:
        with open(path, "a", encoding="utf-8") as fh:
            fh.write("failure-reason=%s\n" % reason.replace("\n", " "))

rc = int(os.environ["FUSS_RC"])
expected = os.environ["EXPECTED_VERDICT"]
path = os.environ["FUSS_JSON"]

if rc == 2:
    emit("fuss exited 2 (config/setup error)")
    sys.exit(1)
if rc == 3:
    emit("fuss exited 3 (control broken)")
    sys.exit(1)

records = []
try:
    with open(path, encoding="utf-8") as fh:
        for raw in fh:
            line = raw.strip()
            if not line:
                continue
            records.append(json.loads(line))
except FileNotFoundError:
    emit("fuss exited %d (json output missing)" % rc)
    sys.exit(1)
except json.JSONDecodeError as err:
    emit("fuss exited %d (json output: %s)" % (rc, err))
    sys.exit(1)

verdicts = []
summary = None
for rec in records:
    kind = rec.get("type")
    if kind == "control":
        if rec.get("ok") is not True:
            emit("control did not report ok true: %s" % rec)
            sys.exit(1)
    elif kind == "trial":
        if "verdict" not in rec:
            emit("trial is missing a verdict field: %s" % rec)
            sys.exit(1)
        verdicts.append(rec["verdict"])
    elif kind == "summary":
        summary = rec

if not verdicts:
    emit("no trial lines in fuss -json output")
    sys.exit(1)

if any(v != expected for v in verdicts):
    emit("trial failure: verdicts %s did not all equal expected-verdict %r" % (verdicts, expected))
    sys.exit(1)

unmet = []
props = []
if isinstance(summary, dict):
    raw_props = summary.get("properties") or []
    if isinstance(raw_props, list):
        props = raw_props
for prop in props:
    if not isinstance(prop, dict):
        continue
    if prop.get("kind") == "sometimes" and prop.get("passed") is False and prop.get("skipped") != "calibration":
        name = prop.get("name") or "sometimes"
        unmet.append(str(name))

if unmet:
    emit("UNMET_SOMETIMES %s" % ", ".join(unmet))
    sys.exit(1)

# A non-PASS expected-verdict locks in a known failure (for example LOST WRITE).
# fuss exits 1 for that run. UNMET_SOMETIMES is already rejected above, and a
# PASS expectation still fails on any non-zero fuss exit.
if rc != 0:
    if expected != "PASS" and rc == 1:
        print("all %d trials matched expected-verdict %s (fuss exit %d)" % (len(verdicts), expected, rc))
        sys.exit(0)
    emit("fuss exited %d" % rc)
    sys.exit(1)

print("all %d trials matched expected-verdict %s" % (len(verdicts), expected))
PY
py_rc=$?
set -e
if [ "$py_rc" -ne 0 ]; then
  if [ "$fuss_rc" -ne 0 ]; then
    exit "$fuss_rc"
  fi
  exit "$py_rc"
fi
exit 0

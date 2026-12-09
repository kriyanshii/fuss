#!/usr/bin/env bash
set -uo pipefail

SCRIPT_DIR="$(CDPATH= cd -- "$(dirname "$0")" && pwd)"
REPO_ROOT="$(CDPATH= cd -- "$SCRIPT_DIR/.." && pwd)"

FUSS_BIN="${FUSS_BIN:-./fuss}"
TMP_DIR="$(mktemp -d /tmp/fuss-adv-XXXXXX)"
trap 'rm -rf "$TMP_DIR"' EXIT

if [[ ! -x "$FUSS_BIN" ]]; then
  echo "Building fuss binary..."
  go build -o "$TMP_DIR/fuss" .
  FUSS_BIN="$TMP_DIR/fuss"
fi

# Check 2 cds into the moved bundle. A relative fuss path would then exit 127.
if [[ "$FUSS_BIN" != /* ]]; then
  if [[ "$FUSS_BIN" == */* ]]; then
    FUSS_BIN="$(CDPATH= cd -- "$(dirname "$FUSS_BIN")" && pwd)/$(basename "$FUSS_BIN")"
  else
    resolved="$(command -v "$FUSS_BIN" || true)"
    if [[ -z "$resolved" ]]; then
      echo "fuss binary not found: $FUSS_BIN" >&2
      exit 2
    fi
    if [[ "$resolved" != /* ]]; then
      FUSS_BIN="$(CDPATH= cd -- "$(dirname "$resolved")" && pwd)/$(basename "$resolved")"
    else
      FUSS_BIN="$resolved"
    fi
  fi
fi

PASS=0
FAIL=0

pass() { echo "[PASS] $1"; PASS=$((PASS + 1)); }
fail() { echo "[FAIL] $1"; FAIL=$((FAIL + 1)); }

echo "=== Check 1: Exit code 2 on bad config / missing binary ==="
BAD_CFG="$TMP_DIR/bad.yaml"
cat > "$BAD_CFG" <<'EOF'
mode: bad-binary-test
command: /nonexistent/path/to/binary
EOF

"$FUSS_BIN" -target-config "$BAD_CFG" -n=1 -seed=1 >/dev/null 2>&1
RC=$?
if [[ "$RC" -eq 2 ]]; then
  pass "Bad config exited with code 2"
else
  fail "Bad config exited with code $RC (expected 2)"
fi

echo "=== Check 2: Moved replay bundle (no hardcoded absolute paths) ==="
ORIG_BUNDLE="$TMP_DIR/orig-bundle"
MOVED_BUNDLE="$TMP_DIR/moved-bundle"

"$FUSS_BIN" -target-config examples/repkv/repkv-stale.yaml -n=1 -seed=1 \
  -save-failed-bundle "$ORIG_BUNDLE" >/dev/null 2>&1
RC=$?
if [[ "$RC" -ne 1 ]]; then
  fail "Expected planted stale-read to exit 1, got $RC"
else
  # Handle either direct bundle dir or seed-1 subdir
  SRC_DIR="$ORIG_BUNDLE"
  [[ -d "$ORIG_BUNDLE/seed-1" ]] && SRC_DIR="$ORIG_BUNDLE/seed-1"

  mv "$SRC_DIR" "$MOVED_BUNDLE"
  rm -rf "$ORIG_BUNDLE"

  (cd "$MOVED_BUNDLE" && PATH="$REPO_ROOT/examples/repkv:$PATH" "$FUSS_BIN" -replay-bundle .) >/dev/null 2>&1
  REPLAY_RC=$?
  if [[ "$REPLAY_RC" -eq 0 ]]; then
    pass "Moved bundle replayed cleanly via 'fuss -replay-bundle .' (exit 0)"
  else
    fail "Moved bundle replay exited with $REPLAY_RC (expected 0)"
  fi
fi

echo "=== Check 3: SIGINT mid-power_cut (zero leaked mounts or orphan processes) ==="
if [[ -e /dev/fuse ]]; then
  "$FUSS_BIN" -target-config examples/repkv/repkv-power-cut.yaml -n=1 -seed=1 >/dev/null 2>&1 &
  FUSS_PID=$!

  sleep 3
  kill -INT "$FUSS_PID" 2>/dev/null || true
  wait "$FUSS_PID" 2>/dev/null || true
  sleep 1

  LEAKED_MOUNTS="$(mount | grep -i crashfs || true)"
  LEAKED_PROCS="$(pgrep -f 'repkv' || true)"

  if [[ -z "$LEAKED_MOUNTS" && -z "$LEAKED_PROCS" ]]; then
    pass "SIGINT mid-power_cut left 0 crashfs mounts and 0 orphan repkv processes"
  else
    [[ -n "$LEAKED_MOUNTS" ]] && echo "  Leaked mounts: $LEAKED_MOUNTS"
    [[ -n "$LEAKED_PROCS" ]] && echo "  Leaked procs:  $LEAKED_PROCS"
    fail "SIGINT mid-power_cut leaked resources"
  fi
else
  echo "[SKIP] /dev/fuse not present; run Check 3 inside your Linux /dev/fuse container."
fi

echo "----------------------------------------"
echo "Summary: $PASS passed, $FAIL failed"
[[ "$FAIL" -eq 0 ]]

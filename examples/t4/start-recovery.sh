#!/bin/sh
# Start one t4 node for t4-s3-wal-recovery.
# A power_cut restart runs this script again. The marker lives in the trial
# directory, outside --data-dir, so crashfs does not cover it.
# T4_WIPE_ON_RESTART=1 empties --data-dir on that second start. T4_WIPE_ON_RESTART=0
# leaves the torn crashfs directory in place.
set -eu
test -n "$T4_S3_ACCESS_KEY_ID"
test -n "$T4_S3_SECRET_ACCESS_KEY"
T4_BIN=$1
NODE_INDEX=$2
DATA_DIR=$3
CLIENT_PORT=$4
PEER_PORT=$5
METRICS_PORT=$6
OBJECT_STORE_URL=$7
TRIAL_DIR=$8
LEADER_WATCH_SEC="${T4_LEADER_WATCH_INTERVAL_SEC:-2}"
CHECKPOINT_ENTRIES="${T4_CHECKPOINT_ENTRIES:-50}"
FOLLOWER_START_DELAY_SEC="${T4_FOLLOWER_START_DELAY_SEC:-0}"
START_MARKER="${TRIAL_DIR}/started-node-${NODE_INDEX}"
if [ -f "$START_MARKER" ]; then
  if [ "${T4_WIPE_ON_RESTART:-0}" = "1" ]; then
    find "$DATA_DIR" -mindepth 1 -maxdepth 1 -exec rm -rf {} +
  fi
else
  if [ "$NODE_INDEX" != "0" ] && [ "$FOLLOWER_START_DELAY_SEC" -gt 0 ] 2>/dev/null; then
    sleep "$FOLLOWER_START_DELAY_SEC"
  fi
  : > "$START_MARKER"
fi
if [ "${T4_POLL_LEADER:-0}" = "1" ]; then
  (
    parent_pid="$$"
    while kill -0 "$parent_pid" 2>/dev/null; do
      code=$(curl -sS -o /dev/null -w '%{http_code}' --max-time 1 "http://127.0.0.1:${METRICS_PORT}/healthz/leader" 2>/dev/null || true)
      if [ "$code" = "200" ]; then
        tmp="${TRIAL_DIR}/leader_node.tmp.${NODE_INDEX}.$$"
        printf 'node_%s\n' "$NODE_INDEX" > "$tmp" && mv -f "$tmp" "${TRIAL_DIR}/leader_node"
      fi
      sleep 0.2
    done
  ) </dev/null >/dev/null 2>&1 &
fi
exec "$T4_BIN" run --node-id "node-$NODE_INDEX" --data-dir "$DATA_DIR" \
  --listen "127.0.0.1:$CLIENT_PORT" --peer-listen "127.0.0.1:$PEER_PORT" \
  --advertise-peer "127.0.0.1:$PEER_PORT" --metrics-addr "127.0.0.1:$METRICS_PORT" \
  --s3-endpoint "$OBJECT_STORE_URL" --s3-bucket fuss-t4 \
  --s3-prefix "trials/$(basename "$TRIAL_DIR")/" \
  --leader-watch-interval-sec "$LEADER_WATCH_SEC" \
  --checkpoint-entries "$CHECKPOINT_ENTRIES" \
  --enable-grpc-gateway

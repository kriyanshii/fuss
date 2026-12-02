#!/bin/sh
set -eu
unset REDISCLI_AUTH VALKEYCLI_AUTH

op=$1
target=$2
shift 2
client="$(dirname "$0")/resp-client"
cli=$(command -v redis-cli || command -v valkey-cli || true)

case "$op" in
  set)
    status=0
    reply=$("$client" "$cli" "$target" SET "$1" "$2") || status=$?
    case "$status" in
      0) [ "$reply" = OK ] ;;
      2)
        # Fuss cancels the process group at the workload deadline and
        # records an indeterminate write.
        exec sleep 3600
        ;;
      *) exit 1 ;;
    esac
    ;;
  get)
    "$client" "$cli" "$target" GET "$1" || exit 1
    ;;
  ready)
    [ "$("$client" "$cli" "$target" PING)" = PONG ] || exit 1
    marker="$1/uhaha-ready-$2"
    shift 2
    # With --noopenreads, only a leader that has applied a Raft tick
    # serves GET. A missing key is enough to verify the read barrier.
    for peer do
      if "$client" "$cli" "$peer" GET fuss-ready >/dev/null; then
        touch "$marker"
        printf 'READY %s\n' "$peer"
        exit 0
      fi
    done
    exit 1
    ;;
  *) exit 1 ;;
esac

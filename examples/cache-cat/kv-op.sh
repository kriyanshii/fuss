#!/bin/sh
set -eu

uhaha="$(dirname "$0")/../uhaha"
case "$1" in
  get|set)
    exec /bin/sh "$uhaha/kv-op.sh" "$@"
    ;;
  ready)
    unset REDISCLI_AUTH VALKEYCLI_AUTH
    client="$uhaha/resp-client"
    cli=$(command -v redis-cli || command -v valkey-cli || true)
    target=$2
    index=$4
    marker="$3/cache-cat-ready-$index"
    members=$((index + 1))
    shift 4

    [ "$("$client" "$cli" "$target" PING)" = PONG ] || exit 1
    info=$("$client" "$cli" "$target" INFO raft) || exit 1
    count=$(printf '%s\n' "$info" | awk -F: '$1 == "members" { sub(/\r$/, "", $2); print $2 }')
    [ "${count:-0}" -ge "$members" ] || exit 1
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

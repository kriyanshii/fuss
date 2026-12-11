#!/bin/sh
# redis-cli --raw -e client for plain SET and GET.
# -e makes a RESP error reply exit non-zero. Error text is captured and
# never printed. One TRY or MOVED hop is followed. A GET that is not a
# value exits 1. A SET that gets an explicit error exits 1. A SET with no
# reply stays up until Fuss hits workload.timeout.
set -eu
unset REDISCLI_AUTH

hang() {
  exec sleep 3600
}

limited_redis() {
  if command -v timeout >/dev/null 2>&1; then
    timeout 1 redis-cli "$@"
  else
    redis-cli "$@"
  fi
}

host_of() {
  printf '%s' "${1%%:*}"
}

port_of() {
  printf '%s' "${1##*:}"
}

first_line() {
  printf '%s\n' "$1" | head -n 1
}

# Prints one line: ok, absent, reject, hang, or "redirect <addr>".
classify() {
  status=$1
  reply=$2
  op=$3
  line=$(first_line "$reply")
  line=${line#(error) }
  line=${line#-}
  case $line in
    TRY\ *)
      addr=${line#TRY }
      addr=${addr%% *}
      printf 'redirect %s\n' "$addr"
      return
      ;;
    MOVED\ *)
      addr=${line##* }
      printf 'redirect %s\n' "$addr"
      return
      ;;
    ERR\ *|WRONGTYPE\ *|CLUSTERDOWN\ *|LOADING\ *|BUSY\ *|READONLY\ *)
      printf 'reject\n'
      return
      ;;
  esac
  if [ "$status" -ne 0 ]; then
    printf 'hang\n'
    return
  fi
  case $line in
    \(nil\)|"")
      if [ "$op" = get ]; then
        printf 'absent\n'
      else
        printf 'hang\n'
      fi
      ;;
    OK)
      printf 'ok\n'
      ;;
    *)
      if [ "$op" = get ]; then
        printf 'ok\n'
      else
        printf 'hang\n'
      fi
      ;;
  esac
}

# $1 addr, $2 op (set|get), $3 key, $4 value
# Prints the classifier line. For a successful get, the value is on the next line.
call_once() {
  addr=$1
  op=$2
  key=$3
  value=$4
  status=0
  if [ "$op" = set ]; then
    reply=$(limited_redis -e --raw -h "$(host_of "$addr")" -p "$(port_of "$addr")" SET "$key" "$value" 2>&1) || status=$?
  else
    reply=$(limited_redis -e --raw -h "$(host_of "$addr")" -p "$(port_of "$addr")" GET "$key" 2>&1) || status=$?
  fi
  kind=$(classify "$status" "$reply" "$op")
  case $kind in
    redirect\ *)
      printf '%s\n' "$kind"
      ;;
    ok)
      printf 'ok\n'
      if [ "$op" = get ]; then
        printf '%s\n' "$reply"
      fi
      ;;
    *)
      printf '%s\n' "$kind"
      ;;
  esac
}

finish() {
  op=$1
  kind=$2
  value=$3
  case $kind in
    ok)
      if [ "$op" = get ]; then
        printf '%s\n' "$value"
      fi
      exit 0
      ;;
    absent)
      exit 0
      ;;
    reject|redirect\ *)
      exit 1
      ;;
    *)
      if [ "$op" = get ]; then
        exit 1
      fi
      hang
      ;;
  esac
}

one_attempt() {
  op=$1
  addr=$2
  key=$3
  value=$4
  out=$(call_once "$addr" "$op" "$key" "$value")
  kind=$(printf '%s\n' "$out" | head -n 1)
  rest=$(printf '%s\n' "$out" | sed -n '2,$p')
  case $kind in
    redirect\ *)
      next=${kind#redirect }
      if [ -z "$next" ] || [ "$next" = "$addr" ]; then
        finish "$op" reject ""
      fi
      out=$(call_once "$next" "$op" "$key" "$value")
      kind=$(printf '%s\n' "$out" | head -n 1)
      rest=$(printf '%s\n' "$out" | sed -n '2,$p')
      case $kind in
        ok|absent)
          finish "$op" "$kind" "$rest"
          ;;
        *)
          finish "$op" "$kind" ""
          ;;
      esac
      ;;
    *)
      finish "$op" "$kind" "$rest"
      ;;
  esac
}

ready() {
  target=$1
  trial_dir=$2
  index=$3
  shift 3
  status=0
  pong=$(limited_redis -e --raw -h "$(host_of "$target")" -p "$(port_of "$target")" PING 2>/dev/null) || status=$?
  [ "$status" -eq 0 ] && [ "$pong" = PONG ] || exit 1
  for peer do
    status=0
    reply=$(limited_redis -e --raw -h "$(host_of "$peer")" -p "$(port_of "$peer")" GET fuss-barrier 2>&1) || status=$?
    kind=$(classify "$status" "$reply" get)
    case $kind in
      absent|ok)
        touch "$trial_dir/barrier-ready-$index"
        printf 'READY %s\n' "$peer"
        exit 0
        ;;
    esac
  done
  exit 1
}

op=${1:-}
case "$op" in
  put)
    [ $# -eq 4 ] || exit 2
    one_attempt set "$2" "$3" "$4"
    ;;
  get)
    [ $# -eq 3 ] || exit 2
    one_attempt get "$2" "$3" ""
    ;;
  ready)
    [ $# -ge 6 ] || exit 2
    shift
    ready "$@"
    ;;
  *)
    exit 2
    ;;
esac

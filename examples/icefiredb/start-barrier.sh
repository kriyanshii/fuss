#!/bin/sh
# 3-node IceFireDB launcher. Flags are -n, -a, -d, --advertise, --localtime.
# Node 0's first start bootstraps. Followers pass -j on the first start.
# A later start, including a power_cut restart, passes -j to the peer whose
# RAFT INFO state is Leader. An intact Raft store ignores that -j. An empty
# store must not bootstrap a second cluster. If no peer is leader, node 0
# omits -j and starts at once. Followers wait up to 5s for node 0 to report
# Leader and then pass -j to it. If it does not, they also omit -j and start,
# so a scope:all restart cannot block forever and all three processes can
# boot. The data
# directory is left in place. --openreads and --nosync are not passed.
set -eu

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

node_for() {
  case $1 in
    "$addr0") printf 'node_0\n' ;;
    "$addr1") printf 'node_1\n' ;;
    "$addr2") printf 'node_2\n' ;;
    *) return 1 ;;
  esac
}

write_leader() {
  name=$1
  [ -n "$name" ] || return 0
  tmp="$trial_dir/leader_node.tmp-$index"
  printf '%s\n' "$name" >"$tmp" || return 0
  mv -f "$tmp" "$trial_dir/leader_node"
}

# Followers answer GET with TRY <leader>. A nil GET is the leader, because
# follower reads stay closed. CLUSTERDOWN is not a leader answer. The file
# is outside every data directory. This process is started in its own session.
# The launcher execs into IceFireDB, so parent_pid is that process. The loop
# stops within one 0.2s sleep after it exits.
poll_leader() {
  parent_pid=$1
  while kill -0 "$parent_pid" 2>/dev/null; do
    status=0
    reply=$(limited_redis --raw -h "$(host_of "$advertise")" -p "$(port_of "$advertise")" GET fuss-barrier 2>/dev/null) || status=$?
    if [ "$status" -ne 0 ]; then
      sleep 0.2
      continue
    fi
    line=$(printf '%s\n' "$reply" | head -n 1)
    line=${line#(error) }
    line=${line#-}
    case $line in
      TRY\ *)
        leader=${line#TRY }
        leader=${leader%% *}
        if name=$(node_for "$leader"); then
          write_leader "$name"
        fi
        ;;
      MOVED\ *)
        leader=${line##* }
        if name=$(node_for "$leader"); then
          write_leader "$name"
        fi
        ;;
      ERR\ *|WRONGTYPE\ *|CLUSTERDOWN\ *|LOADING\ *|BUSY\ *|READONLY\ *)
        ;;
      *)
        write_leader "node_$index"
        ;;
    esac
    sleep 0.2
  done
}

if [ "${1:-}" = --poll ]; then
  index=$2
  trial_dir=$3
  advertise=$4
  addr0=$5
  addr1=$6
  addr2=$7
  poll_leader "$8"
  exit 0
fi

index=$1
trial_dir=$2
data_dir=$3
binary=$4
port=$5
advertise=$6
bootstrap=$7
addr0=$8
addr1=$9
addr2=${10}

# Hold the bind port while this script waits. A long wait lets some other
# local connection take the port, and IceFireDB then exits with "address
# already in use".
perl -MIO::Socket::INET -e 'my $p = shift; my $s; for (1..50) { $s = IO::Socket::INET->new(LocalHost=>"127.0.0.1",LocalPort=>$p,Proto=>"tcp",Listen=>1,ReuseAddr=>1); last if $s; select(undef,undef,undef,0.05) } $s or die $!; sleep 3600' "$port" &
holder=$!
sleep 0.05
if ! kill -0 "$holder" 2>/dev/null; then
  wait "$holder" || true
  exit 1
fi

release_port() {
  kill "$holder" 2>/dev/null || true
  wait "$holder" 2>/dev/null || true
}

raft_state_is_leader() {
  status=0
  reply=$(limited_redis --raw -h "$(host_of "$1")" -p "$(port_of "$1")" RAFT INFO state 2>/dev/null) || status=$?
  [ "$status" -eq 0 ] || return 1
  printf '%s\n' "$reply" | tr -d '\r' | grep -qx Leader
}

# A peer other than this node. Skip our own advertise address: this process
# is not listening yet, and the proxy would hold the call.
find_leader() {
  for peer in "$addr0" "$addr1" "$addr2"; do
    if [ "$peer" = "$advertise" ]; then
      continue
    fi
    if raft_state_is_leader "$peer"; then
      printf '%s\n' "$peer"
      return 0
    fi
  done
  return 1
}

# Own session, so a power_cut of the node process group does not kill this
# poller with the node. It exits on its own once the exec'd process is gone.
perl -MPOSIX -e 'POSIX::setsid(); exec @ARGV or die $!' \
  /bin/sh "$0" --poll "$index" "$trial_dir" "$advertise" "$addr0" "$addr1" "$addr2" "$$" \
  >/dev/null 2>&1 &

set -- -a "127.0.0.1:$port" --advertise "$advertise" -n "$((index + 1))" -d "$data_dir" \
  --localtime

if [ -f "$trial_dir/barrier-ready-$index" ]; then
  # One probe of the other peers. A scope:all cut leaves no leader until
  # this process starts. Node 0 omits -j. Followers give node 0 a few
  # seconds to become leader, then start anyway so an intact log can elect.
  if leader=$(find_leader); then
    set -- "$@" -j "$leader"
  elif [ "$index" -gt 0 ]; then
    n=0
    while [ "$n" -lt 50 ]; do
      if raft_state_is_leader "$bootstrap"; then
        set -- "$@" -j "$bootstrap"
        break
      fi
      n=$((n + 1))
      sleep 0.1
    done
  fi
elif [ "$index" -gt 0 ]; then
  prior="$trial_dir/barrier-ready-$((index - 1))"
  until [ -f "$prior" ]; do
    sleep 0.1
  done
  until raft_state_is_leader "$bootstrap"; do
    sleep 0.1
  done
  set -- "$@" -j "$bootstrap"
fi

release_port
exec "$binary" "$@"

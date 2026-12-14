#!/bin/sh
set -eu
endpoint=$1
op=$2
key=$3
value=${4-}
INFO_EXIT=${FUSS_INFO_EXIT_CODE:-120}

case "$op" in
    get)
        if etcdctl --endpoints="$endpoint" --command-timeout=2s get "$key" --consistency=l --print-value-only; then
            exit 0
        fi
        exit 1
        ;;
    put)
        err_file=$(mktemp)
        trap 'rm -f "$err_file"' EXIT
        set +e
        etcdctl --endpoints="$endpoint" --command-timeout=2s put "$key" "$value" >/dev/null 2>"$err_file"
        rc=$?
        set -e
        if [ "$rc" -eq 0 ]; then
            exit 0
        fi
        lower=$(tr '[:upper:]' '[:lower:]' < "$err_file")
        case "$lower" in
            *"leadership lost"*)
                printf 'ambiguous_raft_err leadership_lost\n' >&2
                exit "$INFO_EXIT"
                ;;
            *"apply timeout"*|*"deadline exceeded"*|*timeout*)
                printf 'ambiguous_transport timeout rc=%s\n' "$rc" >&2
                exit "$INFO_EXIT"
                ;;
            *"raft is already shut down"*)
                printf 'ambiguous_raft_err raft_shutdown\n' >&2
                exit "$INFO_EXIT"
                ;;
            *"server closed the connection"*|*"connection reset"*|*"broken pipe"*|*eof*|*"transport is closing"*)
                printf 'ambiguous_transport conn_closed rc=%s\n' "$rc" >&2
                exit "$INFO_EXIT"
                ;;
            *"connection refused"*|*"not leader"*|*"no leader"*|*notleader*|*moved*|*readonly*|*"read-only"*|*"permission denied"*|*"invalid argument"*|*"syntax error"*|*constraint*)
                exit 1
                ;;
            *)
                printf 'ambiguous_etcdctl rc=%s\n' "$rc" >&2
                exit "$INFO_EXIT"
                ;;
        esac
        ;;
    *) exit 2 ;;
esac

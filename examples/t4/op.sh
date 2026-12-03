#!/bin/sh
set -eu
endpoint=$1
op=$2
key=$3
value=$4
case "$op" in
    get) exec etcdctl --endpoints="$endpoint" --command-timeout=2s get "$key" --consistency=l --print-value-only ;;
    put)
        if etcdctl --endpoints="$endpoint" --command-timeout=2s put "$key" "$value"; then
            exit 0
        fi
        # A lost reply leaves the write indeterminate until the Fuss deadline.
        exec sleep 30
        ;;
    *) exit 2 ;;
esac

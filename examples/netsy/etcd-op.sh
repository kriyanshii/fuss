#!/bin/sh
set -eu

trial=$1
target=$2
op=$3
key=$4
value=$5
old=$6
certs=${FUSS_NETSY_CERTS:?set FUSS_NETSY_CERTS}

# Use observations of public metrics to aim faults at the two distinct roles.
# Publish the last unambiguous observation outside the database directory.
observe_roles() {
    primary=
    primary_count=0
    elector=
    elector_count=0
    for node in 0 1 2; do
        port=$(cat "$trial/health-port-$node" 2>/dev/null) || continue
        metrics=$(curl -fsS --max-time .15 "http://127.0.0.1:$port/metrics" 2>/dev/null) || continue
        if printf '%s\n' "$metrics" | grep -qx 'netsy_state_primary{state="active"} 1'; then
            primary=$node
            primary_count=$((primary_count + 1))
            sample=$(printf '%s\n' "$metrics" | awk '
                /^netsy_committed_revision / { committed = $2 }
                /^netsy_primary_object_storage_revision / { stored = $2 }
                /^netsy_primary_write_path\{path="quorum"\} / { quorum = $2 }
                END { if (committed != "" && stored != "" && quorum == 1 && committed > stored)
                    printf "committed=%s stored=%s", committed, stored }
            ')
            if [ -n "$sample" ]; then
                printf '%s primary=node_%s %s\n' "$(date -u +%FT%TZ)" "$node" "$sample" >> "$trial/quorum-samples.log"
            fi
        fi
        if printf '%s\n' "$metrics" | grep -qx 'netsy_state_elector{state="leader"} 1'; then
            elector=$node
            elector_count=$((elector_count + 1))
        fi
    done
    if [ "$primary_count" -eq 1 ]; then
        publish_role primary "$primary"
    fi
    if [ "$elector_count" -eq 1 ]; then
        publish_role elector "$elector"
    fi
}

publish_role() {
    file="$trial/$1"
    if ! grep -qx "node_$2" "$file" 2>/dev/null; then
        printf 'node_%s\n' "$2" > "$file.$$"
        mv -f "$file.$$" "$file"
        printf '%s %s=node_%s\n' "$(date -u +%FT%TZ)" "$1" "$2" >> "$trial/roles.log"
    fi
}

# Final read-back uses the same client endpoints and TLS credentials.
observe_roles

etcd() {
    etcdctl --endpoints="https://$target" --cacert="$certs/ca.crt" \
        --cert="$certs/client.crt" --key="$certs/client.key" \
        --dial-timeout=400ms --command-timeout=800ms "$@" 2>> "$trial/client-errors.log"
}

case "$op" in
    get)
        etcd get "$key" --consistency=l --print-value-only
        exit 0
        ;;
    put|cas)
        # Netsy accepts only equality on mod_revision. Bind the observed
        # value to its revision before submitting the mutation.
        snapshot=$(etcd --write-out=json get "$key" --consistency=l) || exit 1
        revision=$(printf '%s\n' "$snapshot" | jq -er '
            if ((.kvs // []) | length) == 0 then 0
            else .kvs[0].mod_revision | tonumber | select(. > 0 and . == floor)
            end
        ') || exit 1
        if [ "$op" = cas ]; then
            observed=$(printf '%s\n' "$snapshot" | jq -er '(.kvs[0].value // "") | @base64d') || exit 1
            [ "$observed" = "$old" ] || exit 1
        fi

        if reply=$(printf 'mod("%s") = "%s"\n\nput %s %s\n\nget %s\n\n' \
             "$key" "$revision" "$key" "$value" "$key" | etcd --write-out=simple txn); then
            case "$(printf '%s\n' "$reply" | sed -n '1p')" in
                SUCCESS) exit 0 ;;
                FAILURE) exit 1 ;;
            esac
        fi
        ;;
    *) exit 2 ;;
esac

# exec_op maps an exit error to fail and its deadline to info.
# An RPC error can leave a write committed, so wait for the operation deadline.
exec sleep 10

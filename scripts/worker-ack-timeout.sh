#!/bin/sh
set -eu

# Run where rabbitmqctl is available, with operator access to the broker node.
# Raises the acknowledgement timeout of the worker ready queues with a policy.
# The node keeps running, so its users, permissions, queues and messages stay.
if [ "$#" -gt 2 ]; then
    printf '%s\n' 'Usage: worker-ack-timeout.sh [VHOST [TIMEOUT_MS]]' >&2
    exit 2
fi
vhost="${1:-/}"
# Keep this above twice MAX_ATTEMPT_TIMEOUT plus a margin.
timeout_ms="${2:-10800000}"
case "$timeout_ms" in
    ''|0*|*[!0123456789]*)
        printf '%s\n' 'The timeout must be a positive number of milliseconds' >&2
        exit 2 ;;
esac
policy=el-capitan-worker-ack-timeout

# This script can arrive on standard input, which its commands must not read.
broker() {
    rabbitmqctl -q "$@" < /dev/null
}

fail() {
    printf '%s\n' "$1" >&2
    exit 1
}

# Prints each ready queue whose effective timeout is missing or too short, with
# the policy that applies to it.
short_queues() {
    queues=$(broker list_queues -p "$vhost" --no-table-headers name policy effective_policy_definition)
    printf '%s\n' "$queues" |
        awk -F '\t' -v wanted="$timeout_ms" '
            $1 ~ /^workflow[.]v1[.]ready[.]/ {
                actual = 0
                if (match($3, /"consumer-timeout">>,[ ]*[0-9]+/)) {
                    actual = substr($3, RSTART, RLENGTH)
                    sub(/.*[^0-9]/, "", actual)
                }
                if (actual + 0 < wanted + 0) print $1 "\t" $2
            }'
}

broker await_startup
policies=$(broker list_policies -p "$vhost" --no-table-headers)
current=$(printf '%s\n' "$policies" |
    awk -F '\t' -v policy="$policy" '$2 == policy { print $5 }')
current_ms=$(printf '%s' "$current" | sed -n 's/^{"consumer-timeout":\([0-9]*\)}$/\1/p')
if [ -n "$current" ] && [ -z "$current_ms" ]; then
    fail "Policy $policy has other settings. Set consumer-timeout in it by hand."
fi

# RabbitMQ applies one policy to a queue, so adding this one could replace the
# settings of a policy that already applies.
queues=$(broker list_queues -p "$vhost" --no-table-headers name policy)
other=$(printf '%s\n' "$queues" | awk -F '\t' -v policy="$policy" '
    $1 ~ /^workflow[.]v1[.]ready[.]/ && $2 != "" && $2 != policy { print $2; exit }')
short=$(short_queues)
if [ -n "$other" ]; then
    if [ -n "$short" ]; then
        fail "Policy $other already applies to the ready queues. Add consumer-timeout to it by hand."
    fi
elif [ "${current_ms:-0}" -lt "$timeout_ms" ]; then
    broker set_policy -p "$vhost" --apply-to quorum_queues "$policy" \
        '^workflow[.]v1[.]ready[.]' "{\"consumer-timeout\":$timeout_ms}"
fi

short=$(short_queues)
if [ -n "$short" ]; then
    printf '%s\n' "$short" >&2
    fail "These ready queues still have a timeout below $timeout_ms ms."
fi
printf 'Worker ready queues on virtual host %s allow at least %s ms before acknowledgement\n' "$vhost" "$timeout_ms"
printf '%s\n' 'Workers that are already connected keep their previous timeout until they reconnect'

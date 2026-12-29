#!/bin/sh
set -eu

# Run where rabbitmqctl is available, with operator access to the broker node.
# Installs the policy that gives El Capitan's worker ready queues a long enough
# acknowledgement timeout, or confirms it. The node keeps running, so its users,
# permissions, queues and messages stay.
#
# RabbitMQ applies one policy to a queue, the matching one with the highest
# priority. This policy matches every ready queue and must outrank all other queue
# policies of the virtual host, so it also applies to queues declared later. The
# engine checks the same contract in broker_administrator.go before it issues
# credentials.
policy=el-capitan-worker-ack-timeout
pattern='^workflow[.]v1[.]ready[.]'
apply_to=quorum_queues
preferred_priority=100
default_timeout_ms=10800000

fail() {
    printf '%s\n' "$1" >&2
    exit 1
}

if [ "$#" -gt 2 ]; then
    printf '%s\n' 'Usage: [MAX_ATTEMPT_TIMEOUT=1h] worker-ack-timeout.sh [VHOST [TIMEOUT_MS]]' >&2
    exit 2
fi
vhost="${1:-/}"
timeout_ms="${2:-}"
case "$timeout_ms" in
    0*|*[!0123456789]*)
        printf '%s\n' 'The timeout must be a positive number of milliseconds' >&2
        exit 2 ;;
esac

# Prints a Go duration such as 1h30m in milliseconds.
duration_ms() {
    printf '%s\n' "$1" | awk '
        BEGIN { unit["h"] = 3600000; unit["m"] = 60000; unit["s"] = 1000; unit["ms"] = 1 }
        !/^([0-9]+([.][0-9]+)?(h|ms|m|s))+$/ { exit 1 }
        {
            while (match($0, /^[0-9.]+/)) {
                value = substr($0, 1, RLENGTH)
                $0 = substr($0, RLENGTH + 1)
                match($0, /^[a-z]+/)
                total += value * unit[substr($0, 1, RLENGTH)]
                $0 = substr($0, RLENGTH + 1)
            }
            printf "%.0f\n", total
        }'
}

# A notification received during a reconnect can wait for one attempt before its
# own starts. The timeout must exceed two attempts, and the default adds a third
# as margin. Without MAX_ATTEMPT_TIMEOUT the engine allows one hour.
attempt_ms=$(duration_ms "${MAX_ATTEMPT_TIMEOUT:-1h}") ||
    fail "MAX_ATTEMPT_TIMEOUT must be a duration in h, m, s or ms, such as 90m"
if [ -n "$timeout_ms" ] && [ "$timeout_ms" -le "$((2 * attempt_ms))" ]; then
    fail "The timeout must be longer than twice MAX_ATTEMPT_TIMEOUT (${MAX_ATTEMPT_TIMEOUT:-1h}), $((2 * attempt_ms)) ms"
fi
if [ "$((3 * attempt_ms))" -gt "$default_timeout_ms" ]; then
    default_timeout_ms=$((3 * attempt_ms))
fi
timeout_ms=${timeout_ms:-$default_timeout_ms}

# This script can arrive on standard input, which its commands must not read.
broker() {
    rabbitmqctl -q "$@" < /dev/null
}

broker await_startup
policies=$(broker list_policies -p "$vhost" --no-table-headers)

# The columns are vhost, name, pattern, apply-to, definition and priority.
own_policy() {
    printf '%s\n' "$policies" | awk -F '\t' -v policy="$policy" -v column="$1" '$2 == policy { print $column }'
}
# Prints the other policy that could apply to a quorum queue with the highest
# priority. Its pattern is ignored, because a pattern can match any later queue.
rival=$(printf '%s\n' "$policies" | awk -F '\t' -v policy="$policy" '
    $2 != policy && ($4 == "all" || $4 == "queues" || $4 == "quorum_queues") && (name == "" || $6 + 0 > highest) {
        name = $2; highest = $6 + 0
    }
    END { if (name != "") print highest "\t" name }')
rival_priority=${rival%%	*}
rival_name=${rival#*	}

definition=$(own_policy 5)
priority=$(own_policy 6)
current_ms=$(printf '%s' "$definition" | sed -n 's/.*"consumer-timeout":\([0-9][0-9]*\).*/\1/p')
current_ms=${current_ms:-0}
if [ -n "$definition" ] && { [ "$(own_policy 3)" != "$pattern" ] || [ "$(own_policy 4)" != "$apply_to" ]; }; then
    fail "Policy $policy has another pattern or queue type. Set it to $pattern for $apply_to, or delete it."
fi

if [ -z "$definition" ] || [ "$current_ms" -lt "$timeout_ms" ] ||
    { [ -n "$rival" ] && [ "$rival_priority" -ge "$priority" ]; }; then
    if [ "$current_ms" -gt "$timeout_ms" ]; then
        timeout_ms=$current_ms
    fi
    if [ "${priority:-0}" -lt "$preferred_priority" ]; then
        priority=$preferred_priority
    fi
    if [ -n "$rival" ] && [ "$rival_priority" -ge "$priority" ]; then
        fail "Policy $rival_name has priority $rival_priority and could replace $policy. Lower it below $priority."
    fi
    if [ -n "$definition" ] && [ "$definition" != "{\"consumer-timeout\":$current_ms}" ]; then
        fail "Policy $policy has other settings. Set it by hand with consumer-timeout $timeout_ms and priority $priority."
    fi
    replaced=$(broker list_queues -p "$vhost" --no-table-headers name policy | awk -F '\t' -v policy="$policy" '
        $1 ~ /^workflow[.]v1[.]ready[.]/ && $2 != "" && $2 != policy { print $2; exit }')
    if [ -n "$replaced" ]; then
        fail "Policy $replaced applies to the ready queues. Create $policy by hand with its settings and consumer-timeout $timeout_ms."
    fi
    broker set_policy -p "$vhost" --priority "$priority" --apply-to "$apply_to" \
        "$policy" "$pattern" "{\"consumer-timeout\":$timeout_ms}"
fi

# Confirms the timeout on the queues that exist now, with the policy they use.
queues=$(broker list_queues -p "$vhost" --no-table-headers name policy effective_policy_definition)
short=$(printf '%s\n' "$queues" | awk -F '\t' -v wanted="$timeout_ms" '
    $1 ~ /^workflow[.]v1[.]ready[.]/ {
        actual = 0
        if (match($3, /"consumer-timeout">>,[ ]*[0-9]+/)) {
            actual = substr($3, RSTART, RLENGTH)
            sub(/.*[^0-9]/, "", actual)
        }
        if (actual + 0 < wanted + 0) print $1 "\t" $2
    }')
if [ -n "$short" ]; then
    printf '%s\n' "$short" >&2
    fail "These ready queues still have a timeout below $timeout_ms ms."
fi
printf 'Worker ready queues on virtual host %s allow at least %s ms before acknowledgement\n' "$vhost" "$timeout_ms"
if [ -n "$rival" ]; then
    printf 'Other queue policies, such as %s, do not apply to these queues\n' "$rival_name"
fi
printf '%s\n' 'Workers that are already connected keep their previous timeout until they reconnect'

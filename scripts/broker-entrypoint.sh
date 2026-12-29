#!/bin/sh
set -eu

# Starts a command in the Compose broker image under the node name that the data
# volume was written with. RabbitMQ stores users, queues and messages under
# rabbit@<hostname>. Earlier releases used the container ID as the hostname, so a
# recreated container would otherwise start an empty node beside the retained one.
data=${RABBITMQ_DATA_DIR:-/var/lib/rabbitmq}/mnesia
host=${BROKER_NODE_HOST:-}

stored=
count=0
selected=
for directory in "$data"/rabbit@*; do
    case "$directory" in *-plugins-expand) continue ;; esac
    if [ -d "$directory" ]; then
        node=${directory##*/rabbit@}
        stored="$stored $node"
        count=$((count + 1))
        if [ "$node" = "$host" ]; then
            selected=yes
        fi
    fi
done

# Starting a node that the volume does not hold would hide the stored data. An
# empty volume accepts any name.
if [ -z "$host" ]; then
    if [ "$count" -gt 1 ]; then
        printf 'The broker volume holds data of several nodes:%s\n' "$stored" >&2
        printf '%s\n' 'Set BROKER_NODE_HOST to the one to use. The others stay in the volume.' >&2
        exit 1
    fi
    host=${node:-}
elif [ "$count" -gt 0 ] && [ -z "$selected" ]; then
    printf 'BROKER_NODE_HOST is %s, but the broker volume only holds data of:%s\n' "$host" "$stored" >&2
    exit 1
fi

if [ -n "$host" ] && [ "$host" != "$(hostname)" ]; then
    printf 'NODENAME=rabbit@%s\n' "$host" > /etc/rabbitmq/rabbitmq-env.conf
    if ! grep -Eq "[[:space:]]$host\$" /etc/hosts; then
        printf '127.0.0.1 %s\n' "$host" >> /etc/hosts
    fi
fi
exec docker-entrypoint.sh "$@"

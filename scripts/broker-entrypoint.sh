#!/bin/sh
set -eu

# Starts a command in the Compose broker image under the node name that the data
# volume was written with. RabbitMQ stores users, queues and messages under
# rabbit@<hostname>. Earlier releases used the container ID as the hostname, so a
# recreated container would otherwise start an empty node beside the retained one.
data=${RABBITMQ_DATA_DIR:-/var/lib/rabbitmq}/mnesia
host=${BROKER_NODE_HOST:-}

if [ -z "$host" ]; then
    for directory in "$data"/rabbit@*; do
        case "$directory" in *-plugins-expand) continue ;; esac
        if [ ! -d "$directory" ]; then
            continue
        fi
        if [ -n "$host" ]; then
            printf 'The broker volume holds data of the nodes %s and %s.\n' "$host" "${directory##*/rabbit@}" >&2
            printf '%s\n' 'Set BROKER_NODE_HOST to the one to use. The other stays in the volume.' >&2
            exit 1
        fi
        host=${directory##*/rabbit@}
    done
fi

if [ -n "$host" ] && [ "$host" != "$(hostname)" ]; then
    printf 'NODENAME=rabbit@%s\n' "$host" > /etc/rabbitmq/rabbitmq-env.conf
    if ! grep -Eq "[[:space:]]$host\$" /etc/hosts; then
        printf '127.0.0.1 %s\n' "$host" >> /etc/hosts
    fi
fi
exec docker-entrypoint.sh "$@"

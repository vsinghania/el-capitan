#!/bin/sh
set -eu

# Prepares the Compose broker before the engine and its workers use it. Safe to
# repeat. Users, queues and messages stay. The optional management identity can
# only be used by the engine, and gets no queue access.
user=provisioner

# This script's commands must not read its standard input.
broker() {
    rabbitmqctl -q "$@" < /dev/null
}

broker await_startup
if [ -n "${RABBITMQ_MANAGEMENT_PASSWORD:-}" ]; then
    if broker list_users --no-table-headers | awk -F '\t' -v user="$user" '$1 == user { found = 1 } END { exit !found }'; then
        printf '%s\n' "$RABBITMQ_MANAGEMENT_PASSWORD" | rabbitmqctl -q change_password "$user" > /dev/null
    else
        printf '%s\n' "$RABBITMQ_MANAGEMENT_PASSWORD" | rabbitmqctl -q add_user "$user" > /dev/null
    fi
    # Creating users needs the administrator tag.
    broker set_user_tags "$user" administrator
    printf 'Tenant provisioning can use the RabbitMQ user %s\n' "$user"
else
    printf '%s\n' 'Tenant provisioning is off. Run make env to add its RabbitMQ user.'
fi
sh "$(dirname "$0")/worker-ack-timeout.sh"

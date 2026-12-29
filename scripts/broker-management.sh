#!/bin/sh
set -eu

# Run where rabbitmqctl is available, with operator access to the broker node.
# Enables the RabbitMQ Management API and creates the user that the engine
# provisions tenants with. The node keeps running, so its other users, queues
# and messages stay. For local development.
user=${RABBITMQ_MANAGEMENT_USER:-provisioner}
password=${RABBITMQ_MANAGEMENT_PASSWORD:?Set RABBITMQ_MANAGEMENT_PASSWORD}

# This script can arrive on standard input, which its commands must not read.
broker() {
    rabbitmqctl -q "$@" < /dev/null
}

broker await_startup
rabbitmq-plugins -q enable rabbitmq_management < /dev/null > /dev/null
if broker list_users --no-table-headers | awk -F '\t' -v user="$user" '$1 == user { found = 1 } END { exit !found }'; then
    printf '%s\n' "$password" | rabbitmqctl -q change_password "$user" > /dev/null
else
    printf '%s\n' "$password" | rabbitmqctl -q add_user "$user" > /dev/null
fi
# Creating users needs the administrator tag. The user gets no queue access.
broker set_user_tags "$user" administrator
printf 'RabbitMQ management is enabled for user %s\n' "$user"

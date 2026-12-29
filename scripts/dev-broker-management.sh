#!/bin/sh
set -eu

# Prepares the Compose broker for tenant provisioning by an engine on the host.
cd "$(dirname "$0")/.."

# Process variables take precedence over .env, as they do in Compose. An empty
# value turns provisioning off.
if [ -z "${RABBITMQ_MANAGEMENT_PASSWORD+set}" ] && [ -f .env ]; then
    RABBITMQ_MANAGEMENT_PASSWORD=$(. ./.env; printf '%s' "${RABBITMQ_MANAGEMENT_PASSWORD:-}")
fi
if [ -z "${RABBITMQ_MANAGEMENT_PASSWORD:-}" ]; then
    printf '%s\n' 'RabbitMQ management is not configured. Run make env to add it.'
    exit
fi
export RABBITMQ_MANAGEMENT_PASSWORD
docker compose exec -T -e RABBITMQ_MANAGEMENT_PASSWORD rabbitmq sh -s < scripts/broker-management.sh
docker compose up -d --wait rabbitmq-management

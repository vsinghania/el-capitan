#!/bin/sh
set -eu

cd "$(dirname "$0")/.."

if [ -e .env ]; then
    printf '%s\n' 'Kept existing .env'
else
    umask 077
    set -C

    postgres_password=$(openssl rand -hex 24)
    postgres_port=${POSTGRES_PORT:-54329}

    cat > .env <<EOF
POSTGRES_PASSWORD='$postgres_password'
POSTGRES_PORT='$postgres_port'
DATABASE_URL='postgres://workflow:$postgres_password@127.0.0.1:$postgres_port/workflow?sslmode=disable'
EOF

    printf '%s\n' 'Created private .env with a generated local database password'
fi

if ! grep -q '^BROKER_URL=' .env; then
    if grep -q '^RABBITMQ_PASSWORD=' .env; then
        printf '%s\n' 'Set BROKER_URL for the existing RabbitMQ configuration; values were preserved' >&2
        exit 1
    fi

    rabbitmq_password=$(openssl rand -hex 24)
    rabbitmq_port=${RABBITMQ_PORT:-56729}
    cat >> .env <<EOF
RABBITMQ_PASSWORD='$rabbitmq_password'
RABBITMQ_PORT='$rabbitmq_port'
BROKER_URL='amqp://workflow:$rabbitmq_password@127.0.0.1:$rabbitmq_port/'
EOF
    printf '%s\n' 'Added missing broker configuration without changing database settings'
fi

# RABBITMQ_PASSWORD marks the Compose broker. Another broker needs its own
# management identity.
if ! grep -q '^BROKER_MANAGEMENT_URL=' .env && grep -q '^RABBITMQ_PASSWORD=' .env; then
    management_password=$(openssl rand -hex 24)
    broker_port=$(. ./.env; printf '%s' "${RABBITMQ_PORT:-56729}")
    management_port=${RABBITMQ_MANAGEMENT_PORT:-$((broker_port + 1000))}
    cat >> .env <<EOF
RABBITMQ_MANAGEMENT_PASSWORD='$management_password'
RABBITMQ_MANAGEMENT_PORT='$management_port'
BROKER_MANAGEMENT_URL='http://provisioner:$management_password@127.0.0.1:$management_port'
EOF
    printf '%s\n' 'Added RabbitMQ management settings for tenant provisioning'
fi

# Another key could not decrypt the stored broker passwords, so this one is kept.
if ! grep -q '^BROKER_CREDENTIALS_ENCRYPTION_KEY=' .env; then
    printf "BROKER_CREDENTIALS_ENCRYPTION_KEY='%s'\n" "$(openssl rand -hex 32)" >> .env
    printf '%s\n' 'Added a generated key that encrypts stored broker passwords'
fi

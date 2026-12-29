#!/bin/sh
set -eu

cd "$(dirname "$0")/.."
project="el-capitan-demo-$(pwd -P | openssl dgst -sha256 | awk '{print substr($NF,1,12)}')"
export WORKFLOW_COMPOSE_ENV_FILE=.env.demo
export POSTGRES_PORT="${DEMO_POSTGRES_PORT:-54339}"
export RABBITMQ_PORT="${DEMO_RABBITMQ_PORT:-56739}"
export WORKFLOW_HTTP_PORT="${DEMO_HTTP_PORT:-8089}"
# Compose gives shell variables precedence over --env-file. The demo owns
# these inputs even when the caller has exported the regular project's .env.
unset POSTGRES_PASSWORD RABBITMQ_PASSWORD COMPOSE_DATABASE_URL COMPOSE_BROKER_URL
unset COMPOSE_FILE WORKFLOW_COMPOSE_IMAGE
unset RABBITMQ_MANAGEMENT_PASSWORD BROKER_CREDENTIAL_KEY COMPOSE_BROKER_MANAGEMENT_URL

if [ "$1" = stop ]; then
    if [ -f .env.demo ]; then
        docker compose -p "$project" --env-file .env.demo stop
    fi
    exit
fi

if [ ! -f .env.demo ]; then
    (
        umask 077
        set -C
        postgres_password=$(openssl rand -hex 24)
        rabbitmq_password=$(openssl rand -hex 24)
        printf "POSTGRES_PASSWORD='%s'\nRABBITMQ_PASSWORD='%s'\n" "$postgres_password" "$rabbitmq_password" > .env.demo
    )
fi
if ! grep -q '^RABBITMQ_MANAGEMENT_PASSWORD=' .env.demo; then
    printf "RABBITMQ_MANAGEMENT_PASSWORD='%s'\nBROKER_CREDENTIAL_KEY='%s'\n" \
        "$(openssl rand -hex 24)" "$(openssl rand -base64 32)" >> .env.demo
fi

printf '%s\n' 'Starting the development demo (PostgreSQL, RabbitMQ, migrations and engine)...'
docker compose -p "$project" --env-file .env.demo up -d --build --wait --wait-timeout 90
docker compose -p "$project" --env-file .env.demo up -d --wait --wait-timeout 90 rabbitmq
docker compose -p "$project" --env-file .env.demo exec -T rabbitmq sh -s < scripts/worker-ack-timeout.sh
RABBITMQ_MANAGEMENT_PASSWORD=$(. ./.env.demo; printf '%s' "$RABBITMQ_MANAGEMENT_PASSWORD") \
    docker compose -p "$project" --env-file .env.demo exec -T -e RABBITMQ_MANAGEMENT_PASSWORD rabbitmq \
    sh -s < scripts/broker-management.sh
npm ci --prefix sdk/typescript
npm run build --prefix sdk/typescript

worker=$(mktemp "${TMPDIR:-/tmp}/el-capitan-demo-worker.XXXXXXXX")
trap 'rm -f "$worker"' 0
go build -o "$worker" ./sdk/go/examples/demo-worker
node sdk/typescript/examples/demo.mjs "$project" "$worker"

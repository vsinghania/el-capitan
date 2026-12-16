#!/bin/sh
set -eu

image=${1:?Supply a locally available engine image}
cd "$(dirname "$0")/.."
file=$(mktemp)
project="el-capitan-smoke-$(openssl rand -hex 5)"
export WORKFLOW_COMPOSE_ENV_FILE="$file"
export WORKFLOW_COMPOSE_IMAGE="$image"
export WORKFLOW_HTTP_PORT="${SMOKE_HTTP_PORT:-28095}"
export POSTGRES_PORT="${SMOKE_POSTGRES_PORT:-25495}"
export RABBITMQ_PORT="${SMOKE_RABBITMQ_PORT:-25695}"
unset COMPOSE_DATABASE_URL COMPOSE_BROKER_URL

compose() {
    docker compose -p "$project" --env-file "$file" "$@"
}

cleanup() {
    compose stop || true
    rm -f "$file"
}
trap cleanup 0

printf 'POSTGRES_PASSWORD=%s\nRABBITMQ_PASSWORD=%s\n' "$(openssl rand -hex 24)" "$(openssl rand -hex 24)" > "$file"
compose up --no-build -d --wait --wait-timeout 90
migrate=$(compose ps -a -q migrate)
test "$(docker inspect --format '{{.State.ExitCode}}' "$migrate")" = 0
curl --fail --silent --show-error --max-time 5 "http://127.0.0.1:$WORKFLOW_HTTP_PORT/healthz"
curl --fail --silent --show-error --max-time 5 "http://127.0.0.1:$WORKFLOW_HTTP_PORT/readyz"
test "$(compose exec -T workflow-engine id -u)" = 65534
compose exec -T workflow-engine test -f /usr/share/licenses/el-capitan/go/LICENSE

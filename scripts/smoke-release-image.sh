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
export RABBITMQ_MANAGEMENT_PORT=0
export COMPOSE_FILE=compose.yaml:compose.host.yaml
unset POSTGRES_PASSWORD RABBITMQ_PASSWORD COMPOSE_DATABASE_URL COMPOSE_BROKER_URL
unset RABBITMQ_MANAGEMENT_PASSWORD COMPOSE_BROKER_MANAGEMENT_URL COMPOSE_WORKER_BROKER_URL BROKER_NODE_HOST MAX_ATTEMPT_TIMEOUT
unset BROKER_CREDENTIALS_ENCRYPTION_KEY

compose() {
    docker compose -p "$project" --env-file "$file" "$@"
}

cleanup() {
    result=$?
    trap - 0 HUP INT TERM
    if ! compose down --volumes --remove-orphans; then
        if [ "$result" -eq 0 ]; then
            result=1
        fi
    fi
    rm -f "$file"
    exit "$result"
}
trap cleanup 0
trap 'exit 129' HUP
trap 'exit 130' INT
trap 'exit 143' TERM

printf 'POSTGRES_PASSWORD=%s\nRABBITMQ_PASSWORD=%s\n' "$(openssl rand -hex 24)" "$(openssl rand -hex 24)" > "$file"
compose up --no-build -d --wait --wait-timeout 90
migrate=$(compose ps -a -q migrate)
test "$(docker inspect --format '{{.State.ExitCode}}' "$migrate")" = 0
curl --fail --silent --show-error --max-time 5 "http://127.0.0.1:$WORKFLOW_HTTP_PORT/healthz"
curl --fail --silent --show-error --max-time 5 "http://127.0.0.1:$WORKFLOW_HTTP_PORT/readyz"
test "$(compose exec -T el-capitan id -u)" = 65534
compose exec -T el-capitan test -f /usr/share/licenses/el-capitan/go/LICENSE
# Administrative commands override the default command and start no server.
compose run --rm --no-deps -T migrate check
compose run --rm --no-deps -T migrate operator-key create --name smoke > /dev/null

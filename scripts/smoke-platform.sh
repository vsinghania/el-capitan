#!/bin/sh
set -eu

# Runs compose.yaml as make up does, in its own project and on its own stand-in for
# dark-platform, so it touches no other stack. Checks the network boundary, tenant
# provisioning from a container, a worker of another product, recovery from
# restarts, retained data and failed initialization. Needs Docker, Go and jq.
#
# SMOKE_SUBNET=10.213.60 selects the addresses if Docker has no free range left.
cd "$(dirname "$0")/.."
scratch=$(mktemp -d)
project="el-capitan-platform-smoke-$(openssl rand -hex 5)"
network="$project-shared"
neighbor="$project-neighbor"
worker="$project-worker"
export COMPOSE_PROJECT_NAME="$project"
export COMPOSE_FILE="compose.yaml:$scratch/override.yaml"
export COMPOSE_PATH_SEPARATOR=:
export WORKFLOW_COMPOSE_ENV_FILE="$scratch/env"
export WORKFLOW_HTTP_PORT="${SMOKE_HTTP_PORT:-28096}"
# Docker selects a free port.
export POSTGRES_PORT=0
export WORKFLOW_COMPOSE_IMAGE="${1:-$project}"
unset POSTGRES_PASSWORD RABBITMQ_PASSWORD RABBITMQ_MANAGEMENT_PASSWORD COMPOSE_DATABASE_URL COMPOSE_BROKER_URL
unset COMPOSE_BROKER_MANAGEMENT_URL COMPOSE_WORKER_BROKER_URL BROKER_NODE_HOST MAX_ATTEMPT_TIMEOUT
unset BROKER_CREDENTIALS_ENCRYPTION_KEY

compose() {
    docker compose --env-file "$scratch/env" "$@"
}

cleanup() {
    result=$?
    trap - 0 HUP INT TERM
    if [ "$result" -ne 0 ]; then
        compose ps --all >&2 || true
        compose logs --tail 30 >&2 || true
        docker logs --tail 30 "$worker" >&2 || true
    fi
    docker rm --force "$worker" "$neighbor" > /dev/null 2>&1 || true
    compose down --volumes --remove-orphans > /dev/null 2>&1 || result=1
    docker network rm "$network" > /dev/null || result=1
    if [ "$WORKFLOW_COMPOSE_IMAGE" = "$project" ]; then
        docker image rm "$project" > /dev/null || true
    fi
    rm -rf "$scratch"
    exit "$result"
}

fail() {
    printf 'FAILED: %s\n' "$1" >&2
    exit 1
}

passed() {
    printf 'ok: %s\n' "$1"
}

(
    umask 077
    for name in POSTGRES_PASSWORD RABBITMQ_PASSWORD RABBITMQ_MANAGEMENT_PASSWORD; do
        printf '%s=%s\n' "$name" "$(openssl rand -hex 24)"
    done > "$scratch/env"
    printf 'BROKER_CREDENTIALS_ENCRYPTION_KEY=%s\n' "$(openssl rand -hex 32)" >> "$scratch/env"
)
printf 'networks:\n  platform:\n    name: %s\n' "$network" > "$scratch/override.yaml"
if [ -n "${SMOKE_SUBNET:-}" ]; then
    printf '  default:\n    ipam:\n      config:\n        - subnet: %s.0/25\n' "$SMOKE_SUBNET" >> "$scratch/override.yaml"
    docker network create --subnet "$SMOKE_SUBNET.128/25" "$network" > /dev/null
else
    docker network create "$network" > /dev/null
fi
trap cleanup 0
trap 'exit 129' HUP
trap 'exit 130' INT
trap 'exit 143' TERM

if [ "$WORKFLOW_COMPOSE_IMAGE" = "$project" ]; then
    compose build --quiet migrate
fi
CGO_ENABLED=0 GOOS=linux go build -o "$scratch/worker" ./sdk/go/examples/sha256-worker
chmod 755 "$scratch" "$scratch/worker"

start() {
    compose up -d --no-build --wait --wait-timeout "${1:-120}" > "$scratch/up.log" 2>&1
}

# The neighbor stands for another product. It answers to this project's service
# names, which must not divert the engine from its own database and broker.
docker run --detach --name "$neighbor" --network "$network" --network-alias postgres --network-alias rabbitmq \
    --entrypoint sleep "$WORKFLOW_COMPOSE_IMAGE" 3600 > /dev/null
start || { cat "$scratch/up.log" >&2; fail 'the stack did not become ready'; }
for service in migrate broker-init; do
    test "$(docker inspect --format '{{.State.ExitCode}}' "$(compose ps --all --quiet "$service")")" = 0 ||
        fail "$service did not succeed"
done
passed 'the stack is ready, with another product using the names postgres and rabbitmq'

published=$(compose ps --all --quiet | xargs docker inspect --format \
    '{{$name := index .Config.Labels "com.docker.compose.service"}}{{range $port, $bindings := .HostConfig.PortBindings}}{{range $bindings}}{{$name}} {{.HostIp}} {{$port}}{{"\n"}}{{end}}{{end}}' | sed '/^$/d' | sort | tr '\n' ',')
test "$published" = 'el-capitan 127.0.0.1 8080/tcp,postgres 127.0.0.1 5432/tcp,' || fail "unexpected published ports: $published"
members=$(docker network inspect --format '{{range .Containers}}{{.Name}}{{"\n"}}{{end}}' "$network" | sed '/^$/d' | sort | tr '\n' ' ')
test "$members" = "$project-el-capitan-1 $neighbor $project-rabbitmq-1 " || fail "unexpected members of the shared network: $members"
docker exec "$neighbor" wget -q -T 5 -O /dev/null http://el-capitan:8080/readyz || fail 'el-capitan:8080 is unreachable'
docker exec "$neighbor" nc -z -w 5 el-capitan-rabbitmq 5672 || fail 'el-capitan-rabbitmq:5672 is unreachable'
if docker exec "$neighbor" nslookup el-capitan-private-postgres > /dev/null 2>&1; then
    fail 'the private database name resolves on the shared network'
fi
passed 'only the engine and the broker are on the shared network, and only HTTP and PostgreSQL are published, on loopback'

compose exec -T el-capitan el-capitan builtin install > /dev/null 2>&1
created=$(compose exec -T el-capitan el-capitan tenant create --name smoke --idempotency-key smoke \
    --initial-api-key-can-read-broker-credentials 2> /dev/null)
tenant_key=$(printf '%s' "$created" | jq -er .api_key.key)
issued_url=$(printf '%s' "$created" | jq -er .broker_credentials.url)
unset created
broker_url=$(docker exec "$neighbor" wget -q -T 5 -O - --header "Authorization: Bearer $tenant_key" \
    http://el-capitan:8080/v1/tenants/me/broker-credentials | jq -er .broker_credentials.url) ||
    fail 'the tenant could not read its broker credentials'
test "$broker_url" = "$issued_url" || fail 'the tenant read other broker credentials than it was issued'
unset issued_url
passed 'another container read its broker credentials with its API key'
case "$broker_url" in
    amqp://wfe-tenant-*@el-capitan-rabbitmq:5672/*) ;;
    *) fail 'the tenant did not receive restricted credentials for el-capitan-rabbitmq:5672' ;;
esac

# The SDK refuses plain HTTP outside loopback unless the worker names the exact origin.
WORKFLOW_API_KEY="$tenant_key" BROKER_URL="$broker_url" docker run --detach --name "$worker" --network "$network" \
    --volume "$scratch/worker:/worker:ro" --env WORKFLOW_API_KEY --env BROKER_URL --env WORKER_ID=platform-smoke \
    --env WORKFLOW_SERVICE_URL=http://el-capitan:8080 --env WORKFLOW_INSECURE_HTTP_ORIGIN=http://el-capitan:8080 \
    --entrypoint /worker "$WORKFLOW_COMPOSE_IMAGE" > /dev/null

# Sends a tenant request from the neighbor container.
request() {
    docker exec "$neighbor" wget -q -T 5 -O - --header "Authorization: Bearer $tenant_key" "$@"
}

run_task() {
    task=$(request --header 'Content-Type: application/json' --header "Idempotency-Key: $1" \
        --post-data '{"definition":{"scope":"global","name":"data.sha256","version":1},"input":{"value":"smoke"}}' \
        http://el-capitan:8080/v1/tasks | jq -er .id) || fail "task $1 was not accepted"
    attempts=0
    until [ "$(task_state "$task")" = succeeded ]; do
        attempts=$((attempts + 1))
        if [ "$attempts" -ge 60 ]; then
            fail "task $1 did not succeed: $(task_state "$task")"
        fi
        sleep 1
    done
}

task_state() {
    request "http://el-capitan:8080/v1/tasks/$1" | jq -r '.status'
}

run_task first
first=$task
passed 'a restricted worker in another container completed a task'

compose exec -T rabbitmq rabbitmqctl -q list_queues --no-table-headers name policy effective_policy_definition |
    awk -F '\t' '$1 ~ /^workflow[.]v1[.]ready[.]/ { found = 1
        if ($2 != "el-capitan-worker-ack-timeout" || $3 !~ /10800000/) exit 1 }
        END { if (!found) exit 1 }' || fail 'the new ready queue lacks the acknowledgement timeout policy'
passed 'the new ready queue has the acknowledgement timeout policy'

compose restart rabbitmq el-capitan > /dev/null 2>&1
start || fail 'the stack did not recover from a restart'
run_task second
passed 'the worker reconnected after a restart of the engine and the broker'

compose down > /dev/null 2>&1
docker network inspect "$network" > /dev/null || fail 'down removed the shared network'
start || fail 'the stack did not start again'
test "$(task_state "$first")" = succeeded || fail 'the first task was lost'
run_task third
test "$(docker inspect --format '{{.RestartCount}} {{.State.Running}}' "$worker")" = '0 true' || fail 'the worker was restarted'
passed 'down and up kept the data, and the worker reconnected'

# Expects the engine to stay down because of the given one-shot service.
blocks_engine() {
    compose stop el-capitan > /dev/null 2>&1
    if start 60; then
        fail "the engine started although $1 failed"
    fi
    test "$(docker inspect --format '{{.State.ExitCode}}' "$(compose ps --all --quiet "$1")")" != 0 || fail "$1 did not fail"
    test -z "$(compose ps --quiet --status running el-capitan)" || fail "the engine runs although $1 failed"
    passed "a failure of $1 blocks the engine"
}

compose exec -T rabbitmq rabbitmqctl -q set_policy --priority 200 --apply-to queues rival '^' '{"max-length":1000}' > /dev/null
blocks_engine broker-init
compose exec -T rabbitmq rabbitmqctl -q clear_policy rival > /dev/null
compose exec -T postgres psql -q -U workflow -d workflow -c 'UPDATE schema_migrations SET dirty = true' > /dev/null
blocks_engine migrate

#!/bin/sh
set -eu

# Runs the Bruno collection against a disposable stack in its own Compose project,
# with loopback ports only, and removes it afterwards. Starts the SHA-256 worker that
# the opt-in execution tests need. Needs Docker, Go, Node.js and jq.
#
# Pass an engine image to skip the build. BRU selects another Bruno command.
# BRUNO_KEEP=1 keeps the stack and prints where its private settings are.
cd "$(dirname "$0")/.."
scratch=$(mktemp -d)
project="el-capitan-bruno-$(openssl rand -hex 5)"
bru=${BRU:-npx --yes @usebruno/cli@4.4.0}
worker_pid=
export COMPOSE_PROJECT_NAME="$project"
export COMPOSE_FILE=compose.yaml:compose.host.yaml
export COMPOSE_PATH_SEPARATOR=:
export WORKFLOW_COMPOSE_ENV_FILE="$scratch/env"
export WORKFLOW_HTTP_PORT="${BRUNO_HTTP_PORT:-28097}"
export POSTGRES_PORT="${BRUNO_POSTGRES_PORT:-28098}"
export RABBITMQ_PORT="${BRUNO_RABBITMQ_PORT:-28099}"
export RABBITMQ_MANAGEMENT_PORT="${BRUNO_RABBITMQ_MANAGEMENT_PORT:-28100}"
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
    if [ -n "${BRUNO_KEEP:-}" ]; then
        printf 'Kept project %s. Private settings: %s. Worker process: %s\n' "$project" "$scratch" "$worker_pid"
        exit "$result"
    fi
    if [ -n "$worker_pid" ]; then
        kill "$worker_pid" 2> /dev/null || true
        wait "$worker_pid" 2> /dev/null || true
    fi
    if [ "$result" -ne 0 ]; then
        compose ps --all >&2 || true
        compose logs --tail 30 el-capitan >&2 || true
        tail -n 30 "$scratch/worker.log" >&2 2> /dev/null || true
    fi
    compose down --volumes --remove-orphans > /dev/null 2>&1 || result=1
    if [ "$WORKFLOW_COMPOSE_IMAGE" = "$project" ]; then
        docker image rm "$project" > /dev/null || true
    fi
    rm -rf "$scratch"
    exit "$result"
}

(
    umask 077
    for name in POSTGRES_PASSWORD RABBITMQ_PASSWORD RABBITMQ_MANAGEMENT_PASSWORD; do
        printf '%s=%s\n' "$name" "$(openssl rand -hex 24)"
    done > "$scratch/env"
    printf 'BROKER_CREDENTIALS_ENCRYPTION_KEY=%s\n' "$(openssl rand -hex 32)" >> "$scratch/env"
)
trap cleanup 0
trap 'exit 129' HUP
trap 'exit 130' INT
trap 'exit 143' TERM

if [ "$WORKFLOW_COMPOSE_IMAGE" = "$project" ]; then
    compose build --quiet migrate
fi
go build -o "$scratch/worker" ./sdk/go/examples/sha256-worker
compose up -d --no-build --wait --wait-timeout 120 > "$scratch/up.log" 2>&1 || {
    cat "$scratch/up.log" >&2
    exit 1
}

engine() {
    compose exec -T el-capitan el-capitan "$@" 2> /dev/null
}

engine builtin install > /dev/null
created=$(engine tenant create --name bruno --idempotency-key bruno \
    --initial-api-key-can-read-broker-credentials)
second=$(engine tenant create --name bruno-second --idempotency-key bruno-second)
operator=$(engine operator-key create --name bruno)

# Bruno reads these through process.env, so no key is an argument or a tracked file.
TENANT_API_KEY=$(printf '%s' "$created" | jq -er .api_key.key)
SECOND_TENANT_API_KEY=$(printf '%s' "$second" | jq -er .api_key.key)
OPERATOR_API_KEY=$(printf '%s' "$operator" | jq -er .api_key)
BROKER_API_PASSWORD=$(sed -n 's/^RABBITMQ_PASSWORD=//p' "$scratch/env")
export TENANT_API_KEY SECOND_TENANT_API_KEY OPERATOR_API_KEY BROKER_API_PASSWORD
export BROKER_API_URL="http://127.0.0.1:$RABBITMQ_MANAGEMENT_PORT/api"
export BROKER_API_USER=workflow

WORKFLOW_API_KEY="$TENANT_API_KEY" BROKER_URL=$(printf '%s' "$created" | jq -er .broker_credentials.url) \
    WORKFLOW_SERVICE_URL="http://127.0.0.1:$WORKFLOW_HTTP_PORT" WORKER_ID=bruno-sha256 \
    "$scratch/worker" > "$scratch/worker.log" 2>&1 &
worker_pid=$!
unset created second operator

# A local .env would override the variables above, so the copy leaves it out.
mkdir "$scratch/collection"
tar -C api/bruno --exclude .env -cf - . | tar -C "$scratch/collection" -xf -

# Reports leave out headers and bodies, which hold credentials.
run() {
    report="$scratch/$1.json"
    log="$scratch/$1.log"
    shift
    (cd "$scratch/collection" && $bru run "$@" -r --env Local \
        --env-var baseUrl="http://127.0.0.1:$WORKFLOW_HTTP_PORT" --reporter-json "$report" \
        --reporter-skip-all-headers --reporter-skip-body) > "$log" 2>&1 || {
        cat "$log" >&2
        return 1
    }
}

# API requests have no tests, so check their statuses. The second pass has a dispatch
# ID, and its creation requests replay the first. Destructive requests are skipped.
export BRUNO_OPT_IN=false
run api-setup "API/Task Definitions" "API/Tasks"
queue=
polls=0
while [ -z "$queue" ] && [ "$polls" -lt 30 ]; do
    sleep 1
    # Queue statistics lag a few seconds behind the notification.
    queue=$(compose exec -T rabbitmq rabbitmqctl --quiet list_queues name messages_ready |
        awk '/^workflow\.v1\.ready\./ && $2 > 0 { print $1 }')
    polls=$((polls + 1))
done
dispatch=$(compose exec -T rabbitmq rabbitmq-queues peek "$queue" 1 |
    sed -n '/message_id/s/.*[^A-Z2-7]\([A-Z2-7]\{26\}\)[^A-Z2-7].*/\1/p')
if [ -z "$dispatch" ]; then
    printf 'The private task has no notification in its ready queue.\n' >&2
    exit 1
fi
run api API --env-var lastDispatchId="$dispatch"
jq -r '.[].results[] | select(.status != "skipped" and (.response.status | . < 200 or . >= 300)) |
    "\(.name): \(.response.status)"' "$scratch/api.json" > "$scratch/rejected"
if [ -s "$scratch/rejected" ]; then
    cat "$scratch/rejected" >&2
    exit 1
fi

# Scenarios share no state, so they run at the same time.
export BRUNO_OPT_IN=true
scenarios=$(cd api/bruno && ls -d Tests/*/*/)
number=0
running=
while IFS= read -r scenario; do
    number=$((number + 1))
    run "tests-$number" "${scenario%/}" &
    running="$running $!"
done << END
$scenarios
END
failed=0
for pid in $running; do
    wait "$pid" || failed=1
done
[ "$failed" -eq 0 ] || exit 1

jq -es '[.[][].results[]] | map(select(.status == "skipped")) | length == 0' "$scratch"/tests-*.json > /dev/null || {
    printf 'The tests have skipped requests.\n' >&2
    exit 1
}
jq -r '[.[].results[]] | "API: \(map(select(.status != "skipped")) | length) requests accepted, \(map(select(.status == "skipped")) | length) opt-in/dependent requests skipped"' "$scratch/api.json"
jq -rs '[.[][].results[]] | "Tests: \(length) requests, \(map(.testResults[]?) | length) tests passed"' "$scratch"/tests-*.json

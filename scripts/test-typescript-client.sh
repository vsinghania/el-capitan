#!/bin/sh
set -eu

sdk="$(pwd)/worker-sdk/typescript"
consumer="$(mktemp -d)"
trap 'rm -rf "$consumer"' EXIT HUP INT TERM
npm --prefix "$sdk" run build
tarball="$(cd "$sdk" && npm pack --silent --pack-destination "$consumer")"
mode="${1:-client}"
case "$mode" in
  client) scenario=typescript_client_scenarios; test_name=TestTypeScriptClientIndependentConsumerAndReplay; timeout=75s ;;
  worker) scenario=typescript_worker_scenarios; test_name=TestTypeScriptWorkerIndependentConsumer; timeout=110s ;;
  *) exit 2 ;;
esac
cp "test/integration/$scenario.mjs" "test/integration/typescript_${mode}_consumer.mts" "$consumer/"
(
  cd "$consumer"
  printf '{"name":"typescript-sdk-independent-consumer","private":true,"type":"module"}\n' > package.json
  npm install --prefer-offline --no-audit --no-fund "./$tarball"
  cmp node_modules/workflow-engine-worker/LICENSE "$sdk/LICENSE"
  "$sdk/node_modules/.bin/tsc" --strict --exactOptionalPropertyTypes --noEmit \
    --target ES2023 --module NodeNext "typescript_${mode}_consumer.mts"
)
export TEST_TYPESCRIPT_CLIENT_SCRIPT="$consumer/typescript_client_scenarios.mjs"
export TEST_TYPESCRIPT_WORKER_SCRIPT="$consumer/typescript_worker_scenarios.mjs"
export TEST_DATABASE_URL="${TEST_DATABASE_URL:-${DATABASE_URL:-}}"
export TEST_BROKER_URL="${TEST_BROKER_URL:-${BROKER_URL:-}}"
go test -race -tags=integration,reliability -count=1 -timeout="$timeout" \
  -run "^$test_name$" ./test/integration

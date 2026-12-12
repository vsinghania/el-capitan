#!/bin/sh
set -eu

sdk="$(pwd)/worker-sdk/typescript"
consumer="$(mktemp -d)"
trap 'rm -rf "$consumer"' EXIT HUP INT TERM
npm --prefix "$sdk" run build
tarball="$(cd "$sdk" && npm pack --silent --pack-destination "$consumer")"
cp test/integration/typescript_client_scenarios.mjs test/integration/typescript_client_consumer.mts "$consumer/"
(
  cd "$consumer"
  printf '{"name":"typescript-sdk-independent-consumer","private":true,"type":"module"}\n' > package.json
  npm install --offline --no-audit --no-fund "./$tarball"
  cmp node_modules/workflow-engine-worker/LICENSE "$sdk/LICENSE"
  "$sdk/node_modules/.bin/tsc" --strict --exactOptionalPropertyTypes --noEmit \
    --target ES2023 --module NodeNext typescript_client_consumer.mts
)
export TEST_TYPESCRIPT_CLIENT_SCRIPT="$consumer/typescript_client_scenarios.mjs"
export TEST_DATABASE_URL="${TEST_DATABASE_URL:-${DATABASE_URL:-}}"
export TEST_BROKER_URL="${TEST_BROKER_URL:-${BROKER_URL:-}}"
go test -race -tags=integration,reliability -count=1 -timeout=75s \
  -run '^TestTypeScriptClientIndependentConsumerAndReplay$' ./test/integration

#!/bin/sh
set -eu

root=$(cd "$(dirname "$0")/.." && pwd)
sdk="$root/worker-sdk/typescript"
output=$(cd "${1:?Supply an existing artifact directory}" && pwd)
consumer=$(mktemp -d)
trap 'rm -rf "$consumer"' 0

npm --prefix "$sdk" run build
(
    cd "$sdk"
    npm pack --json --pack-destination "$output"
) > "$consumer/pack.json"

tarball=$(node --input-type=module - "$consumer/pack.json" <<'NODE'
import { readFileSync } from 'node:fs';
const [pack] = JSON.parse(readFileSync(process.argv[2], 'utf8'));
const required = new Set(['LICENSE', 'README.md', 'package.json', 'dist/index.js', 'dist/index.d.ts']);
for (const { path } of pack.files) {
  if (required.delete(path) || /^dist\/(?:[\w-]+\/)*[\w-]+(?:\.[\w-]+)*\.(?:js|d\.ts)$/.test(path)) continue;
  throw new Error('Unexpected package entry: ' + path);
}
if (required.size) throw new Error('Missing package entries: ' + [...required].join(', '));
console.log(pack.filename);
NODE
)

cp "$root"/test/integration/typescript_*_consumer.mts "$consumer/"
(
    cd "$consumer"
    printf '{"name":"el-capitan-release-check","private":true,"type":"module"}\n' > package.json
    npm install --no-audit --no-fund "$output/$tarball"
    cmp "node_modules/workflow-engine-worker/LICENSE" "$sdk/LICENSE"
    "$sdk/node_modules/.bin/tsc" --strict --exactOptionalPropertyTypes \
        --target ES2023 --module NodeNext typescript_client_consumer.mts typescript_worker_consumer.mts
    node typescript_client_consumer.mjs
    node typescript_worker_consumer.mjs
)

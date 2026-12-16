#!/usr/bin/env bash
set -euo pipefail

archive=${1:?Supply a single-platform Docker image archive}
config=$(mktemp)
trap 'rm -f "$config"' EXIT

# Docker inspect IDs can be manifest or config digests depending on the store.
# The archived config bytes identify the same image before and after promotion.
member=$(tar -xOf "$archive" manifest.json |
    jq -er 'select(length == 1) | .[0].Config |
        select(test("^(blobs/sha256/[a-f0-9]{64}|[a-f0-9]{64}\\.json)$"))')
tar -xOf "$archive" "$member" > "$config"
digest=$(sha256sum "$config" | cut -d ' ' -f 1)
jq -e --arg id "sha256:$digest" '{
    id: $id,
    platform: (.os + "/" + .architecture),
    revision: .config.Labels["org.opencontainers.image.revision"],
    version: .config.Labels["org.opencontainers.image.version"]
}' "$config"

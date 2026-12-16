#!/bin/sh
set -eu

version=${1:?Supply the version without the v prefix}
revision=${2:?Supply the reviewed Git commit}
remote=${3:-https://github.com/vsinghania/workflow-engine.git}
engine_ref="refs/tags/v$version"
sdk_ref="refs/tags/worker-sdk/go/v$version"

printf '%s\n' "$revision" | grep -Eq '^[a-f0-9]{40}$'
git check-ref-format "$engine_ref"
git check-ref-format "$sdk_ref"
refs=$(git ls-remote -- "$remote" "$engine_ref" "$engine_ref^{}" "$sdk_ref" "$sdk_ref^{}")

# Annotated tags have a peeled ref. Lightweight tags resolve directly.
for ref in "$engine_ref" "$sdk_ref"; do
    if ! printf '%s\n' "$refs" | awk -v ref="$ref" -v commit="$revision" '
        $2 == ref { direct = $1; direct_count++ }
        $2 == ref "^{}" { peeled = $1; peeled_count++ }
        END {
            resolved = peeled_count ? peeled : direct
            exit !(direct_count == 1 && peeled_count <= 1 && resolved == commit)
        }
    '; then
        printf 'Remote release tag %s is missing or differs from the reviewed commit\n' "$ref" >&2
        exit 1
    fi
done
